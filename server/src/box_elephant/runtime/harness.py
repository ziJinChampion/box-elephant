"""Build a runnable agent graph from a pinned agent version."""

import fnmatch
import logging
import traceback
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

from langchain.agents import create_agent
from langchain.agents.middleware import (
    AgentMiddleware,
    HumanInTheLoopMiddleware,
    InterruptOnConfig,
    ModelCallLimitMiddleware,
    SummarizationMiddleware,
    ToolCallRequest,
    ToolErrorMiddleware,
    hook_config,
)
from langchain.agents.middleware.human_in_the_loop import DecisionType
from langchain_core.callbacks import UsageMetadataCallbackHandler
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage, RemoveMessage, ToolMessage
from langchain_core.runnables import RunnableWithFallbacks
from langchain_core.tools import BaseTool
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph.message import REMOVE_ALL_MESSAGES
from langgraph.graph.state import CompiledStateGraph
from langgraph.runtime import Runtime
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.agents import service as agents_service
from box_elephant.agents.schemas import AgentConfig, McpMount
from box_elephant.crypto import redact
from box_elephant.errors import Invalid, NotFound
from box_elephant.gateway.service import ChatModel, close_chat_model, get_chat_model
from box_elephant.mcp_servers import service as mcp_service
from box_elephant.mcp_servers.models import McpServer
from box_elephant.runtime.context import RunContext
from box_elephant.runtime.tools import (
    ASK_USER,
    LoadedSkill,
    ask_user_tool,
    mcp_tools,
    skill_tools,
    skills_prompt,
    subagent_tool,
    subagent_tool_name,
)
from box_elephant.skills import service as skills_service
from box_elephant.tenancy.scope import Scope

logger = logging.getLogger(__name__)

TOOL_DECISIONS: list[DecisionType] = ["approve", "edit", "reject"]


class BuildError(Exception):
    """The message may be shown to the tenant as is; it never contains a secret."""


@dataclass
class BuiltAgent:
    graph: CompiledStateGraph[Any, RunContext, Any, Any]
    context: RunContext
    catalog_hashes: dict[str, str]  # mcp server id -> catalog_hash
    chats: list[ChatModel]  # every model in the tree

    async def aclose(self) -> None:
        await _close_all(self.chats)


async def _close_all(chats: list[ChatModel]) -> None:
    for chat in chats:
        try:
            await close_chat_model(chat)
        except Exception:
            logger.exception("closing a model failed")


class DanglingToolCallsMiddleware(AgentMiddleware[Any, RunContext, Any]):
    """A run cut short mid-tool leaves tool calls without results, which providers reject."""

    def before_agent(self, state: Any, runtime: Runtime[RunContext]) -> dict[str, Any] | None:
        messages: list[AnyMessage] = state["messages"]
        answered = {m.tool_call_id for m in messages if isinstance(m, ToolMessage)}
        patched: list[AnyMessage] = []
        for m in messages:
            patched.append(m)
            if isinstance(m, AIMessage):
                patched += [
                    ToolMessage(
                        content="Tool call was not completed.",
                        status="error",
                        tool_call_id=tc["id"],
                        name=tc["name"],
                    )
                    for tc in m.tool_calls
                    if tc["id"] not in answered
                ]
        if len(patched) == len(messages):
            return None
        return {"messages": [RemoveMessage(id=REMOVE_ALL_MESSAGES), *patched]}


class TokenBudgetMiddleware(AgentMiddleware[Any, RunContext, Any]):
    @hook_config(can_jump_to=["end"])
    def before_model(self, state: Any, runtime: Runtime[RunContext]) -> dict[str, Any] | None:
        used, limit = runtime.context.tokens_used(), runtime.context.token_limit
        if used < limit:
            return None
        message = AIMessage(f"Token limit exceeded for this run ({used}/{limit}).")
        return {"jump_to": "end", "messages": [message]}


def _on_tool_error(exc: Exception, request: ToolCallRequest) -> str:
    name = request.tool_call["name"]
    # The model only sees the exception type: messages can carry secrets or internals.
    # The log keeps the stack trace, with this run's secrets redacted.
    secrets = cast(RunContext, request.runtime.context).secrets
    logger.warning(
        "tool %s failed\n%s", name, redact("".join(traceback.format_exception(exc)), *secrets)
    )
    return f"Tool `{name}` failed: {type(exc).__name__}"


def approval_rules(
    server: McpServer, mount: McpMount, tools: Sequence[BaseTool]
) -> dict[str, InterruptOnConfig]:
    """`tools` come from `mcp_tools`, already whitelisted; patterns match the raw tool name."""
    prefix = f"mcp__{server.name}__"
    return {
        t.name: {"allowed_decisions": TOOL_DECISIONS}
        for t in tools
        if any(fnmatch.fnmatchcase(t.name.removeprefix(prefix), p) for p in mount.require_approval)
    }


async def build_agent(
    db: AsyncSession,
    scope: Scope,
    agent_id: uuid.UUID,
    version: int,
    *,
    run_id: uuid.UUID,
    forward: Mapping[str, str],
    usage_base: int = 0,
    checkpointer: BaseCheckpointSaver[Any],
) -> BuiltAgent:
    """Only reads `db`; close the session before running the graph. Subagents become tools
    whose graphs share the top-level graph's checkpointer and this run's `RunContext`."""
    try:
        agent = await agents_service.get_agent(db, scope, agent_id)
    except NotFound:
        raise BuildError("agent is archived") from None
    try:
        av = await agents_service.get_version(db, agent, version)
    except NotFound:
        raise BuildError(f"agent version not found: {version}") from None
    config = AgentConfig.model_validate(av.config)

    secrets: list[str] = []
    chats: list[ChatModel] = []
    catalog_hashes: dict[str, str] = {}

    async def build(
        config: AgentConfig, path: list[str], depth: int
    ) -> CompiledStateGraph[Any, RunContext, Any, Any]:
        if depth > agents_service.MAX_DEPTH:
            raise BuildError("subagent nesting too deep")  # refused at publish already
        try:
            chat = await get_chat_model(db, scope, config.model, config.params, secrets=secrets)
        except NotFound:
            raise BuildError(f"model is archived or missing: {config.model}") from None
        except Invalid as exc:
            raise BuildError(exc.detail) from None
        chats.append(chat)

        tools: list[BaseTool] = []
        interrupt_on: dict[str, bool | InterruptOnConfig] = {}
        for mount in config.mcp_servers:
            try:
                server = await mcp_service.get_server(db, scope, mount.server)
            except NotFound:
                raise BuildError(f"mcp server is archived or missing: {mount.server}") from None
            try:
                headers = mcp_service.resolve_headers(server, forward)
            except Invalid as exc:
                raise BuildError(exc.detail) from None
            secrets.extend(headers.values())
            mounted = mcp_tools(server, mount, headers)
            tools += mounted
            interrupt_on |= approval_rules(server, mount, mounted)
            if server.catalog_hash is not None:
                catalog_hashes[str(server.id)] = server.catalog_hash

        skills: list[LoadedSkill] = []
        for sm in config.skills:
            try:
                sv = await skills_service.load_skill_version(db, scope, sm.skill, sm.version)
            except NotFound:
                raise BuildError(f"skill is archived or missing: {sm.skill}") from None
            files = await skills_service.list_files(db, sv.id)
            skills.append(
                LoadedSkill(
                    name=sv.frontmatter["name"],
                    description=sv.frontmatter["description"],
                    instructions=sv.instructions,
                    version_id=sv.id,
                    reference_files=[p for p, _ in files if p.startswith("references/")],
                )
            )
        tools += skill_tools(skills)

        for sub in config.subagents:
            try:
                child = await agents_service.get_agent(db, scope, sub.agent)
            except NotFound:
                raise BuildError(f"agent is archived or missing: {sub.agent}") from None
            if sub.version is None:  # publish always pins; floating would dodge resume pinning
                raise BuildError(f"subagent version not pinned: {sub.agent}")
            try:
                cv = await agents_service.get_version(db, child, sub.version)
            except NotFound:
                raise BuildError(f"agent version not found: {sub.agent}@{sub.version}") from None
            name = subagent_tool_name(child.name)
            if name is None:
                raise BuildError(f"agent name is too long to mount as a subagent: {child.name}")
            child_path = [*path, child.name]
            graph = await build(AgentConfig.model_validate(cv.config), child_path, depth + 1)
            tools.append(subagent_tool(name, sub.description, graph, child_path))
            if sub.require_approval:
                interrupt_on[name] = {"allowed_decisions": TOOL_DECISIONS}

        if config.ask_user:
            tools.append(ask_user_tool())
            interrupt_on[ASK_USER] = {"allowed_decisions": ["respond"]}

        primary = chat.runnable if isinstance(chat, RunnableWithFallbacks) else chat
        limits = config.limits
        middleware: list[AgentMiddleware[Any, RunContext, Any]] = [
            DanglingToolCallsMiddleware(),
            SummarizationMiddleware(
                model=cast(BaseChatModel, primary), trigger=("tokens", limits.compact_at_tokens)
            ),
            ModelCallLimitMiddleware(run_limit=limits.max_steps, exit_behavior="end"),
            TokenBudgetMiddleware(),
            ToolErrorMiddleware(_on_tool_error),
        ]
        if interrupt_on:
            # Before ToolErrorMiddleware, so an answer that fails the interrupt's schema
            # raises to the caller (nothing saved) instead of becoming a tool error.
            middleware.insert(
                -1, HumanInTheLoopMiddleware(interrupt_on=interrupt_on, interrupt_mode="per_call")
            )
        return create_agent(
            # A model with fallbacks is a RunnableWithFallbacks; create_agent only calls
            # bind_tools/ainvoke on it, which it forwards to every model in the chain.
            model=cast(BaseChatModel, chat),
            tools=tools,
            system_prompt="\n\n".join(filter(None, [config.system_prompt, skills_prompt(skills)]))
            or None,
            middleware=middleware,
            context_schema=RunContext,
            # Subgraphs never get one: parallel calls of one subagent would share a namespace
            # and overwrite each other's state. They inherit the top-level checkpointer.
            checkpointer=checkpointer if depth == 0 else None,
            name=path[-1],
        )

    try:
        graph = await build(config, [agent.name], 0)
    except BaseException:
        await _close_all(chats)
        raise
    secrets.extend(forward.values())

    usage = UsageMetadataCallbackHandler()
    context = RunContext(
        scope=scope,
        run_id=run_id,
        forward=forward,
        usage=usage,
        usage_base=usage_base,
        token_limit=config.limits.max_tokens_per_run,
        secrets=secrets,
    )
    # Every model call in the tree (summaries included) reports to `usage`; callbacks reach
    # the subgraphs through the running parent.
    return BuiltAgent(graph.with_config(callbacks=[usage]), context, catalog_hashes, chats)
