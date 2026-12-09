"""Build a runnable agent graph from a pinned agent version."""

import logging
import traceback
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, cast

from langchain.agents import create_agent
from langchain.agents.middleware import (
    AgentMiddleware,
    ModelCallLimitMiddleware,
    SummarizationMiddleware,
    ToolCallRequest,
    ToolErrorMiddleware,
    hook_config,
)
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
from box_elephant.agents.schemas import AgentConfig
from box_elephant.crypto import redact
from box_elephant.errors import Invalid, NotFound
from box_elephant.gateway.service import ChatModel, close_chat_model, get_chat_model
from box_elephant.mcp_servers import service as mcp_service
from box_elephant.runtime.tools import LoadedSkill, mcp_tools, skill_tools, skills_prompt
from box_elephant.skills import service as skills_service
from box_elephant.tenancy.scope import Scope

logger = logging.getLogger(__name__)


@dataclass
class RunContext:
    """Passed to the graph as its context; never checkpointed."""

    scope: Scope
    run_id: uuid.UUID
    forward: Mapping[str, str]  # the run's context (plaintext)
    usage: UsageMetadataCallbackHandler
    usage_base: int  # tokens used by earlier attempts of this run
    token_limit: int  # the top-level agent's max_tokens_per_run
    secrets: list[str]  # model keys, MCP header values, forward values; for redaction
    interrupt_paths: dict[str, list[str]] = field(default_factory=dict)  # used from M3b

    def tokens_used(self) -> int:
        return self.usage_base + sum(u["total_tokens"] for u in self.usage.usage_metadata.values())


class BuildError(Exception):
    """The message may be shown to the tenant as is; it never contains a secret."""


@dataclass
class BuiltAgent:
    graph: CompiledStateGraph[Any, RunContext, Any, Any]
    context: RunContext
    catalog_hashes: dict[str, str]  # mcp server id -> catalog_hash
    chat: ChatModel

    async def aclose(self) -> None:
        await close_chat_model(self.chat)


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


def _unavailable(config: AgentConfig) -> list[str]:
    features = []
    if config.subagents:
        features.append("subagents")
    if config.ask_user:
        features.append("ask_user")
    if any(m.require_approval for m in config.mcp_servers):
        features.append("require_approval")
    return features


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
    """Only reads `db`; close the session before running the graph."""
    try:
        agent = await agents_service.get_agent(db, scope, agent_id)
    except NotFound:
        raise BuildError("agent is archived") from None
    try:
        av = await agents_service.get_version(db, agent, version)
    except NotFound:
        raise BuildError(f"agent version not found: {version}") from None
    config = AgentConfig.model_validate(av.config)
    if features := _unavailable(config):
        # Refuse rather than run approval-gated tools without approval (lifted in M3b).
        raise BuildError(
            f"this agent uses features that are not available yet: {', '.join(features)}"
        )

    secrets: list[str] = []
    try:
        chat = await get_chat_model(db, scope, config.model, config.params, secrets=secrets)
    except NotFound:
        raise BuildError(f"model is archived or missing: {config.model}") from None
    except Invalid as exc:
        raise BuildError(exc.detail) from None
    try:
        tools: list[BaseTool] = []
        catalog_hashes: dict[str, str] = {}
        for mount in config.mcp_servers:
            try:
                server = await mcp_service.get_server(db, scope, mount.server)
            except NotFound:
                raise BuildError(f"mcp server is archived or missing: {mount.server}") from None
            try:
                headers = mcp_service.resolve_headers(server, forward)
            except Invalid as exc:
                raise BuildError(exc.detail) from None
            secrets += headers.values()
            tools += mcp_tools(server, mount, headers)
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
        secrets += forward.values()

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
        graph = create_agent(
            # A model with fallbacks is a RunnableWithFallbacks; create_agent only calls
            # bind_tools/ainvoke on it, which it forwards to every model in the chain.
            model=cast(BaseChatModel, chat),
            tools=tools,
            system_prompt="\n\n".join(filter(None, [config.system_prompt, skills_prompt(skills)]))
            or None,
            middleware=middleware,
            context_schema=RunContext,
            checkpointer=checkpointer,
            name=agent.name,
        )
    except BaseException:
        await close_chat_model(chat)
        raise

    usage = UsageMetadataCallbackHandler()
    context = RunContext(
        scope=scope,
        run_id=run_id,
        forward=forward,
        usage=usage,
        usage_base=usage_base,
        token_limit=limits.max_tokens_per_run,
        secrets=secrets,
    )
    # Every model call in the graph (summaries included) reports to `usage`.
    return BuiltAgent(graph.with_config(callbacks=[usage]), context, catalog_hashes, chat)
