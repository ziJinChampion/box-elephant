"""Tools handed to the model: MCP tools from a server's stored catalog, and skill access."""

import logging
import re
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
from langchain.tools import ToolRuntime
from langchain_core.messages import HumanMessage
from langchain_core.tools import BaseTool, tool
from langchain_mcp_adapters.sessions import StreamableHttpConnection
from langchain_mcp_adapters.tools import convert_mcp_tool_to_langchain_tool
from langgraph.errors import GraphInterrupt
from langgraph.graph.state import CompiledStateGraph
from mcp.types import Tool as MCPTool

from box_elephant.agents.schemas import McpMount
from box_elephant.db import get_sessionmaker
from box_elephant.errors import NotFound
from box_elephant.mcp_servers.models import McpServer
from box_elephant.outbound import guarded_client
from box_elephant.runtime.context import RunContext
from box_elephant.settings import get_settings
from box_elephant.skills import service as skills_service

logger = logging.getLogger(__name__)

TOOL_NAME = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
MCP_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
SKILL_FILE_MAX_CHARS = 100_000
ASK_USER = "ask_user"


def mcp_tool_name(server_name: str, tool_name: str) -> str | None:
    name = f"mcp__{server_name}__{tool_name}"
    return name if TOOL_NAME.fullmatch(name) else None


def subagent_tool_name(agent_name: str) -> str | None:
    name = f"agent__{agent_name}"
    return name if TOOL_NAME.fullmatch(name) else None


def subagent_tool(
    name: str,
    description: str,
    graph: CompiledStateGraph[Any, RunContext, Any, Any],
    path: list[str],
) -> BaseTool:
    """`path`: agent names from the top-level agent down to this subagent."""

    @tool(name, description=description)
    async def delegate(task: str, runtime: ToolRuntime[RunContext, Any]) -> str:
        # No config: the checkpointer, namespace and callbacks come from the running parent.
        # The child starts from the task alone; it never sees earlier delegations.
        try:
            out = await graph.ainvoke({"messages": [HumanMessage(task)]}, context=runtime.context)
        except GraphInterrupt as exc:
            for item in exc.args[0]:
                # The innermost subagent records first; outer ones keep its path.
                runtime.context.interrupt_paths.setdefault(item.id, path)
            raise
        return str(out["messages"][-1].text)

    return delegate


def _mcp_client(
    headers: dict[str, str] | None = None,
    timeout: httpx.Timeout | None = None,
    auth: httpx.Auth | None = None,
) -> httpx.AsyncClient:
    # One client per tool call; the adapter closes it with the session.
    return guarded_client(
        headers=headers, timeout=timeout, auth=auth, max_response_bytes=MCP_MAX_RESPONSE_BYTES
    )


def mcp_tools(server: McpServer, mount: McpMount, headers: dict[str, str]) -> list[BaseTool]:
    """Built from the stored catalog: no network until a tool is called."""
    timeout = get_settings().mcp_tool_timeout_seconds
    connection = StreamableHttpConnection(
        transport="streamable_http",
        url=server.url,
        headers=headers,
        timeout=timeout,
        sse_read_timeout=timeout,
        terminate_on_close=False,
        httpx_client_factory=_mcp_client,
    )
    allowed = None if mount.tools is None else set(mount.tools)
    tools: list[BaseTool] = []
    for entry in server.tool_catalog:
        if allowed is not None and entry["name"] not in allowed:
            continue
        name = mcp_tool_name(server.name, entry["name"])
        if name is None:
            logger.warning("skipping MCP tool with an unusable name on server %s", server.id)
            continue
        mcp_tool = MCPTool(
            name=entry["name"], description=entry["description"], inputSchema=entry["input_schema"]
        )
        converted = convert_mcp_tool_to_langchain_tool(None, mcp_tool, connection=connection)
        converted.name = name
        tools.append(converted)
    return tools


def ask_user_tool() -> BaseTool:
    @tool(ASK_USER)
    def ask_user(question: str) -> str:
        """Ask the user a question and wait for the answer. Use only when you are missing
        information you need to continue."""
        # The HITL middleware answers every call with the user's reply.
        raise AssertionError("ask_user is answered by an interrupt, never run")

    return ask_user


@dataclass(frozen=True)
class LoadedSkill:
    name: str
    description: str
    instructions: str
    version_id: uuid.UUID
    reference_files: list[str]


def skills_prompt(skills: list[LoadedSkill]) -> str:
    if not skills:
        return ""
    lines = [f"- {s.name}: {s.description}" for s in skills]
    return "\n".join(
        [
            "You have the following skills. When one is relevant, call `activate_skill` "
            "with its name to read its full instructions.",
            *lines,
        ]
    )


def skill_tools(skills: list[LoadedSkill]) -> list[BaseTool]:
    if not skills:
        return []
    by_name = {s.name: s for s in skills}

    @tool
    def activate_skill(name: str) -> str:
        """Read the full instructions of a skill."""
        skill = by_name.get(name)
        if skill is None:
            return f"Unknown skill: {name}. Available: {', '.join(by_name)}"
        if not skill.reference_files:
            return skill.instructions
        files = "\n".join(f"- {p}" for p in skill.reference_files)
        return f"{skill.instructions}\n\nReference files (read with `read_skill_file`):\n{files}"

    @tool
    async def read_skill_file(skill: str, path: str, runtime: ToolRuntime[RunContext, Any]) -> str:
        """Read one of a skill's reference files."""
        loaded = by_name.get(skill)
        if loaded is None or path not in loaded.reference_files:
            return f"File not found: {path}"
        try:
            async with get_sessionmaker()() as db:
                content = await skills_service.read_skill_file(
                    db, runtime.context.scope, loaded.version_id, path
                )
        except NotFound:
            return f"File not found: {path}"
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError:
            return f"File is not text: {path}"
        if len(text) > SKILL_FILE_MAX_CHARS:
            return f"{text[:SKILL_FILE_MAX_CHARS]}\n[truncated]"
        return text

    return [activate_skill, read_skill_file]
