"""Fetch a remote MCP server's tool catalog over streamable HTTP, through the outbound guard."""

import asyncio
import json
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.types import PaginatedRequestParams

from box_elephant.outbound import guarded_client

FETCH_TIMEOUT = 20.0
MAX_TOOLS = 500
MAX_CATALOG_BYTES = 1024 * 1024


@dataclass(frozen=True)
class ToolInfo:
    name: str
    description: str
    input_schema: dict[str, Any]


class CatalogTooLarge(Exception):
    pass


async def _fetch(url: str, headers: dict[str, str]) -> list[ToolInfo]:
    tools: list[ToolInfo] = []
    # One guarded client per fetch, closed with it; the SDK leaves an injected client open.
    async with (
        guarded_client(headers=headers, timeout=FETCH_TIMEOUT) as http,
        streamable_http_client(url, http_client=http) as (read, write, _),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        cursor: str | None = None
        while True:
            page = await session.list_tools(params=PaginatedRequestParams(cursor=cursor))
            tools += [ToolInfo(t.name, t.description or "", t.inputSchema) for t in page.tools]
            if len(tools) > MAX_TOOLS:
                raise CatalogTooLarge(f"more than {MAX_TOOLS} tools")
            cursor = page.nextCursor
            if not cursor:
                break
    if len(json.dumps([asdict(t) for t in tools]).encode()) > MAX_CATALOG_BYTES:
        raise CatalogTooLarge(f"catalog larger than {MAX_CATALOG_BYTES} bytes")
    return tools


def _leaves(exc: BaseException) -> Iterator[BaseException]:
    if isinstance(exc, BaseExceptionGroup):
        for inner in exc.exceptions:
            yield from _leaves(inner)
    else:
        yield exc


async def fetch_tools(url: str, headers: dict[str, str]) -> list[ToolInfo]:
    try:
        async with asyncio.timeout(FETCH_TIMEOUT):
            return await _fetch(url, headers)
    except BaseExceptionGroup as group:
        # The SDK runs its transport in an anyio task group, which wraps errors in groups;
        # surface the first real error (BlockedDestination, ConnectError, ...) instead.
        leaf = next((e for e in _leaves(group) if isinstance(e, Exception)), None)
        if leaf is None:
            raise
        raise leaf from group
