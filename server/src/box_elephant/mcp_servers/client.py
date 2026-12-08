"""Fetch a remote MCP server's tool catalog over streamable HTTP, through the outbound guard."""

import asyncio
import json
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.types import PaginatedRequestParams

from box_elephant.errors import json_has_nul
from box_elephant.outbound import BlockedDestination, guarded_client

FETCH_TIMEOUT = 20.0
MAX_TOOLS = 500
MAX_CATALOG_BYTES = 1024 * 1024
MAX_RESPONSE_BYTES = 2 * 1024 * 1024  # per HTTP response, enforced by the outbound guard


@dataclass(frozen=True)
class ToolInfo:
    name: str
    description: str
    input_schema: dict[str, Any]


class CatalogTooLarge(Exception):
    pass


class CatalogInvalid(Exception):
    pass


def _size(tools: list[ToolInfo]) -> int:
    dumped = json.dumps([asdict(t) for t in tools])
    if json_has_nul(dumped):  # cannot be stored as JSONB
        raise CatalogInvalid("invalid tool catalog")
    return len(dumped.encode())


async def _fetch(url: str, headers: dict[str, str]) -> list[ToolInfo]:
    tools: list[ToolInfo] = []
    size = 0
    # One guarded client per fetch, closed with it; the SDK leaves an injected client open.
    # No session DELETE on close: it would run after (and outlive) the fetch timeout.
    async with (
        guarded_client(
            headers=headers, timeout=FETCH_TIMEOUT, max_response_bytes=MAX_RESPONSE_BYTES
        ) as http,
        streamable_http_client(url, http_client=http, terminate_on_close=False) as (
            read,
            write,
            _,
        ),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        cursor: str | None = None
        while True:
            page = await session.list_tools(params=PaginatedRequestParams(cursor=cursor))
            batch = [ToolInfo(t.name, t.description or "", t.inputSchema) for t in page.tools]
            tools += batch
            size += _size(batch)
            if len(tools) > MAX_TOOLS:
                raise CatalogTooLarge(f"more than {MAX_TOOLS} tools")
            if size > MAX_CATALOG_BYTES:
                raise CatalogTooLarge(f"catalog larger than {MAX_CATALOG_BYTES} bytes")
            cursor = page.nextCursor
            if not cursor:
                break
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
        # surface the real error instead, preferring BlockedDestination (callers act on it).
        leaves = [e for e in _leaves(group) if isinstance(e, Exception)]
        blocked = [e for e in leaves if isinstance(e, BlockedDestination)]
        leaf = (blocked or leaves or [None])[0]
        if leaf is None:
            raise
        raise leaf from group
