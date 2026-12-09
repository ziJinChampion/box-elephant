"""A real streamable HTTP MCP server on 127.0.0.1, served by uvicorn in a background thread."""

import socket
import threading
import time
from collections.abc import Iterator
from typing import Any

import pytest
import uvicorn
from mcp.server.fastmcp import FastMCP


def _filler() -> str:
    return ""


class McpFixture:
    def __init__(self) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port: int = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/mcp"
        self.last_headers: dict[str, str] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []  # (tool name, args), in arrival order
        self._n = 2
        self._mcp: FastMCP[Any] | None = None
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None

    def set_tools(self, n: int) -> None:
        """n tools in total: echo, add, then fillers. Applies to the running server."""
        assert n >= 2
        if self._mcp is not None:
            for i in range(n - 2, self._n - 2):
                self._mcp.remove_tool(f"filler_{i}")
            for i in range(self._n - 2, n - 2):
                self._mcp.add_tool(_filler, name=f"filler_{i}", description="x")
        self._n = n

    def start(self) -> None:
        assert self._server is None
        # A FastMCP session manager runs only once, so every start gets a fresh server.
        n, self._n = self._n, 2
        self._mcp = FastMCP("fixture", stateless_http=True, json_response=True)

        def echo(text: str) -> str:
            """Echo the text back."""
            self.calls.append(("echo", {"text": text}))
            return text

        def add(a: int, b: int) -> int:
            """Add two integers."""
            self.calls.append(("add", {"a": a, "b": b}))
            return a + b

        self._mcp.add_tool(echo)
        self._mcp.add_tool(add)
        self.set_tools(n)
        mcp_app = self._mcp.streamable_http_app()

        async def app(scope: Any, receive: Any, send: Any) -> None:
            if scope["type"] == "http":
                self.last_headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
            await mcp_app(scope, receive, send)

        config = uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            assert self._thread.is_alive(), "MCP fixture server failed to start"
            assert time.monotonic() < deadline, "MCP fixture server did not start"
            time.sleep(0.01)

    def stop(self) -> None:
        assert self._server is not None and self._thread is not None
        self._server.should_exit = True
        self._thread.join(timeout=10)
        assert not self._thread.is_alive(), "MCP fixture server did not stop"
        self._server = self._thread = None


@pytest.fixture(scope="session")
def mcp_server() -> Iterator[McpFixture]:
    server = McpFixture()
    server.start()
    yield server
    if server._server is not None:
        server.stop()
