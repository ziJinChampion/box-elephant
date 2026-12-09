"""A scripted OpenAI-compatible chat completions server on 127.0.0.1, served by uvicorn in a
background thread. It exists for worker processes, where `patch_provider` cannot reach."""

import asyncio
import json
import socket
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

Script = Callable[[list[dict[str, Any]]], dict[str, Any]]
USAGE = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}


def _default(messages: list[dict[str, Any]]) -> dict[str, Any]:
    return {"content": "ok"}


def _tool_calls(reply: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "id": c["id"],
            "type": "function",
            "function": {"name": c["name"], "arguments": json.dumps(c["arguments"])},
        }
        for c in reply.get("tool_calls", [])
    ]


def _completion(model: str, reply: dict[str, Any]) -> dict[str, Any]:
    calls = _tool_calls(reply)
    message: dict[str, Any] = {"role": "assistant", "content": reply.get("content", "")}
    if calls:
        message["tool_calls"] = calls
    return {
        "id": "chatcmpl-fixture",
        "object": "chat.completion",
        "created": 0,
        "model": model,
        "choices": [
            {"index": 0, "message": message, "finish_reason": "tool_calls" if calls else "stop"}
        ],
        "usage": USAGE,
    }


def _chunks(model: str, reply: dict[str, Any]) -> bytes:
    def chunk(choices: list[dict[str, Any]], **extra: Any) -> str:
        body = {
            "id": "chatcmpl-fixture",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": model,
            "choices": choices,
            **extra,
        }
        return f"data: {json.dumps(body)}\n\n"

    calls = _tool_calls(reply)
    deltas: list[dict[str, Any]] = [{"role": "assistant", "content": ""}]
    deltas += [{"content": ch} for ch in reply.get("content", "")]
    deltas += [{"tool_calls": [{"index": i, **c}]} for i, c in enumerate(calls)]
    out = [chunk([{"index": 0, "delta": d, "finish_reason": None}]) for d in deltas]
    finish = "tool_calls" if calls else "stop"
    out.append(chunk([{"index": 0, "delta": {}, "finish_reason": finish}]))
    out.append(chunk([], usage=USAGE))
    out.append("data: [DONE]\n\n")
    return "".join(out).encode()


class LlmFixture:
    def __init__(self) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port: int = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/v1"
        self.requests: list[dict[str, Any]] = []
        self._script: Script = _default
        self._hold_from: int | None = None
        self._released = threading.Event()
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None

    def script(self, fn: Script) -> None:
        self._script = fn

    def hold_from(self, n: int) -> None:
        """Requests from the n-th (1-based) on block until `release()`."""
        self._released.clear()
        self._hold_from = n

    def release(self) -> None:
        self._hold_from = None
        self._released.set()

    def reset(self) -> None:
        self.release()
        self.requests.clear()
        self._script = _default

    async def _completions(self, request: Request) -> Response:
        body = await request.json()
        self.requests.append(body)
        n = len(self.requests)
        if self._hold_from is not None and n >= self._hold_from:
            while not self._released.is_set():
                await asyncio.sleep(0.01)
        reply = self._script(body["messages"])
        if body.get("stream"):
            return Response(_chunks(body["model"], reply), media_type="text/event-stream")
        return JSONResponse(_completion(body["model"], reply))

    def start(self) -> None:
        app = Starlette(routes=[Route("/v1/chat/completions", self._completions, methods=["POST"])])
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            assert self._thread.is_alive(), "LLM fixture server failed to start"
            assert time.monotonic() < deadline, "LLM fixture server did not start"
            time.sleep(0.01)

    def stop(self) -> None:
        assert self._server is not None and self._thread is not None
        self.release()
        self._server.should_exit = True
        self._thread.join(timeout=10)
        assert not self._thread.is_alive(), "LLM fixture server did not stop"


@pytest.fixture(scope="session")
def llm() -> Iterator[LlmFixture]:
    server = LlmFixture()
    server.start()
    yield server
    server.stop()
