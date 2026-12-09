"""The run API driven through `langgraph-sdk`, with the model served over HTTP by `llm`."""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlsplit

from langgraph_sdk import get_client
from langgraph_sdk.client import LangGraphClient
from langgraph_sdk.schema import StreamPart

from tests.agents.helpers import make_agent
from tests.conftest import wait_for_status
from tests.factories import project_client

AGENT = "bot"
MSG = {"role": "user", "content": "hi"}
MODES = ["values", "messages-tuple"]


def echo_then_done(messages: list[dict[str, Any]]) -> dict[str, Any]:
    """Calls echo first, then answers `done`."""
    if messages[-1]["role"] == "tool":
        return {"content": "done"}
    call = {"id": f"call_{len(messages)}", "name": "mcp__srv__echo", "arguments": {"text": "ping"}}
    return {"content": "", "tool_calls": [call]}


async def sdk_setup(
    app, db, llm, mcp_server, require_approval: list[str] | None = None, parent: str | None = None
) -> str:
    """A project with an `openai_compatible` model on `llm` and an agent using `mcp_server`
    (its mount gated by `require_approval`), plus an agent named `parent` that mounts it as a
    subagent when given; returns the project's API key."""
    llm.reset()
    owner, _ = await project_client(app, db)
    resp = await owner.post(
        "/api/v1/model-providers",
        json={"name": "llm", "type": "openai_compatible", "base_url": llm.url},
    )
    assert resp.status_code == 201, resp.text
    resp = await owner.post(
        "/api/v1/models", json={"provider_id": resp.json()["id"], "name": "m", "model_id": "x"}
    )
    assert resp.status_code == 201, resp.text
    model = resp.json()["id"]
    body = {"name": "srv", "url": mcp_server.url, "auth_type": "none"}
    resp = await owner.post("/api/v1/mcp-servers", json=body)
    assert resp.status_code == 201 and resp.json()["status"] == "ok", resp.text
    mount = {"server": resp.json()["id"], "require_approval": require_approval or []}
    child = await make_agent(owner, AGENT, {"model": model, "mcp_servers": [mount]})
    if parent:
        sub = {"agent": child["id"], "description": "does sub-tasks"}
        await make_agent(owner, parent, {"model": model, "subagents": [sub]})
    resp = await owner.post("/api/v1/api-keys", json={"name": "sdk"})
    assert resp.status_code == 201, resp.text
    return str(resp.json()["key"])


@contextlib.asynccontextmanager
async def sdk(base_url: str, key: str) -> AsyncIterator[LangGraphClient]:
    client = get_client(url=f"{base_url}/api/lg", api_key=key)
    try:
        yield client
    finally:
        await client.http.client.aclose()


async def collect(parts: AsyncIterator[StreamPart]) -> list[StreamPart]:
    async with asyncio.timeout(30):
        return [p async for p in parts]


def text_of(parts: list[StreamPart]) -> str:
    # messages-tuple events carry [message chunk, metadata]; tool results stream there too.
    chunks = [p.data[0] for p in parts if p.event == "messages"]
    return "".join(c["content"] for c in chunks if c["type"] != "tool")


async def until(predicate, timeout: float = 10.0) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.02)


async def test_main_flow(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.script(echo_then_done)
    async with sdk(live_app, key) as client:
        assert [a["name"] for a in await client.assistants.search()] == [AGENT]
        thread_id = (await client.threads.create())["thread_id"]
        parts = await collect(
            client.runs.stream(thread_id, AGENT, input={"messages": [MSG]}, stream_mode=MODES)
        )
        assert parts[0].event == "metadata"
        run_id = parts[0].data["run_id"]
        assert text_of(parts) == "done"
        last_values = [p.data for p in parts if p.event == "values"][-1]
        assert [m["type"] for m in last_values["messages"]] == ["human", "ai", "tool", "ai"]
        assert parts[-1].event == "end"
        state = await client.threads.get_state(thread_id)
        assert len(state["values"]["messages"]) == 4
        assert (await client.threads.get(thread_id))["status"] == "idle"
        assert (await client.runs.get(thread_id, run_id))["status"] == "success"


async def test_background_run_and_join_stream(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.script(echo_then_done)
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        run = await client.runs.create(
            thread_id, AGENT, input={"messages": [MSG]}, stream_mode=MODES
        )
        live = await collect(client.runs.join_stream(thread_id, run["run_id"]))
        assert live[-1].event == "end"
        assert (await client.runs.get(thread_id, run["run_id"]))["status"] == "success"
        replay = await collect(client.runs.join_stream(thread_id, run["run_id"]))
        assert replay[0].event == "metadata" and replay[-1].event == "end"
        # A join may start after the first events were written; the replay has all of them.
        assert replay[-len(live) :] == live


async def test_cancel(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.hold_from(1)
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        run = await client.runs.create(thread_id, AGENT, input={"messages": [MSG]})
        await until(lambda: len(llm.requests) == 1)
        await client.runs.cancel(thread_id, run["run_id"])
        await wait_for_status(db, uuid.UUID(run["run_id"]), "cancelled")
        assert (await client.runs.get(thread_id, run["run_id"]))["status"] == "cancelled"


async def test_second_turn_sees_history(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.script(lambda messages: {"content": f"reply-{len(llm.requests)}"})
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        for text in ("first", "second"):
            msg = {"role": "user", "content": text}
            await collect(client.runs.stream(thread_id, AGENT, input={"messages": [msg]}))
    sent = [(m["role"], m["content"]) for m in llm.requests[-1]["messages"]]
    assert sent[-3:] == [("user", "first"), ("assistant", "reply-1"), ("user", "second")]


async def test_sdk_reconnects_with_last_event_id(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.script(echo_then_done)
    llm.hold_from(2)
    target = urlsplit(live_app)
    connections = 0
    cut = asyncio.Event()

    async def pipe(reader, writer, events_left: int | None) -> None:
        seen = 0
        try:
            while data := await reader.read(65536):
                if events_left is not None:
                    # Forward up to the end of the `events_left`-th SSE event, then cut.
                    end = -1
                    for _ in range(events_left - seen):
                        end = data.find(b"\n\n", end + 1)
                        if end < 0:
                            break
                        seen += 1
                    if seen == events_left:
                        writer.write(data[: end + 2])
                        await writer.drain()
                        cut.set()
                        return
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()

    async def handle(client_r, client_w) -> None:
        nonlocal connections
        connections += 1
        first = connections == 1
        server_r, server_w = await asyncio.open_connection(target.hostname, target.port)
        # Cutting either direction closes both ends: each pipe closes its writer when done.
        await asyncio.gather(
            pipe(client_r, server_w, None),
            pipe(server_r, client_w, 2 if first else None),
            return_exceptions=True,
        )

    proxy = await asyncio.start_server(handle, "127.0.0.1", 0)
    proxy_url = f"http://127.0.0.1:{proxy.sockets[0].getsockname()[1]}"

    async def release_after_cut() -> None:
        await cut.wait()
        llm.release()

    releaser = asyncio.create_task(release_after_cut())
    try:
        async with sdk(live_app, key) as direct:
            thread_id = (await direct.threads.create())["thread_id"]
        async with sdk(proxy_url, key) as client:
            parts = await collect(
                client.runs.stream(thread_id, AGENT, input={"messages": [MSG]}, stream_mode=MODES)
            )
            run_id = parts[0].data["run_id"]
            replay = await collect(client.runs.join_stream(thread_id, run_id))
    finally:
        releaser.cancel()
        proxy.close()
        await proxy.wait_closed()
    assert cut.is_set() and connections >= 2
    ids = [p.id for p in parts]
    assert len(ids) == len(set(ids))
    assert ids == [p.id for p in replay]
    assert parts[-1].event == "end"
