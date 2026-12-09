import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from langgraph.graph import START, MessagesState, StateGraph
from langgraph_sdk import get_client
from redis.asyncio import Redis
from sqlalchemy import select, update

from box_elephant.agents.models import Agent
from box_elephant.redis import get_redis
from box_elephant.runtime import events
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.events import EventWriter, stream_key
from box_elephant.runtime.models import Run
from tests.agents.helpers import make_agent, make_model, publish
from tests.conftest import wait_for_status
from tests.factories import api_key_client, project_client

MSG = {"role": "user", "content": "hi"}


@dataclass
class Env:
    c: httpx.AsyncClient  # API key client (works over the live server too)
    owner: httpx.AsyncClient
    agent: dict[str, Any]
    model: str

    def live(self, base_url: str) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=base_url, headers={"Authorization": self.c.headers["Authorization"]}
        )


async def _setup(app, db, name: str = "bot") -> Env:
    owner, _ = await project_client(app, db)
    model = await make_model(owner)
    agent = await make_agent(owner, name, {"model": model}, description="d")
    return Env(await api_key_client(app, owner), owner, agent, model)


async def _thread(c: httpx.AsyncClient, **body: Any) -> str:
    resp = await c.post("/api/lg/threads", json=body)
    assert resp.status_code == 200, resp.text
    return str(resp.json()["thread_id"])


def _body(env: Env, **overrides: Any) -> dict[str, Any]:
    return {"assistant_id": env.agent["id"], "input": {"messages": [MSG]}, **overrides}


async def _run(env: Env, thread_id: str | None = None, **overrides: Any) -> tuple[str, str]:
    thread_id = thread_id or await _thread(env.c)
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env, **overrides))
    assert resp.status_code == 200, resp.text
    return thread_id, str(resp.json()["run_id"])


async def _row(db, run_id: str) -> Run:
    stmt = select(Run).where(Run.id == uuid.UUID(run_id)).execution_options(populate_existing=True)
    return (await db.execute(stmt)).scalar_one()


async def _set_status(db, run_id: str, status: str) -> None:
    await db.execute(update(Run).where(Run.id == uuid.UUID(run_id)).values(status=status))
    await db.commit()


async def sse_events(resp: httpx.Response) -> AsyncIterator[tuple[str | None, str, Any]]:
    id_: str | None = None
    event: str | None = None
    data: str | None = None
    async for line in resp.aiter_lines():
        if line == "":
            if event is not None:
                yield id_, event, json.loads(data or "null")
            id_ = event = data = None
        elif line.startswith("id: "):
            id_ = line[4:]
        elif line.startswith("event: "):
            event = line[7:]
        elif line.startswith("data: "):
            data = line[6:]


async def read_sse(resp: httpx.Response) -> list[tuple[str | None, str, Any]]:
    async with asyncio.timeout(10):
        return [e async for e in sse_events(resp)]


async def _write(run_id: str, *items: tuple[str, Any], end: str | None = "success") -> None:
    w = EventWriter(uuid.UUID(run_id))
    for event, data in items:
        await w.write(event, data)
    if end is not None:
        await w.close(end)


async def _ids(run_id: str) -> list[str]:
    return [i.decode() for i, _ in await get_redis().xrange(stream_key(uuid.UUID(run_id)))]


def _stream_url(thread_id: str, run_id: str) -> str:
    return f"/api/lg/threads/{thread_id}/runs/{run_id}/stream"


# --- info and assistants ---


async def test_info(app, db):
    env = await _setup(app, db)
    resp = await env.c.get("/api/lg/info")
    assert resp.status_code == 200
    assert resp.json() == {
        "version": "0.1.0",
        "flags": {"assistants": True, "crons": False, "langsmith": False},
    }


async def test_assistant_get_by_id_and_by_name(app, db):
    env = await _setup(app, db)
    a = env.agent
    by_id = await env.c.get(f"/api/lg/assistants/{a['id']}")
    assert by_id.status_code == 200, by_id.text
    assert by_id.json() == {
        "assistant_id": a["id"],
        "graph_id": "bot",
        "name": "bot",
        "description": "d",
        "config": {"configurable": {}},
        "context": {},
        "metadata": {},
        "version": 1,
        "created_at": by_id.json()["created_at"],
        "updated_at": by_id.json()["created_at"],
    }
    assert (await env.c.get("/api/lg/assistants/bot")).json() == by_id.json()
    missing = await env.c.get("/api/lg/assistants/nope")
    assert missing.status_code == 404 and missing.json() == {"detail": "assistant not found"}
    assert (await env.c.get(f"/api/lg/assistants/{uuid.uuid4()}")).status_code == 404


async def test_archived_or_external_agent_is_not_an_assistant(app, db):
    env = await _setup(app, db)
    other = await make_agent(env.owner, "old", {"model": env.model})
    assert (await env.owner.delete(f"/api/v1/agents/{other['id']}")).status_code == 204
    await db.execute(
        update(Agent).where(Agent.id == uuid.UUID(env.agent["id"])).values(kind="external")
    )
    await db.commit()
    for ref in (other["id"], "old", env.agent["id"], "bot"):
        resp = await env.c.get(f"/api/lg/assistants/{ref}")
        assert resp.status_code == 404, ref
    assert (await env.c.post("/api/lg/assistants/search", json={})).json() == []
    thread_id = await _thread(env.c)
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env))
    assert resp.status_code == 404 and resp.json() == {"detail": "assistant not found"}


async def test_assistants_search(app, db):
    env = await _setup(app, db, name="x1")
    for name in ("ab1", "x2", "zz"):
        await make_agent(env.owner, name, {"model": env.model})
    # Agent names created through the API cannot hold LIKE wildcards; older rows might.
    for old, new in (("x1", "a_1"), ("x2", "a%1")):
        await db.execute(update(Agent).where(Agent.name == old).values(name=new))
    await db.commit()

    async def names(**body: Any) -> list[str]:
        resp = await env.c.post("/api/lg/assistants/search", json=body)
        assert resp.status_code == 200, resp.text
        return sorted(a["name"] for a in resp.json())

    assert await names() == ["a%1", "a_1", "ab1", "zz"]
    assert await names(graph_id="a_1") == ["a_1"]
    assert await names(graph_id="a") == []
    assert await names(name="a_") == ["a_1"]
    assert await names(name="a%") == ["a%1"]
    assert await names(name="1") == ["a%1", "a_1", "ab1"]
    assert await names(metadata={"k": "v"}) == []
    assert await names(metadata={}) == ["a%1", "a_1", "ab1", "zz"]
    assert len(await names(limit=2)) == 2
    assert len(await names(limit=2, offset=3)) == 1
    resp = await env.c.post("/api/lg/assistants/search", json={"limit": 101})
    assert resp.status_code == 422


# --- threads ---


async def test_threads_search_filters_status_and_metadata(app, db):
    env = await _setup(app, db)
    t1 = await _thread(env.c, metadata={"team": "x", "n": 1})
    t2 = await _thread(env.c, metadata={"team": "y"})
    await _run(env, t2)  # t2 becomes busy

    async def ids(**body: Any) -> list[str]:
        resp = await env.c.post("/api/lg/threads/search", json=body)
        assert resp.status_code == 200, resp.text
        assert all(t["values"] is None for t in resp.json())
        return [t["thread_id"] for t in resp.json()]

    assert sorted(await ids()) == sorted([t1, t2])
    assert await ids(status="busy") == [t2]
    assert await ids(status="idle") == [t1]
    assert await ids(metadata={"team": "x"}) == [t1]
    assert await ids(metadata={"team": "z"}) == []
    assert len(await ids(limit=1)) == 1
    resp = await env.c.post("/api/lg/threads/search", json={"status": "nope"})
    assert resp.status_code == 422


@pytest.mark.parametrize(
    "extra",
    [
        {"ids": [str(uuid.uuid4())]},
        {"values": {"k": "v"}},
        {"sort_by": "created_at"},
        {"sort_order": "asc"},
        {"select": ["thread_id"]},
        {"extract": {"last": "values.messages[-1]"}},
    ],
)
async def test_threads_search_rejects_unimplemented_filters(app, db, extra):
    env = await _setup(app, db)
    resp = await env.c.post("/api/lg/threads/search", json=extra)
    [name] = extra
    assert resp.status_code == 422 and resp.json() == {"detail": f"unsupported field: {name}"}
    assert (await env.c.post("/api/lg/threads/search", json={name: None})).status_code == 200


async def test_threads_search_from_sdk(app, db, live_app):
    env = await _setup(app, db)
    thread_id = await _thread(env.c, metadata={"k": "v"})
    key = env.c.headers["Authorization"].removeprefix("Bearer ")
    client = get_client(url=f"{live_app}/api/lg", api_key=key)
    try:
        assert [t["thread_id"] for t in await client.threads.search()] == [thread_id]
        found = await client.threads.search(status="idle", metadata={"k": "v"}, limit=5, offset=0)
        assert [t["thread_id"] for t in found] == [thread_id]
    finally:
        await client.http.client.aclose()


async def test_thread_state_before_any_run(app, db):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    resp = await env.c.get(f"/api/lg/threads/{thread_id}/state")
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "values": {},
        "next": [],
        "tasks": [],
        "metadata": {},
        "created_at": None,
        "checkpoint": {
            "thread_id": thread_id,
            "checkpoint_ns": "",
            "checkpoint_id": None,
            "checkpoint_map": None,
        },
        "parent_checkpoint": None,
        "interrupts": [],
    }
    assert (await env.c.get(f"/api/lg/threads/{thread_id}")).json()["values"] is None
    assert (await env.c.get(f"/api/lg/threads/{uuid.uuid4()}/state")).status_code == 404


async def test_thread_state_reads_latest_checkpoint(app, db):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    builder = StateGraph(MessagesState)
    builder.add_node("echo", lambda s: {"messages": [("ai", "hello")]})
    builder.add_edge(START, "echo")
    graph = builder.compile(checkpointer=await get_checkpointer())
    await graph.ainvoke({"messages": [("user", "hi")]}, {"configurable": {"thread_id": thread_id}})
    state = (await env.c.get(f"/api/lg/threads/{thread_id}/state")).json()
    assert [m["content"] for m in state["values"]["messages"]] == ["hi", "hello"]
    assert set(state["values"]) == {"messages"}
    assert state["checkpoint"]["checkpoint_id"] and state["created_at"]
    thread = (await env.c.get(f"/api/lg/threads/{thread_id}")).json()
    assert thread["values"] == state["values"]


# --- creating runs ---


async def test_create_background_run(app, db):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env))
    assert resp.status_code == 200, resp.text
    run = resp.json()
    assert set(run) == {
        "run_id",
        "thread_id",
        "assistant_id",
        "created_at",
        "updated_at",
        "status",
        "metadata",
        "multitask_strategy",
    }
    assert run["status"] == "pending" and run["thread_id"] == thread_id
    assert run["assistant_id"] == env.agent["id"] and run["multitask_strategy"] == "enqueue"
    row = await _row(db, run["run_id"])
    assert row.stream_modes == ["values"] and row.agent_version == 1
    assert row.kwargs == {"input": {"messages": [MSG]}, "command": None}


async def test_run_uses_requested_agent_version(app, db):
    env = await _setup(app, db)
    await publish(env.owner, env.agent["id"], {"model": env.model}, base=1)
    _, run_id = await _run(env)
    assert (await _row(db, run_id)).agent_version == 2
    _, run_id = await _run(env, config={"configurable": {"agent_version": 1}})
    assert (await _row(db, run_id)).agent_version == 1
    thread_id = await _thread(env.c)
    resp = await env.c.post(
        f"/api/lg/threads/{thread_id}/runs",
        json=_body(env, config={"configurable": {"agent_version": 9}}),
    )
    assert resp.status_code == 422 and resp.json() == {"detail": "agent version not found"}


@pytest.mark.parametrize(
    "input_",
    [
        None,
        {},
        {"messages": []},
        {"messages": "hi"},
        {"messages": [MSG] * 101},
        {"messages": [MSG], "jump_to": "end"},
        "hi",
    ],
)
async def test_input_validation(app, db, input_):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    body = _body(env, input=input_)
    if input_ is None:
        del body["input"]
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=body)
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize(
    ("extra", "needle"),
    [
        ({"command": {"resume": "x"}}, "command"),
        ({"checkpoint_id": "abc"}, "checkpoint_id"),
        ({"checkpoint": {"checkpoint_id": "abc"}}, "checkpoint"),
        ({"interrupt_before": ["model"]}, "interrupt_before"),
        ({"interrupt_after": "*"}, "interrupt_after"),
        ({"webhook": "https://h.example.com"}, "webhook"),
        ({"after_seconds": 5}, "after_seconds"),
        ({"on_completion": "delete"}, "on_completion"),
        ({"if_not_exists": "create"}, "if_not_exists"),
        ({"durability": "exit"}, "durability"),
        ({"config": {"recursion_limit": 5}}, "config.recursion_limit"),
        ({"config": {"configurable": {"thread_id": "x"}}}, "thread_id"),
        ({"config": {"configurable": {"agent_version": 0}}}, "agent_version"),
        ({"config": {"configurable": {"agent_version": True}}}, "agent_version"),
        ({"config": {"configurable": {"agent_version": 2**31}}}, "agent_version"),
        ({"command": {}}, "command"),
        ({"stream_mode": "events"}, "events"),
        ({"stream_mode": ["values", "debug"]}, "debug"),
        ({"multitask_strategy": "rollback"}, "rollback"),
        ({"on_disconnect": "pause"}, "pause"),
        ({"metadata": {"k": "x" * 16 * 1024}}, "metadata"),
    ],
)
async def test_unsupported_fields(app, db, extra, needle):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env, **extra))
    assert resp.status_code == 422, resp.text
    assert needle in resp.text
    assert (await db.execute(select(Run))).first() is None


async def test_harmless_unknown_fields_are_ignored(app, db):
    env = await _setup(app, db)
    _, run_id = await _run(
        env,
        stream_resumable=True,
        feedback_keys=[],
        if_not_exists="reject",
        durability="async",
        checkpoint_id=None,
        interrupt_before=[],
        stream_mode=["values", "messages-tuple", "values"],
        config={"configurable": {}},
    )
    assert (await _row(db, run_id)).stream_modes == ["values", "messages-tuple"]


@pytest.mark.parametrize(
    "context",
    [
        {f"k{i}": "v" for i in range(51)},
        {"has space": "v"},
        {"k": "x" * 8193},
        {"k": 1},
        {"": "v"},
        {"k" * 101: "v"},
        ["k"],
    ],
)
async def test_context_validation(app, db, context):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env, context=context))
    assert resp.status_code == 422, resp.text


async def test_context_is_accepted(app, db):
    env = await _setup(app, db)
    _, run_id = await _run(env, context={f"k.{i}-_": "x" * 8192 for i in range(50)})
    assert (await _row(db, run_id)).context_enc is not None


async def test_reject_strategy_returns_409(app, db):
    env = await _setup(app, db)
    thread_id, _ = await _run(env)
    resp = await env.c.post(
        f"/api/lg/threads/{thread_id}/runs", json=_body(env, multitask_strategy="reject")
    )
    assert resp.status_code == 409 and resp.json() == {"detail": "thread is busy"}
    await _run(env, thread_id)  # enqueue is fine


async def test_thread_bound_to_other_agent_returns_409(app, db):
    env = await _setup(app, db)
    other = await make_agent(env.owner, "other", {"model": env.model})
    thread_id, _ = await _run(env)
    resp = await env.c.post(
        f"/api/lg/threads/{thread_id}/runs", json=_body(env, assistant_id=other["id"])
    )
    assert resp.status_code == 409 and resp.json() == {"detail": "thread is bound to another agent"}


# --- streaming ---


async def test_stream_headers_and_replay(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _write(
        run_id,
        ("metadata", {"run_id": run_id}),
        ("values", {"n": 1}),
        ("values", {"n": 2}),
        ("values", {"n": 3}),
    )
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "text/event-stream"
        assert resp.headers["cache-control"] == "no-store"
        assert resp.headers["x-accel-buffering"] == "no"
        assert resp.headers["content-location"] == f"/threads/{thread_id}/runs/{run_id}"
        assert resp.headers["location"] == f"/threads/{thread_id}/runs/{run_id}/stream"
        got = await read_sse(resp)
    assert [e for _, e, _ in got] == ["metadata", "values", "values", "values", "end"]
    assert [i for i, _, _ in got] == await _ids(run_id)
    assert [d["n"] for _, e, d in got if e == "values"] == [1, 2, 3]
    assert got[-1][2] == {"run_id": run_id, "status": "success"}


async def test_stream_resumes_after_last_event_id(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _write(run_id, ("metadata", {}), ("values", {"n": 1}), ("values", {"n": 2}))
    url = _stream_url(thread_id, run_id)
    async with env.live(live_app) as lc:
        async with lc.stream("GET", url) as resp:
            full = await read_sse(resp)
        headers = {"Last-Event-ID": str(full[1][0])}
        async with lc.stream("GET", url, headers=headers) as resp:
            assert resp.status_code == 200
            rest = await read_sse(resp)
    assert rest == full[2:]
    assert full[:2] + rest == full


async def test_stream_follows_live_events(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        it = sse_events(resp)
        await _write(run_id, ("metadata", {}), end=None)
        async with asyncio.timeout(5):
            assert (await anext(it))[1] == "metadata"
        await _write(run_id, ("values", {"n": 1}))
        async with asyncio.timeout(5):
            assert [e async for _, e, _ in it] == ["values", "end"]


async def test_join_filters_by_stream_mode(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env, stream_mode=["values", "updates", "messages-tuple"])
    await _write(
        run_id,
        ("metadata", {}),
        ("values", {}),
        ("updates|sub:1", {}),
        ("messages", []),
        ("error", {"error": "E", "message": "m"}),
    )
    url = _stream_url(thread_id, run_id)
    async with env.live(live_app) as lc:
        async with lc.stream("GET", url, params={"stream_mode": "values"}) as resp:
            assert [e for _, e, _ in await read_sse(resp)] == ["metadata", "values", "error", "end"]
        params = [("stream_mode", "messages-tuple"), ("stream_mode", "updates")]
        async with lc.stream("GET", url, params=params) as resp:
            assert [e for _, e, _ in await read_sse(resp)] == [
                "metadata",
                "updates|sub:1",
                "messages",
                "error",
                "end",
            ]
        async with lc.stream("GET", url) as resp:
            assert len(await read_sse(resp)) == 6
    resp = await env.c.get(url, params={"stream_mode": "custom"})
    assert resp.status_code == 422 and "custom" in resp.text


@pytest.mark.parametrize("last_id", ["abc", "1-", "$", "0-0; DROP", "-1-0"])
async def test_invalid_last_event_id(app, db, last_id):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    resp = await env.c.get(_stream_url(thread_id, run_id), headers={"Last-Event-ID": last_id})
    assert resp.status_code == 422 and resp.json() == {"detail": "invalid Last-Event-ID"}


async def test_expired_stream_of_finished_run_ends_immediately(app, db, live_app, monkeypatch):
    monkeypatch.setattr(events, "READ_BLOCK_MS", 100)
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _set_status(db, run_id, "success")
    started = time.monotonic()
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        got = await read_sse(resp)
    assert time.monotonic() - started < 2
    assert got == [(None, "end", {"run_id": run_id, "status": "success"})]


async def test_stream_reports_redis_outage(app, db, live_app, monkeypatch):
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    monkeypatch.setattr(events, "get_blocking_redis", lambda: dead)
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        got = await read_sse(resp)
    await dead.aclose()
    assert got == [
        (
            None,
            "error",
            {"error": "StreamUnavailable", "message": "event stream is unavailable"},
        )
    ]


async def test_heartbeat_comment_on_idle_stream(app, db, live_app, monkeypatch):
    monkeypatch.setattr(events, "READ_BLOCK_MS", 100)
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _set_status(db, run_id, "running")
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        async with asyncio.timeout(5):
            lines = resp.aiter_lines()
            while await anext(lines) != ": heartbeat":
                pass
            assert await anext(lines) == ""  # a comment is a complete SSE block
            # Still open: a later event arrives on the same connection.
            await _write(run_id, ("values", {}))
            rest = [line async for line in lines if line.startswith("event: ")]
            assert rest == ["event: values", "event: end"]


async def test_create_and_stream_returns_run_location(app, db, live_app):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    url = f"/api/lg/threads/{thread_id}/runs/stream"
    async with env.live(live_app) as lc, lc.stream("POST", url, json=_body(env)) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "text/event-stream"
        location = resp.headers["content-location"]
        prefix = f"/threads/{thread_id}/runs/"
        assert location.startswith(prefix)
        run_id = location.removeprefix(prefix)
        assert resp.headers["location"] == f"{location}/stream"
        assert (await _row(db, run_id)).status == "pending"
        await _write(run_id, ("metadata", {"run_id": run_id}))
        assert [e for _, e, _ in await read_sse(resp)] == ["metadata", "end"]
    for body, status in [
        (_body(env, assistant_id="nope"), 404),
        (_body(env, input={}), 422),
        (_body(env, multitask_strategy="reject"), 409),
    ]:
        assert (await env.c.post(url, json=body)).status_code == status


@pytest.mark.parametrize("on_disconnect", ["cancel", "continue", None])
async def test_disconnect_cancels_when_requested(app, db, live_app, on_disconnect):
    env = await _setup(app, db)
    thread_id = await _thread(env.c)
    body = _body(env) if on_disconnect is None else _body(env, on_disconnect=on_disconnect)
    url = f"/api/lg/threads/{thread_id}/runs/stream"
    async with env.live(live_app) as lc, lc.stream("POST", url, json=body) as resp:
        run_id = resp.headers["content-location"].rsplit("/", 1)[1]
        await _write(run_id, ("metadata", {}), end=None)
        async with asyncio.timeout(5):
            assert (await anext(sse_events(resp)))[1] == "metadata"
    if on_disconnect == "cancel":
        await wait_for_status(db, uuid.UUID(run_id), "cancelled")
        key = stream_key(uuid.UUID(run_id))
        async with asyncio.timeout(5):  # other clients on this stream get an `end`
            while (await get_redis().xrevrange(key, count=1))[0][1][b"event"] != b"end":
                await asyncio.sleep(0.02)
    else:
        await asyncio.sleep(0.5)
        assert (await _row(db, run_id)).status == "pending"


async def test_join_cancel_on_disconnect(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _write(run_id, ("metadata", {}), end=None)
    url = _stream_url(thread_id, run_id)
    async with env.live(live_app) as lc:
        async with lc.stream("GET", url, params={"cancel_on_disconnect": "false"}) as resp:
            assert (await anext(sse_events(resp)))[1] == "metadata"
        await asyncio.sleep(0.5)
        assert (await _row(db, run_id)).status == "pending"
        async with lc.stream("GET", url, params={"cancel_on_disconnect": "true"}) as resp:
            assert (await anext(sse_events(resp)))[1] == "metadata"
    await wait_for_status(db, uuid.UUID(run_id), "cancelled")


async def test_cancel_endpoint(app, db, live_app):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    cancel = f"/api/lg/threads/{thread_id}/runs/{run_id}/cancel"
    assert (await env.c.post(cancel, params={"wait": 1})).status_code == 422
    resp = await env.c.post(cancel, params={"action": "rollback"})
    assert resp.status_code == 422 and "rollback" in resp.text
    async with env.live(live_app) as lc, lc.stream("GET", _stream_url(thread_id, run_id)) as resp:
        resp_cancel = await env.c.post(cancel, params={"wait": 0, "action": "interrupt"})
        assert resp_cancel.status_code == 204, resp_cancel.text
        got = await read_sse(resp)
    assert got == [((await _ids(run_id))[0], "end", {"run_id": run_id, "status": "cancelled"})]
    assert (await _row(db, run_id)).status == "cancelled"
    resp = await env.c.post(cancel)
    assert resp.status_code == 409 and resp.json() == {"detail": "run is not active"}
    missing = f"/api/lg/threads/{thread_id}/runs/{uuid.uuid4()}/cancel"
    assert (await env.c.post(missing)).status_code == 404


async def test_cancel_running_run_publishes_without_ending_stream(app, db):
    env = await _setup(app, db)
    thread_id, run_id = await _run(env)
    await _set_status(db, run_id, "running")
    resp = await env.c.post(f"/api/lg/threads/{thread_id}/runs/{run_id}/cancel")
    assert resp.status_code == 204
    row = await _row(db, run_id)
    assert row.status == "running" and row.cancel_requested
    assert await _ids(run_id) == []


# --- listing ---


async def test_runs_list_and_get(app, db):
    env = await _setup(app, db)
    thread_id, first = await _run(env)
    _, second = await _run(env, thread_id)
    _, other = await _run(env)
    await _set_status(db, first, "success")
    base = f"/api/lg/threads/{thread_id}/runs"
    listed = (await env.c.get(base)).json()
    assert [r["run_id"] for r in listed] == [second, first]
    assert [r["run_id"] for r in (await env.c.get(base, params={"status": "success"})).json()] == [
        first
    ]
    assert len((await env.c.get(base, params={"limit": 1, "offset": 1})).json()) == 1
    assert (await env.c.get(f"/api/lg/threads/{uuid.uuid4()}/runs")).status_code == 404
    got = await env.c.get(f"{base}/{first}")
    assert got.status_code == 200 and got.json()["status"] == "success"
    assert got.json() == {**listed[1], "status": "success", "updated_at": got.json()["updated_at"]}
    assert (await env.c.get(f"{base}/{other}")).status_code == 404
    assert (await env.c.get(f"{base}/{uuid.uuid4()}")).status_code == 404


async def test_admin_runs_list(app, db):
    env = await _setup(app, db)
    thread_id, first = await _run(env)
    other_thread, second = await _run(env)
    await _set_status(db, first, "success")
    listed = (await env.c.get("/api/v1/runs")).json()
    assert [r["id"] for r in listed] == [second, first]
    assert set(listed[0]) == {
        "id",
        "thread_id",
        "agent_id",
        "agent_version",
        "status",
        "attempts",
        "created_at",
        "started_at",
        "finished_at",
        "usage",
        "error",
    }
    assert listed[0]["agent_id"] == env.agent["id"] and listed[0]["thread_id"] == other_thread
    for params, expected in [
        ({"status": "success"}, [first]),
        ({"thread_id": thread_id}, [first]),
        ({"limit": 1, "offset": 1}, [first]),
    ]:
        resp = await env.c.get("/api/v1/runs", params=params)
        assert [r["id"] for r in resp.json()] == expected
    assert (await env.c.get("/api/v1/runs", params={"limit": 201})).status_code == 422


# --- tenancy and auth ---


async def test_run_routes_are_invisible_from_other_project(app, db, live_app):
    a = await _setup(app, db)
    b = await _setup(app, db)
    thread_id, run_id = await _run(a)
    t = f"/api/lg/threads/{thread_id}"
    r = f"{t}/runs/{run_id}"
    for method, url, body in [
        ("POST", f"{t}/runs", _body(b)),
        ("POST", f"{t}/runs/stream", _body(b)),
        ("GET", f"{t}/runs", None),
        ("GET", r, None),
        ("GET", f"{r}/stream", None),
        ("POST", f"{r}/cancel", None),
        ("GET", f"{t}/state", None),
        ("GET", t, None),
    ]:
        resp = await b.c.request(method, url, json=body)
        assert resp.status_code == 404, (method, url, resp.text)
    async with b.live(live_app) as lc, lc.stream("GET", f"{r}/stream") as resp:
        assert resp.status_code == 404
    assert (await b.c.get("/api/v1/runs")).json() == []
    assert (await b.c.post("/api/lg/threads/search", json={})).json() == []
    assert (await _row(db, run_id)).status == "pending"


async def test_assistant_of_other_project_is_not_found(app, db):
    a = await _setup(app, db)
    b = await _setup(app, db, name="other")
    own_thread = await _thread(b.c)
    for ref in (a.agent["id"], "bot"):
        resp = await b.c.post(f"/api/lg/threads/{own_thread}/runs", json=_body(b, assistant_id=ref))
        assert resp.status_code == 404 and resp.json() == {"detail": "assistant not found"}
        assert (await b.c.get(f"/api/lg/assistants/{ref}")).status_code == 404
    assert [x["name"] for x in (await b.c.post("/api/lg/assistants/search", json={})).json()] == [
        "other"
    ]
    assert (await db.execute(select(Run))).first() is None


async def test_api_key_and_x_api_key_can_use_run_api(app, db):
    env = await _setup(app, db)
    key = env.c.headers["Authorization"].removeprefix("Bearer ")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers={"X-Api-Key": key}
    ) as xc:
        for c in (env.c, xc):
            assert (await c.get("/api/lg/info")).status_code == 200
            thread_id = await _thread(c)
            resp = await c.post(f"/api/lg/threads/{thread_id}/runs", json=_body(env))
            assert resp.status_code == 200, resp.text
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as anon:
        assert (await anon.get("/api/lg/info")).status_code == 401
