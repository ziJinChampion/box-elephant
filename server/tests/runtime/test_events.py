import asyncio
import dataclasses
import datetime
import json
import uuid

import pytest
from langchain_core.messages import AIMessage, AIMessageChunk
from langgraph.types import Interrupt
from redis.asyncio import Redis

from box_elephant.redis import get_redis
from box_elephant.runtime import events
from box_elephant.runtime.events import (
    EVENT_ID,
    EventWriter,
    StoredEvent,
    StreamUnavailable,
    event_name,
    jsonable,
    read_events,
    sse,
    stream_key,
    write_end,
)
from box_elephant.settings import get_settings


@dataclasses.dataclass
class _Inner:
    n: int


@dataclasses.dataclass
class _Outer:
    inner: _Inner
    items: list[_Inner]


def test_jsonable():
    chunk = AIMessageChunk(content="hi")
    call = AIMessage(content="", tool_calls=[{"name": "t", "args": {"a": 1}, "id": "c1"}])
    out = jsonable(
        {
            "chunk": chunk,
            "call": call,
            "pair": (chunk, {"langgraph_node": "model"}),
            "interrupt": Interrupt(value={"a": 1}, id="x"),
            "nested": _Outer(_Inner(1), [_Inner(2)]),
            "uuid": uuid.uuid4(),
            "when": datetime.datetime(2026, 1, 1),
            "set": {1},
        }
    )
    json.dumps(out)
    assert out["chunk"]["type"] == "AIMessageChunk"
    assert out["call"]["tool_calls"][0]["name"] == "t"
    assert len(out["pair"]) == 2 and out["pair"][1] == {"langgraph_node": "model"}
    assert out["interrupt"] == {"id": "x", "value": {"a": 1}}
    assert out["nested"] == {"inner": {"n": 1}, "items": [{"n": 2}]}
    assert out["set"] == [1]


SCHEMA = {"type": "object"}


@pytest.mark.parametrize(
    ("schema", "kwargs", "expected"),
    [
        (None, {}, {"id": "x", "value": {"a": 1}}),
        ({}, {}, {"id": "x", "value": {"a": 1}}),
        (SCHEMA, {}, {"id": "x", "value": {"a": 1}, "response_schema": SCHEMA}),
        (
            None,
            {"interrupt_paths": {"x": ["a", "b"]}, "root": "a"},
            {"id": "x", "value": {"a": 1}, "agent_path": ["a", "b"]},
        ),
        (
            None,
            {"interrupt_paths": {"y": ["a", "b"]}, "root": "a"},
            {"id": "x", "value": {"a": 1}, "agent_path": ["a"]},
        ),
    ],
)
def test_jsonable_interrupt(schema, kwargs, expected):
    intr = Interrupt(value={"a": 1}, id="x", response_schema=schema)
    assert jsonable(intr, **kwargs) == expected
    nested = jsonable({"__interrupt__": (intr, intr)}, **kwargs)
    assert nested == {"__interrupt__": [expected, expected]}


class _Opaque:
    def __str__(self) -> str:
        return "opaque!"


def test_jsonable_falls_back_to_str():
    u, when = uuid.uuid4(), datetime.datetime(2026, 1, 1)
    assert jsonable([u, when, _Opaque()]) == [str(u), str(when), "opaque!"]
    assert jsonable({1: "a", None: "b"}) == {"1": "a", "None": "b"}


def test_jsonable_non_finite_floats():
    out = jsonable({"a": float("nan"), "b": [float("inf"), -float("inf")], "c": 1.5})
    assert out == {"a": None, "b": [None, None], "c": 1.5}
    json.dumps(out, allow_nan=False)


def test_event_name():
    assert event_name("values", ()) == "values"
    assert event_name("updates", ("tools:abc", "tools:def")) == "updates|tools:abc|tools:def"


async def _drain(run_id, n, last_id=None):
    out = []
    async for ev in read_events(run_id, last_id):
        if ev is not None:
            out.append(ev)
            if len(out) == n:
                return out
    return out


async def _write_five(run_id):
    w = EventWriter(run_id)
    for i in range(5):
        await w.write("values", {"i": i})


async def test_write_then_read_in_order(app):
    run_id = uuid.uuid4()
    await _write_five(run_id)
    got = await _drain(run_id, 5)
    assert [json.loads(e.data)["i"] for e in got] == list(range(5))
    assert all(EVENT_ID.match(e.id) and e.event == "values" for e in got)
    assert [e.id for e in got] == sorted(
        (e.id for e in got), key=lambda i: tuple(map(int, i.split("-")))
    )


async def test_read_resumes_after_last_id(app):
    run_id = uuid.uuid4()
    await _write_five(run_id)
    first = await _drain(run_id, 2)
    got = await _drain(run_id, 3, first[1].id)
    assert [json.loads(e.data)["i"] for e in got] == [2, 3, 4]


async def test_read_follows_live_writes(app):
    run_id = uuid.uuid4()
    reader = read_events(run_id, None)
    task = asyncio.ensure_future(anext(reader))
    await asyncio.sleep(0.2)
    await EventWriter(run_id).write("custom", {"x": 1})
    ev = await asyncio.wait_for(task, 5)
    assert ev == StoredEvent(ev.id, "custom", '{"x":1}')
    await reader.aclose()


async def test_idle_tick(app, monkeypatch):
    monkeypatch.setattr(events, "READ_BLOCK_MS", 100)
    assert await anext(read_events(uuid.uuid4(), None)) is None


async def test_close_writes_error_then_end_and_sets_ttl(app):
    run_id = uuid.uuid4()
    w = EventWriter(run_id)
    await w.write("values", {})
    await w.close("error", {"error": "Boom", "message": "bad"})
    got = await _drain(run_id, 3)
    assert [e.event for e in got] == ["values", "error", "end"]
    assert json.loads(got[1].data) == {"error": "Boom", "message": "bad"}
    assert json.loads(got[2].data) == {"run_id": str(run_id), "status": "error"}
    ttl = await get_redis().ttl(stream_key(run_id))
    assert 0 < ttl <= get_settings().stream_ttl_seconds


async def test_write_end_without_error(app):
    run_id = uuid.uuid4()
    await write_end(run_id, "success")
    got = await _drain(run_id, 1)
    assert got[0].event == "end"


async def test_maxlen_bounds_stream(app, monkeypatch):
    monkeypatch.setenv("BE_STREAM_MAXLEN", "50")
    get_settings.cache_clear()
    run_id = uuid.uuid4()
    try:
        w = EventWriter(run_id)
        for i in range(2000):
            await w.write("values", {"i": i})
        assert await get_redis().xlen(stream_key(run_id)) < 400
    finally:
        monkeypatch.undo()
        get_settings.cache_clear()


async def test_oversized_event_is_dropped(app, monkeypatch):
    monkeypatch.setattr(events, "MAX_EVENT_BYTES", 100)
    run_id = uuid.uuid4()
    w = EventWriter(run_id)
    await w.write("values", {"big": "x" * 500})
    await w.write("values", {"ok": 1})
    got = await _drain(run_id, 1)
    assert json.loads(got[0].data) == {"ok": 1}
    assert await get_redis().xlen(stream_key(run_id)) == 1


async def test_write_survives_redis_outage(monkeypatch):
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    monkeypatch.setattr(events, "get_redis", lambda: dead)
    try:
        w = EventWriter(uuid.uuid4())
        await w.write("values", {})
        await w.close("error", {"error": "E", "message": "m"})
    finally:
        await dead.aclose()


async def test_read_raises_stream_unavailable(monkeypatch):
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    monkeypatch.setattr(events, "get_blocking_redis", lambda: dead)
    try:
        with pytest.raises(StreamUnavailable):
            await anext(read_events(uuid.uuid4(), None))
    finally:
        await dead.aclose()


def test_sse_encoding():
    ev = StoredEvent("1-0", "values", '{"t":"你好"}')
    assert sse(ev) == 'id: 1-0\nevent: values\ndata: {"t":"你好"}\n\n'.encode()
    assert events.sse_comment("hb") == b": hb\n\n"
