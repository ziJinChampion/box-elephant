import asyncio
import json
import uuid
from collections import Counter
from typing import Any, TypedDict

import httpx
import pytest
from langchain_core.callbacks import UsageMetadataCallbackHandler
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langgraph.graph import END, START, StateGraph
from sqlalchemy import select, text

from box_elephant.app import create_app
from box_elephant.db import get_engine
from box_elephant.redis import get_redis
from box_elephant.runtime import events, harness, queue
from box_elephant.runtime import tools as runtime_tools
from box_elephant.runtime import worker as worker_mod
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.context import RunContext
from box_elephant.runtime.events import read_events, stream_key
from box_elephant.runtime.harness import BuiltAgent
from box_elephant.runtime.models import Run, Thread
from box_elephant.runtime.queue import RunSpec
from box_elephant.runtime.worker import Worker, execute
from box_elephant.settings import get_settings
from tests.conftest import fast_worker_settings, wait_for_status
from tests.fakes import RaisingChatModel
from tests.runtime.test_harness import SECRET, Env, _agent, _call, _env, _mcp, _reply

SLOW = "slow"


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    fast_worker_settings(monkeypatch)


class Gate:
    """Counts MCP tool calls by their `text` argument; holds the first `times` calls whose text
    is `word` until `release` is set."""

    def __init__(self, word: str = SLOW, times: int = 10**9) -> None:
        self.word, self.times = word, times
        self.calls: Counter[str] = Counter()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        gate = self

        class Gated(httpx.AsyncHTTPTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                body = request.content
                if b'"tools/call"' in body:
                    word = json.loads(body)["params"]["arguments"].get("text")
                    gate.calls[word] += 1
                    if word == gate.word and gate.calls[word] <= gate.times:
                        gate.entered.set()
                        await gate.release.wait()
                return await super().handle_async_request(request)

        def factory(**kw: Any) -> httpx.AsyncClient:
            return httpx.AsyncClient(
                transport=Gated(), headers=kw.get("headers"), timeout=kw.get("timeout")
            )

        monkeypatch.setattr(runtime_tools, "guarded_client", factory)


def echo_calls(*words: str, done: str = "done"):
    """Calls the echo tool once per word, in order, then answers."""

    def fn(messages: list[BaseMessage]) -> AIMessage:
        n = sum(isinstance(m, ToolMessage) for m in messages)
        if n < len(words):
            return _reply(calls=[_call("mcp__srv__echo", {"text": words[n]}, messages)])
        return _reply(done)

    return fn


def _spec(agent_id: str, **overrides: Any) -> RunSpec:
    values: dict[str, Any] = {
        "agent_id": uuid.UUID(agent_id),
        "agent_version": 1,
        "input": {"messages": [{"role": "user", "content": "hi"}]},
        "command": None,
        "context": {},
        "stream_modes": ["values"],
        "stream_subgraphs": False,
        "multitask_strategy": "enqueue",
        "metadata": {},
    }
    return RunSpec(**{**values, **overrides})


async def _new_run(db, env: Env, agent_id: str, thread_id=None, **overrides) -> Run:
    if thread_id is None:
        thread_id = (await queue.create_thread(db, env.scope, {})).id
    return await queue.create_run(db, env.scope, thread_id, _spec(agent_id, **overrides))


async def _thread(db, thread_id: uuid.UUID) -> Thread:
    stmt = select(Thread).where(Thread.id == thread_id).execution_options(populate_existing=True)
    return (await db.execute(stmt)).scalar_one()


async def _events(run_id: uuid.UUID) -> list[tuple[str, Any]]:
    """Every event up to and including `end`."""

    async def collect() -> list[tuple[str, Any]]:
        out: list[tuple[str, Any]] = []
        async for ev in read_events(run_id, None):
            if ev is not None:
                out.append((ev.event, json.loads(ev.data)))
                if ev.event == "end":
                    return out
        raise AssertionError("unreachable")

    return await asyncio.wait_for(collect(), 10)


async def _all_events(run_id: uuid.UUID) -> list[tuple[str, Any]]:
    entries = await get_redis().xrange(stream_key(run_id))
    return [(f[b"event"].decode(), json.loads(f[b"data"])) for _, f in entries]


async def _checkpoint_messages(thread_id: uuid.UUID) -> list[BaseMessage]:
    saved = await (await get_checkpointer()).aget_tuple(
        {"configurable": {"thread_id": str(thread_id)}}
    )
    return [] if saved is None else saved.checkpoint["channel_values"].get("messages", [])


async def _until(predicate, timeout: float = 10.0) -> None:
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(0.02)


async def _make_stale(run_id: uuid.UUID) -> None:
    async with get_engine().begin() as conn:
        await conn.execute(
            text("UPDATE runs SET heartbeat_at = now() - interval '1 hour' WHERE id = :id"),
            {"id": run_id},
        )


class Running:
    """Workers started for the duration of an `async with`."""

    def __init__(self, n: int = 1) -> None:
        self.workers = [Worker() for _ in range(n)]
        self.tasks: list[asyncio.Task[None]] = []

    async def __aenter__(self) -> "Running":
        self.tasks = [asyncio.create_task(w.run()) for w in self.workers]
        return self

    async def __aexit__(self, *exc: object) -> None:
        for w in self.workers:
            await w.stop()
        await asyncio.gather(*self.tasks)


# --- success path ---


async def test_run_succeeds(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    agent_id = await _agent(env, mcp_servers=[{"server": sid}])
    run = await _new_run(db, env, agent_id)
    row = await wait_for_status(db, run.id, "success")
    messages = await _checkpoint_messages(run.thread_id)
    assert [m.type for m in messages] == ["human", "ai"]
    assert row.usage == {
        "input_tokens": 3,
        "output_tokens": 2,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
    }
    assert row.context_enc is None and row.error is None
    assert (await _thread(db, run.thread_id)).status == "idle"
    resp = await env.c.get(f"/api/v1/mcp-servers/{sid}")
    assert row.catalog_hashes == {sid: resp.json()["catalog_hash"]}


async def test_event_sequence(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch)
    run = await _new_run(db, env, await _agent(env), stream_modes=["values", "messages-tuple"])
    evs = await _events(run.id)
    assert evs[0] == ("metadata", {"run_id": str(run.id), "attempt": 1})
    assert evs[-1] == ("end", {"run_id": str(run.id), "status": "success"})
    names = {name for name, _ in evs[1:-1]}
    assert names == {"values", "messages"}
    for name, data in evs:
        if name == "messages":
            assert isinstance(data, list) and len(data) == 2


class _S(TypedDict):
    x: int


@pytest.mark.parametrize("flag", [False, True])
async def test_subgraph_events_are_filtered_by_flag(app, db, monkeypatch, flag):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    inner = StateGraph(_S)
    inner.add_node("inc", lambda s: {"x": s["x"] + 1})
    inner.add_edge(START, "inc")
    inner.add_edge("inc", END)
    outer = StateGraph(_S)
    outer.add_node("sub", inner.compile())
    outer.add_edge(START, "sub")
    outer.add_edge("sub", END)
    graph = outer.compile(checkpointer=await get_checkpointer())

    async def fake_build(db_, scope, agent_id_, version, *, run_id, forward, usage_base, **kw):
        context = RunContext(
            scope, run_id, forward, UsageMetadataCallbackHandler(), usage_base, 10**9, []
        )
        return BuiltAgent(graph, context, {}, [env.models["main"]])

    monkeypatch.setattr(worker_mod, "build_agent", fake_build)
    run = await _new_run(
        db, env, agent_id, input={"x": 0}, stream_modes=["values"], stream_subgraphs=flag
    )
    claimed = await queue.claim("w1")
    assert claimed is not None and claimed.id == run.id
    await execute(claimed, lambda: None)
    evs = await _events(run.id)
    assert evs[-1][1]["status"] == "success"
    assert any("|" in name for name, _ in evs) is flag


async def test_forward_context_reaches_mcp_and_is_wiped(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, echo_calls("x"))
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    sid = await _mcp(
        env, mcp_server, auth_type="forward", forward_rules=rules, context={"user_token": "B t"}
    )
    agent_id = await _agent(env, mcp_servers=[{"server": sid}])
    run = await _new_run(db, env, agent_id, context={"user_token": "Bearer fwd-77"})
    row = await wait_for_status(db, run.id, "success")
    assert mcp_server.last_headers["authorization"] == "Bearer fwd-77"
    assert row.context_enc is None
    assert "fwd-77" not in json.dumps(await _events(run.id))


# --- ordering and concurrency ---


async def test_runs_on_one_thread_are_serial_and_ordered(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch, lambda m: _reply(f"seen {len(m)}"))
    agent_id = await _agent(env)
    thread = await queue.create_thread(db, env.scope, {})
    runs = [
        await _new_run(
            db, env, agent_id, thread.id, input={"messages": [{"role": "user", "content": w}]}
        )
        for w in ("one", "two", "three")
    ]
    count = text(
        "SELECT count(*) FILTER (WHERE status = 'running'), "
        "count(*) FILTER (WHERE status = 'success') FROM runs WHERE thread_id = :t"
    )
    async with Running(2):
        async with asyncio.timeout(10):
            while True:
                async with get_engine().connect() as conn:
                    running, done = (await conn.execute(count, {"t": thread.id})).one()
                assert running <= 1
                if done == 3:
                    break
                await asyncio.sleep(0.02)
    last = env.calls[-1]
    assert [m.content for m in last if isinstance(m, HumanMessage)] == ["one", "two", "three"]
    for r in runs:
        assert (await wait_for_status(db, r.id, "success")).attempts == 1


async def test_runs_on_different_threads_run_concurrently(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    Gate().install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    a = await _new_run(db, env, agent_id)
    b = await _new_run(db, env, agent_id)
    await wait_for_status(db, a.id, "running")
    await wait_for_status(db, b.id, "running")


# --- cancellation ---


async def _blocked_run(app, db, monkeypatch, mcp_server, fn=None) -> tuple[Env, Run, Gate]:
    env = await _env(app, db, monkeypatch, fn or echo_calls(SLOW))
    gate = Gate()
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)
    await asyncio.wait_for(gate.entered.wait(), 10)
    return env, run, gate


async def test_cancel_running_run(app, db, monkeypatch, mcp_server):
    # Heartbeats too slow to matter: only the pub/sub notice can cancel within 2 s.
    monkeypatch.setenv("BE_HEARTBEAT_INTERVAL_SECONDS", "30")
    monkeypatch.setenv("BE_HEARTBEAT_TIMEOUT_SECONDS", "90")
    get_settings.cache_clear()
    async with Running():
        await _cancel_running_run(app, db, monkeypatch, mcp_server)


async def _cancel_running_run(app, db, monkeypatch, mcp_server) -> None:
    env, run, _ = await _blocked_run(app, db, monkeypatch, mcp_server)
    await queue.request_cancel(db, env.scope, run.thread_id, run.id)
    await wait_for_status(db, run.id, "cancelled", timeout=2)
    assert (await _events(run.id))[-1][1]["status"] == "cancelled"
    assert (await _thread(db, run.thread_id)).status == "idle"


async def test_cancel_is_noticed_by_heartbeat_when_pubsub_is_lost(
    app, db, monkeypatch, mcp_server, worker
):
    env, run, _ = await _blocked_run(app, db, monkeypatch, mcp_server)
    published: list[Any] = []

    async def no_publish(*args: Any) -> int:
        published.append(args)
        return 0

    monkeypatch.setattr(get_redis(), "publish", no_publish)
    await queue.request_cancel(db, env.scope, run.thread_id, run.id)
    assert published  # the notice was dropped
    # Heartbeat every 0.2 s: noticed well within a second.
    await wait_for_status(db, run.id, "cancelled", timeout=1)


async def test_cancelled_thread_accepts_next_run(app, db, monkeypatch, mcp_server, worker):
    def fn(messages: list[BaseMessage]) -> AIMessage:
        if any(isinstance(m, HumanMessage) and m.content == "second" for m in messages):
            return _reply("ok")
        return _reply(calls=[_call("mcp__srv__echo", {"text": SLOW}, messages)])

    env, run, _ = await _blocked_run(app, db, monkeypatch, mcp_server, fn)

    async def ai_saved() -> bool:
        return len(await _checkpoint_messages(run.thread_id)) >= 2

    await _until(ai_saved)
    await queue.request_cancel(db, env.scope, run.thread_id, run.id)
    await wait_for_status(db, run.id, "cancelled")
    nxt = await _new_run(
        db,
        env,
        str(run.agent_id),
        run.thread_id,
        input={"messages": [{"role": "user", "content": "second"}]},
    )
    await wait_for_status(db, nxt.id, "success")
    history = env.calls[-1]
    patched = [m for m in history if isinstance(m, ToolMessage)]
    assert len(patched) == 1 and patched[0].status == "error"
    assert patched[0].content == "Tool call was not completed."


# --- failures ---


async def test_run_timeout(app, db, monkeypatch, mcp_server, worker):
    monkeypatch.setenv("BE_RUN_TIMEOUT_SECONDS", "0.5")
    get_settings.cache_clear()
    _, run, _ = await _blocked_run(app, db, monkeypatch, mcp_server)
    row = await wait_for_status(db, run.id, "timeout")
    assert row.error is None
    assert (await _thread(db, run.thread_id)).status == "error"
    assert (await _events(run.id))[-1][1]["status"] == "timeout"


async def test_build_error_fails_run_with_clear_message(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    set_archived = "UPDATE models SET archived_at = {} WHERE id = :id"
    async with get_engine().begin() as conn:
        await conn.execute(text(set_archived.format("now()")), {"id": uuid.UUID(env.model_id)})
    run = await _new_run(db, env, agent_id)
    row = await wait_for_status(db, run.id, "error")
    message = f"model is archived or missing: {env.model_id}"
    assert row.error == message
    evs = await _events(run.id)
    assert evs[-2] == ("error", {"error": "BuildError", "message": message})
    assert evs[-1][0] == "end"

    async with get_engine().begin() as conn:
        await conn.execute(text(set_archived.format("NULL")), {"id": uuid.UUID(env.model_id)})
    nxt = await _new_run(db, env, agent_id, run.thread_id)
    await wait_for_status(db, nxt.id, "success")


async def test_build_failure_is_logged(app, db, monkeypatch, worker, caplog):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    async with get_engine().begin() as conn:
        await conn.execute(
            text("UPDATE models SET archived_at = now() WHERE id = :id"),
            {"id": uuid.UUID(env.model_id)},
        )
    with caplog.at_level("WARNING", logger="box_elephant.runtime.worker"):
        run = await _new_run(db, env, agent_id)
        await wait_for_status(db, run.id, "error")
    (record,) = [r for r in caplog.records if str(run.id) in r.getMessage()]
    assert record.levelname == "WARNING"
    assert f"model is archived or missing: {env.model_id}" in record.getMessage()
    assert SECRET not in caplog.text


async def test_model_error_is_redacted(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch)
    env.models["main"] = RaisingChatModel(RuntimeError(f"bad key {SECRET}"))
    run = await _new_run(db, env, await _agent(env))
    row = await wait_for_status(db, run.id, "error")
    assert row.error == "RuntimeError: bad key ***"
    evs = await _events(run.id)
    assert evs[-2] == ("error", {"error": "RuntimeError", "message": "RuntimeError: bad key ***"})
    assert SECRET not in json.dumps(evs)


async def test_error_message_never_contains_forward_values(
    app, db, monkeypatch, mcp_server, worker
):
    env = await _env(app, db, monkeypatch, echo_calls("x"))
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])

    def boom(**kwargs: Any) -> httpx.AsyncClient:
        raise RuntimeError("server said: Bearer fwd-leak-9")

    monkeypatch.setattr(runtime_tools, "guarded_client", boom)
    # Let the tool error escape the graph instead of becoming a ToolMessage.
    monkeypatch.setattr(harness, "_on_tool_error", lambda exc, request: None)
    run = await _new_run(db, env, agent_id, context={"k": "Bearer fwd-leak-9"})
    row = await wait_for_status(db, run.id, "error")
    assert row.error is not None and row.error.startswith("RuntimeError: ")
    assert "fwd-leak-9" not in row.error
    assert "fwd-leak-9" not in json.dumps(await _events(run.id))


# --- crash recovery ---


async def test_lost_run_is_resumed_from_checkpoint(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, echo_calls("quick", SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)

    first = await queue.claim("w1")
    assert first is not None
    task = asyncio.create_task(execute(first, lambda: "lost"))
    await asyncio.wait_for(gate.entered.wait(), 10)

    async def slow_call_saved() -> bool:
        return len(await _checkpoint_messages(run.thread_id)) >= 4

    await _until(slow_call_saved)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    saved = len(await _checkpoint_messages(run.thread_id))

    await _make_stale(run.id)
    assert await queue.sweep() == [(run.id, "pending")]
    second = await queue.claim("w2")
    assert second is not None and second.attempts == 2
    gate.release.set()
    await execute(second, lambda: None)

    row = await wait_for_status(db, run.id, "success")
    assert row.attempts == 2
    assert gate.calls["quick"] == 1 and gate.calls[SLOW] == 2
    evs = await _events(run.id)
    metas = [i for i, (name, _) in enumerate(evs) if name == "metadata"]
    assert [evs[i][1]["attempt"] for i in metas] == [1, 2]
    name, data = evs[metas[1] + 1]
    assert name == "values" and len(data["messages"]) == saved


def _blocking_finish(monkeypatch) -> asyncio.Event:
    """The first `queue.finish` waits for the returned event."""
    gate, real, calls = asyncio.Event(), queue.finish, []

    async def finish(*args: Any, **kwargs: Any) -> bool:
        calls.append(1)
        if len(calls) == 1:
            await gate.wait()
        return await real(*args, **kwargs)

    monkeypatch.setattr(queue, "finish", finish)
    return gate


async def test_finished_but_unrecorded_run_is_not_rerun(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    run = await _new_run(db, env, await _agent(env))
    gate = _blocking_finish(monkeypatch)
    first = await queue.claim("w1")
    assert first is not None
    task = asyncio.create_task(execute(first, lambda: "lost"))

    async def graph_done() -> bool:
        return len(await _checkpoint_messages(run.thread_id)) == 2

    await _until(graph_done)
    await asyncio.sleep(0.1)  # let execute reach the blocked finish
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert len(env.calls) == 1

    await _make_stale(run.id)
    await queue.sweep()
    second = await queue.claim("w2")
    assert second is not None
    await execute(second, lambda: None)
    row = await wait_for_status(db, run.id, "success")
    assert row.attempts == 2 and len(env.calls) == 1
    evs = await _events(run.id)
    second_attempt = evs[[name for name, _ in evs].index("metadata", 1) :]
    assert [name for name, _ in second_attempt] == ["metadata", "end"]  # nothing replayed
    gate.set()  # let the stale finish through: it no longer owns the run


async def test_zombie_worker_cannot_overwrite(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)
    first = await queue.claim("w1")
    assert first is not None
    zombie = asyncio.create_task(execute(first, lambda: None))
    await asyncio.wait_for(gate.entered.wait(), 10)

    await _make_stale(run.id)
    await queue.sweep()
    second = await queue.claim("w2")
    assert second is not None
    await execute(second, lambda: None)
    before = await wait_for_status(db, run.id, "success")
    snapshot = {c.key: getattr(before, c.key) for c in Run.__table__.columns}

    gate.release.set()
    await asyncio.wait_for(zombie, 10)
    after = await wait_for_status(db, run.id, "success")
    assert {c.key: getattr(after, c.key) for c in Run.__table__.columns} == snapshot
    assert [name for name, _ in await _all_events(run.id)].count("end") == 1


def _spy_execute(monkeypatch) -> list[tuple[int, str | None]]:
    """Records (attempt, cancel reason) for each execution the worker finishes."""
    ended: list[tuple[int, str | None]] = []
    real = worker_mod.execute

    async def spy(run: Any, reason: Any) -> None:
        try:
            await real(run, reason)
        finally:
            ended.append((run.attempts, reason()))

    monkeypatch.setattr(worker_mod, "execute", spy)
    return ended


async def test_same_worker_reclaiming_its_stale_run_fences_the_old_attempt(
    app, db, monkeypatch, mcp_server
):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    ended = _spy_execute(monkeypatch)
    real = queue.heartbeat

    async def heartbeat(worker_id: str, runs: list[tuple[uuid.UUID, int]]) -> dict:
        # The first attempt's heartbeats "succeed" without reaching the DB, so it goes stale
        # while its task lives on.
        owned = await real(worker_id, [(r, a) for r, a in runs if a != 1])
        return {**{r: False for r, a in runs if a == 1}, **owned}

    monkeypatch.setattr(queue, "heartbeat", heartbeat)
    run = await _new_run(db, env, agent_id)
    async with Running():
        row = await wait_for_status(db, run.id, "success")

        async def both_ended() -> bool:
            return len(ended) == 2

        await _until(both_ended, 5)
    assert row.attempts == 2
    assert sorted(ended, key=lambda e: e[0]) == [(1, "lost"), (2, None)]
    assert gate.calls[SLOW] == 2
    assert [name for name, _ in await _all_events(run.id)].count("end") == 1


async def test_failing_heartbeats_cancel_local_runs_as_lost(app, db, monkeypatch, mcp_server):
    monkeypatch.setenv("BE_SWEEP_INTERVAL_SECONDS", "60")  # nothing re-claims the run
    get_settings.cache_clear()
    ended = _spy_execute(monkeypatch)
    async with Running():
        _, run, _ = await _blocked_run(app, db, monkeypatch, mcp_server)

        async def down(*args: Any) -> dict:
            raise OSError("database unreachable")

        monkeypatch.setattr(queue, "heartbeat", down)

        async def cancelled() -> bool:
            return bool(ended)

        await _until(cancelled, 1.5)  # heartbeat timeout is 1 s
    assert ended == [(1, "lost")]
    assert (await wait_for_status(db, run.id, "running")).worker_id is not None  # untouched


async def test_failed_run_is_logged_redacted(app, db, monkeypatch, worker, caplog):
    env = await _env(app, db, monkeypatch)
    env.models["main"] = RaisingChatModel(RuntimeError(f"bad key {SECRET}"))
    with caplog.at_level("WARNING", logger="box_elephant.runtime.worker"):
        run = await _new_run(db, env, await _agent(env))
        await wait_for_status(db, run.id, "error")
    failed = [r for r in caplog.records if str(run.id) in r.getMessage()]
    assert len(failed) == 1 and failed[0].levelname == "WARNING"
    text_ = failed[0].getMessage()
    assert "RuntimeError" in text_ and "Traceback" in text_
    assert SECRET not in caplog.text and failed[0].exc_info is None


async def test_swept_cancel_requested_run_ends_cancelled(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)
    first = await queue.claim("dead-worker")
    assert first is not None
    zombie = asyncio.create_task(execute(first, lambda: None))
    await asyncio.wait_for(gate.entered.wait(), 10)
    monkeypatch.setattr(get_redis(), "publish", lambda *a: asyncio.sleep(0, 0))
    await queue.request_cancel(db, env.scope, run.thread_id, run.id)
    await _make_stale(run.id)
    async with Running():
        row = await wait_for_status(db, run.id, "cancelled")
        assert (await _events(run.id))[-1][1]["status"] == "cancelled"
    assert row.attempts == 1 and gate.calls[SLOW] == 1
    gate.release.set()
    await asyncio.wait_for(zombie, 10)


async def test_graceful_stop_releases_runs(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)
    async with Running():
        await asyncio.wait_for(gate.entered.wait(), 10)
    row = await wait_for_status(db, run.id, "pending")
    assert row.attempts == 0 and row.worker_id is None
    async with Running():
        await wait_for_status(db, run.id, "success")


async def test_usage_accumulates_across_attempts(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, echo_calls(SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    agent_id = await _agent(env, mcp_servers=[{"server": await _mcp(env, mcp_server)}])
    run = await _new_run(db, env, agent_id)
    async with Running():  # first attempt: one model call, then stopped mid-tool
        await asyncio.wait_for(gate.entered.wait(), 10)
    row = await wait_for_status(db, run.id, "pending")
    first = {"input_tokens": 3, "output_tokens": 2, "cache_read_tokens": 0, "cache_write_tokens": 0}
    assert row.usage == first
    async with Running():  # second attempt: the tool result, then the final answer
        row = await wait_for_status(db, run.id, "success")
    assert len(env.calls) == 2
    assert row.usage == {**first, "input_tokens": 6, "output_tokens": 4}


# --- Redis degradation and wake-up ---


async def test_run_executes_when_redis_is_down(app, db, monkeypatch, worker):
    from redis.asyncio import Redis

    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    for mod, names in [
        (queue, ["get_redis"]),
        (events, ["get_redis", "get_blocking_redis"]),
        (worker_mod, ["get_blocking_redis"]),
    ]:
        for name in names:
            monkeypatch.setattr(mod, name, lambda: dead)
    env = await _env(app, db, monkeypatch)
    run = await _new_run(db, env, await _agent(env))
    await wait_for_status(db, run.id, "success")
    await dead.aclose()


async def test_wake_makes_claim_immediate(app, db, monkeypatch):
    monkeypatch.setenv("BE_POLL_INTERVAL_SECONDS", "30")
    get_settings.cache_clear()
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    async with Running():
        await asyncio.sleep(0.3)  # the worker is now waiting on BLPOP for up to 30 s
        run = await _new_run(db, env, agent_id)
        await wait_for_status(db, run.id, "running", "success", timeout=1)


@pytest.mark.parametrize("role", ["all", "api"])
async def test_role_all_starts_worker_in_lifespan(app, db, monkeypatch, role):
    monkeypatch.setenv("BE_ROLE", role)
    get_settings.cache_clear()
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    served = create_app()
    async with served.router.lifespan_context(served):
        run = await _new_run(db, env, agent_id)
        if role == "all":
            await wait_for_status(db, run.id, "success")
        else:
            await asyncio.sleep(1)  # five poll intervals
            assert (await wait_for_status(db, run.id, "pending")).attempts == 0
