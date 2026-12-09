import asyncio
import dataclasses
import uuid
from typing import TypedDict

import pytest
from langgraph.graph import END, START, StateGraph
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from box_elephant.db import get_engine
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.redis import get_blocking_redis, get_redis
from box_elephant.runtime import queue
from box_elephant.runtime.checkpoint import checkpoint_dsn, get_checkpointer
from box_elephant.runtime.models import Run, Thread
from box_elephant.runtime.queue import RunSpec
from box_elephant.tenancy.scope import Principal, Scope
from tests.agents.helpers import make_agent, make_model
from tests.factories import project_client


async def _setup(app, db):
    c, project = await project_client(app, db)
    model = await make_model(c)
    agent = await make_agent(c, "bot", {"model": model})
    scope = Scope(project.id, project.org_id, "owner", Principal(None, None))
    return c, scope, uuid.UUID(agent["id"])


def _spec(agent_id: uuid.UUID, **overrides) -> RunSpec:
    values = {
        "agent_id": agent_id,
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


async def _run(db, run_id: uuid.UUID) -> Run:
    stmt = select(Run).where(Run.id == run_id).execution_options(populate_existing=True)
    return (await db.execute(stmt)).scalar_one()


async def _thread(db, thread_id: uuid.UUID) -> Thread:
    stmt = select(Thread).where(Thread.id == thread_id).execution_options(populate_existing=True)
    return (await db.execute(stmt)).scalar_one()


async def _new_run(db, scope, agent_id, **overrides) -> tuple[Thread, Run]:
    thread = await queue.create_thread(db, scope, {})
    run = await queue.create_run(db, scope, thread.id, _spec(agent_id, **overrides))
    return thread, run


async def test_create_run_binds_thread_and_marks_busy(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    assert (await _run(db, run.id)).status == "pending"
    row = await _thread(db, thread.id)
    assert row.agent_id == agent_id and row.status == "busy"
    assert await get_redis().llen(queue.WAKE_KEY) == 1


async def test_context_is_encrypted_at_rest(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id, context={"user_token": "Bearer abc"})
    assert (await _run(db, run.id)).context_enc.startswith("v1:")
    raw = await db.execute(text("SELECT r::text FROM runs r WHERE id = :id"), {"id": run.id})
    assert "Bearer abc" not in raw.scalar_one()


async def test_thread_cannot_switch_agent(app, db):
    c, scope, agent_id = await _setup(app, db)
    other = uuid.UUID((await make_agent(c, "other", {"model": await make_model(c, "m2")}))["id"])
    thread, _ = await _new_run(db, scope, agent_id)
    with pytest.raises(Conflict, match="thread is bound to another agent"):
        await queue.create_run(db, scope, thread.id, _spec(other))


async def test_reject_strategy_when_busy(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, _ = await _new_run(db, scope, agent_id)
    with pytest.raises(Conflict, match="thread is busy"):
        await queue.create_run(db, scope, thread.id, _spec(agent_id, multitask_strategy="reject"))


async def test_enqueue_strategy_when_busy(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, _ = await _new_run(db, scope, agent_id)
    second = await queue.create_run(db, scope, thread.id, _spec(agent_id))
    assert (await _run(db, second.id)).status == "pending"


async def test_queue_cap(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread = await queue.create_thread(db, scope, {})
    for _ in range(queue.MAX_QUEUED_PER_THREAD):
        await queue.create_run(db, scope, thread.id, _spec(agent_id))
    with pytest.raises(Conflict, match="too many queued runs"):
        await queue.create_run(db, scope, thread.id, _spec(agent_id))


async def test_claim_sets_ownership(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id)
    claimed = await queue.claim("w1")
    assert claimed is not None and claimed.id == run.id
    assert claimed.project_id == scope.project_id and claimed.org_id == scope.org_id
    row = await _run(db, run.id)
    assert row.status == "running" and row.worker_id == "w1"
    assert row.attempts == 1 and row.started_at is not None


async def test_claim_is_fifo_per_thread_and_skips_busy_threads(app, db):
    _, scope, agent_id = await _setup(app, db)
    a, a1 = await _new_run(db, scope, agent_id)
    a2 = await queue.create_run(db, scope, a.id, _spec(agent_id))
    _, b1 = await _new_run(db, scope, agent_id)
    first, second = await queue.claim("w"), await queue.claim("w")
    assert first is not None and second is not None
    assert (first.id, second.id) == (a1.id, b1.id)
    assert await queue.claim("w") is None
    assert await queue.finish(first, "success", error=None, usage={}, catalog_hashes={})
    third = await queue.claim("w")
    assert third is not None and third.id == a2.id


async def test_concurrent_claims_never_run_two_on_one_thread(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread = await queue.create_thread(db, scope, {})
    for _ in range(5):
        await queue.create_run(db, scope, thread.id, _spec(agent_id))
    results = await asyncio.gather(*(queue.claim(f"w{i}") for i in range(20)))
    assert len([r for r in results if r is not None]) == 1


async def test_unique_index_blocks_second_running_row(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, _ = await _new_run(db, scope, agent_id)
    second = await queue.create_run(db, scope, thread.id, _spec(agent_id))
    assert await queue.claim("w") is not None
    with pytest.raises(IntegrityError):
        async with get_engine().begin() as conn:
            await conn.execute(
                text("UPDATE runs SET status = 'running' WHERE id = :id"), {"id": second.id}
            )


async def test_heartbeat_reports_cancel_flag_and_only_own_runs(app, db):
    _, scope, agent_id = await _setup(app, db)
    a, _ = await _new_run(db, scope, agent_id)
    await _new_run(db, scope, agent_id)
    mine, theirs = await queue.claim("w1"), await queue.claim("w2")
    assert mine is not None and theirs is not None
    await queue.request_cancel(db, scope, mine.thread_id, mine.id)
    both = [(mine.id, 1), (theirs.id, 1)]
    assert await queue.heartbeat("w1", both) == {mine.id: True}
    assert await queue.heartbeat("w2", both) == {theirs.id: False}
    assert await queue.heartbeat("nobody", both) == {}
    assert await queue.heartbeat("w1", []) == {}


async def test_heartbeat_skips_owned_runs_not_listed(app, db):
    _, scope, agent_id = await _setup(app, db)
    await _new_run(db, scope, agent_id)
    run = await queue.claim("w1")
    assert run is not None
    await _make_stale(run.id)
    before = (await _run(db, run.id)).heartbeat_at
    assert await queue.heartbeat("w1", [(uuid.uuid4(), 1)]) == {}
    assert (await _run(db, run.id)).heartbeat_at == before
    assert await queue.sweep() == [(run.id, "pending")]


async def test_finish_requires_ownership(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id)
    claimed = await queue.claim("w1")
    assert claimed is not None
    impostor = dataclasses.replace(claimed, worker_id="w2")
    ok = await queue.finish(impostor, "success", error=None, usage={"x": 1}, catalog_hashes={})
    assert ok is False
    row = await _run(db, run.id)
    assert row.status == "running" and row.worker_id == "w1" and row.usage == {}


@pytest.mark.parametrize(
    ("status", "thread_status"),
    [
        ("success", "idle"),
        ("cancelled", "idle"),
        ("error", "error"),
        ("timeout", "error"),
        ("interrupted", "interrupted"),
    ],
)
async def test_finish_clears_context_and_updates_thread(app, db, status, thread_status):
    _, scope, agent_id = await _setup(app, db)
    ctx = {"context": {"k": "v"}}
    thread, first = await _new_run(db, scope, agent_id, **ctx)
    second = await queue.create_run(db, scope, thread.id, _spec(agent_id, **ctx))
    # With a run still queued the thread stays busy; after the last one it settles.
    for run_id, expected in ((first.id, "busy"), (second.id, thread_status)):
        claimed = await queue.claim("w")
        assert claimed is not None and claimed.id == run_id
        assert await queue.finish(
            claimed, status, error=None, usage={"input_tokens": 3}, catalog_hashes={"a": "h"}
        )
        row = await _run(db, claimed.id)
        assert row.status == status and row.context_enc is None and row.worker_id is None
        assert row.finished_at is not None
        assert row.usage == {"input_tokens": 3} and row.catalog_hashes == {"a": "h"}
        assert (await _thread(db, thread.id)).status == expected


async def test_release_returns_run_to_queue(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id, context={"k": "v"})
    claimed = await queue.claim("w")
    assert claimed is not None
    assert await queue.release(claimed, usage={"input_tokens": 3})
    row = await _run(db, run.id)
    assert row.status == "pending" and row.attempts == 0 and row.worker_id is None
    assert row.context_enc is not None and row.usage == {"input_tokens": 3}
    assert await queue.release(claimed, usage={}) is False


async def _make_stale(run_id: uuid.UUID, attempts: int | None = None) -> None:
    async with get_engine().begin() as conn:
        await conn.execute(
            text(
                "UPDATE runs SET heartbeat_at = now() - interval '2 minutes',"
                " attempts = coalesce(:a, attempts) WHERE id = :id"
            ),
            {"id": run_id, "a": attempts},
        )


async def test_sweep_requeues_stale_run(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id)
    assert await queue.claim("w") is not None
    assert await queue.sweep() == []
    await _make_stale(run.id)
    assert await queue.sweep() == [(run.id, "pending")]
    row = await _run(db, run.id)
    assert row.status == "pending" and row.worker_id is None
    again = await queue.claim("w2")
    assert again is not None and again.attempts == 2


async def test_sweep_fails_run_after_max_attempts(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id, context={"k": "v"})
    assert await queue.claim("w") is not None
    await _make_stale(run.id, attempts=3)
    assert await queue.sweep() == [(run.id, "error")]
    row = await _run(db, run.id)
    assert row.status == "error" and row.error == "worker lost; max attempts exceeded"
    assert row.context_enc is None and row.worker_id is None
    assert (await _thread(db, thread.id)).status == "error"


async def test_reclaimed_run_fences_the_earlier_attempt(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, run = await _new_run(db, scope, agent_id)
    first = await queue.claim("w")
    assert first is not None
    await _make_stale(run.id)
    assert await queue.sweep() == [(run.id, "pending")]
    second = await queue.claim("w")  # the same worker takes its own stale run again
    assert second is not None and second.attempts == 2
    assert await queue.heartbeat("w", [(run.id, first.attempts)]) == {}
    done = {"error": None, "usage": {}, "catalog_hashes": {}}
    assert await queue.finish(first, "error", **done) is False
    assert await queue.release(first, usage={}) is False
    assert await queue.finish(second, "success", **done) is True
    row = await _run(db, run.id)
    assert row.status == "success" and row.attempts == 2


async def test_sweep_cancels_stale_run_with_cancel_requested(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id, context={"k": "v"})
    assert await queue.claim("w") is not None
    await queue.request_cancel(db, scope, thread.id, run.id)
    await _make_stale(run.id)
    assert await queue.sweep() == [(run.id, "cancelled")]
    row = await _run(db, run.id)
    assert row.status == "cancelled" and row.finished_at is not None
    assert row.context_enc is None and row.worker_id is None
    assert (await _thread(db, thread.id)).status == "idle"
    assert await queue.claim("w2") is None


async def test_cancel_pending_run(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id, context={"k": "v"})
    out = await queue.request_cancel(db, scope, thread.id, run.id)
    assert out.status == "cancelled"
    row = await _run(db, run.id)
    assert row.status == "cancelled" and row.context_enc is None
    assert (await _thread(db, thread.id)).status == "idle"


async def test_cancel_running_run_sets_flag_and_publishes(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    assert await queue.claim("w") is not None
    pubsub = get_blocking_redis().pubsub()
    await pubsub.subscribe(queue.CANCEL_CHANNEL)
    try:
        await queue.request_cancel(db, scope, thread.id, run.id)
        row = await _run(db, run.id)
        assert row.status == "running" and row.cancel_requested
        # The first reads may only consume the subscribe confirmation.
        async with asyncio.timeout(5):
            while (message := await pubsub.get_message(True, timeout=1)) is None:
                pass
        assert message["data"] == str(run.id).encode()
    finally:
        await pubsub.aclose()


async def test_cancel_finished_run_is_conflict(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    await queue.request_cancel(db, scope, thread.id, run.id)
    with pytest.raises(Conflict, match="run is not active"):
        await queue.request_cancel(db, scope, thread.id, run.id)


async def test_wake_and_cancel_survive_redis_outage(app, db, monkeypatch):
    _, scope, agent_id = await _setup(app, db)
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    monkeypatch.setattr(queue, "get_redis", lambda: dead)
    try:
        thread, run = await _new_run(db, scope, agent_id)
        assert await queue.claim("w") is not None
        out = await queue.request_cancel(db, scope, thread.id, run.id)
        assert out.cancel_requested
    finally:
        await dead.aclose()


async def test_get_run_from_other_project_is_not_found(app, db):
    _, scope, agent_id = await _setup(app, db)
    _, other_scope, _ = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    with pytest.raises(NotFound, match="thread not found"):
        await queue.get_run(db, other_scope, thread.id, run.id)
    with pytest.raises(NotFound, match="run not found"):
        await queue.get_run(db, scope, thread.id, uuid.uuid4())
    assert (await queue.get_run(db, scope, thread.id, run.id)).id == run.id


def test_checkpoint_dsn():
    assert checkpoint_dsn("postgresql+asyncpg://u:p@h:5432/d") == "postgresql://u:p@h:5432/d"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("ssl=require", "sslmode=require"),
        ("ssl=true", "sslmode=require"),
        ("ssl=false", "sslmode=disable"),
        ("ssl=verify-full&sslrootcert=/ca.pem", "sslmode=verify-full&sslrootcert=%2Fca.pem"),
        ("prepared_statement_cache_size=0&application_name=be", "application_name=be"),
        ("command_timeout=5", ""),
    ],
)
def test_checkpoint_dsn_maps_asyncpg_query_params(query, expected):
    dsn = checkpoint_dsn(f"postgresql+asyncpg://u:p@h/d?{query}")
    assert dsn == "postgresql://u:p@h/d" + (f"?{expected}" if expected else "")


class _State(TypedDict):
    n: int


async def test_checkpointer_roundtrip(app):
    saver = await get_checkpointer()
    assert await get_checkpointer() is saver
    builder = StateGraph(_State)
    builder.add_node("a", lambda s: {"n": s["n"] + 1})
    builder.add_node("b", lambda s: {"n": s["n"] * 10})
    builder.add_edge(START, "a")
    builder.add_edge("a", "b")
    builder.add_edge("b", END)
    config = {"configurable": {"thread_id": str(uuid.uuid4())}}
    assert await builder.compile(checkpointer=saver).ainvoke({"n": 1}, config) == {"n": 20}
    saved = await saver.aget_tuple(config)
    assert saved is not None and saved.checkpoint["channel_values"]["n"] == 20


async def test_thread_routes(app, db):
    c, _, _ = await _setup(app, db)
    for field in ("thread_id", "if_exists", "supersteps", "ttl", "graph_id"):
        resp = await c.post("/api/lg/threads", json={field: "x"})
        assert resp.status_code == 422
        assert resp.json() == {"detail": f"unsupported field: {field}"}
    resp = await c.post("/api/lg/threads", json={"metadata": {"k": "x" * 16 * 1024}})
    assert resp.status_code == 422
    first = (await c.post("/api/lg/threads", json={"metadata": {"k": "v"}})).json()
    assert set(first) == {
        "thread_id",
        "created_at",
        "updated_at",
        "metadata",
        "status",
        "values",
        "interrupts",
    }
    assert first["metadata"] == {"k": "v"} and first["status"] == "idle"
    assert first["values"] is None and first["interrupts"] == {}
    assert (await c.get(f"/api/lg/threads/{first['thread_id']}")).json() == first
    assert (await c.get(f"/api/lg/threads/{uuid.uuid4()}")).status_code == 404
    second = (await c.post("/api/lg/threads", json={})).json()
    listed = (await c.get("/api/v1/threads")).json()
    assert [t["id"] for t in listed] == [second["thread_id"], first["thread_id"]]
    assert set(listed[0]) == {"id", "agent_id", "status", "created_at", "updated_at"}
    assert len((await c.get("/api/v1/threads?limit=1&offset=1")).json()) == 1
    assert (await c.get("/api/v1/threads?limit=201")).status_code == 422


async def test_cancel_racing_a_claim_does_not_overwrite_running_run(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    async with get_engine().connect() as conn:
        # A worker's claim holds the run row lock, not yet committed.
        trans = await conn.begin()
        await conn.execute(queue._CLAIM, {"worker_id": "w"})
        cancel = asyncio.create_task(queue.request_cancel(db, scope, thread.id, run.id))
        await asyncio.sleep(0.5)  # let request_cancel block behind the claim
        await trans.commit()
        await cancel
    row = await _run(db, run.id)
    assert row.status == "running" and row.worker_id == "w" and row.cancel_requested
    assert (await _thread(db, thread.id)).status == "busy"


# --- interrupts ---

APPROVE = {
    "type": "object",
    "properties": {"type": {"const": "approve"}},
    "required": ["type"],
    "additionalProperties": False,
}


def _intr(id_: str, agent_path: list[str] | None = None, agent_version: int = 1) -> dict:
    return {
        "id": id_,
        "value": {"type": "tool_approval"},
        "response_schema": APPROVE,
        "task_id": "t1",
        "agent_path": agent_path or ["bot"],
        "agent_version": agent_version,
    }


DONE = {"error": None, "usage": {}, "catalog_hashes": {}}


async def _claimed_on(db, scope, agent_id, thread_id) -> queue.ClaimedRun:
    await queue.create_run(db, scope, thread_id, _spec(agent_id))
    claimed = await queue.claim("w")
    assert claimed is not None
    return claimed


async def _interrupted_thread(db, scope, agent_id, *intrs: dict) -> Thread:
    thread, _ = await _new_run(db, scope, agent_id)
    claimed = await queue.claim("w")
    assert claimed is not None
    assert await queue.finish(claimed, "interrupted", **DONE, interrupts=list(intrs))
    return thread


async def test_finish_writes_interrupts_and_keeps_thread_interrupted(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread = await _interrupted_thread(db, scope, agent_id, _intr("x"))
    row = await _thread(db, thread.id)
    assert row.interrupts == [_intr("x")] and row.status == "interrupted"

    claimed = await _claimed_on(db, scope, agent_id, thread.id)
    assert await queue.finish(claimed, "error", **DONE, interrupts=None)
    row = await _thread(db, thread.id)
    assert row.interrupts == [_intr("x")] and row.status == "interrupted"

    claimed = await _claimed_on(db, scope, agent_id, thread.id)
    assert await queue.finish(claimed, "success", **DONE, interrupts=[])
    row = await _thread(db, thread.id)
    assert row.interrupts == [] and row.status == "idle"


async def test_fenced_attempt_cannot_write_interrupts(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread, run = await _new_run(db, scope, agent_id)
    first = await queue.claim("w")
    assert first is not None
    impostor = dataclasses.replace(first, worker_id="w2")
    assert await queue.finish(impostor, "interrupted", **DONE, interrupts=[_intr("x")]) is False
    await _make_stale(run.id)
    assert await queue.sweep() == [(run.id, "pending")]
    assert await queue.claim("w") is not None
    assert await queue.finish(first, "interrupted", **DONE, interrupts=[_intr("x")]) is False
    row = await _thread(db, thread.id)
    assert row.interrupts == [] and row.status == "busy"


async def test_cancelled_or_swept_run_leaves_thread_interrupted(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread = await _interrupted_thread(db, scope, agent_id, _intr("x"))
    queued = await queue.create_run(db, scope, thread.id, _spec(agent_id))
    await queue.request_cancel(db, scope, thread.id, queued.id)
    row = await _thread(db, thread.id)
    assert row.status == "interrupted" and row.interrupts == [_intr("x")]

    claimed = await _claimed_on(db, scope, agent_id, thread.id)
    await _make_stale(claimed.id, attempts=3)
    assert await queue.sweep() == [(claimed.id, "error")]
    row = await _thread(db, thread.id)
    assert row.status == "interrupted" and row.interrupts == [_intr("x")]


async def test_finish_keeps_known_agent_path_and_version(app, db):
    _, scope, agent_id = await _setup(app, db)
    thread = await _interrupted_thread(db, scope, agent_id, _intr("x", ["a", "b"]))
    claimed = dataclasses.replace(
        await _claimed_on(db, scope, agent_id, thread.id), agent_version=2
    )
    assert await queue.finish(
        claimed, "interrupted", **DONE, interrupts=[_intr("x", ["a"]), _intr("y", ["a", "c"])]
    )
    row = await _thread(db, thread.id)
    assert row.interrupts == [_intr("x", ["a", "b"]), _intr("y", ["a", "c"], agent_version=2)]


@pytest.mark.parametrize(
    ("resume", "detail"),
    [
        ("yes", "resume must be an object keyed by interrupt id"),
        ([], "resume must be an object keyed by interrupt id"),
        ({}, "resume must be an object keyed by interrupt id"),
        ({"z": {"type": "approve"}}, "unknown interrupt id: z"),
        ({"x": {"type": "approve"}, "z": {"type": "approve"}}, "unknown interrupt id: z"),
        ({"x": {"type": "reject"}}, "invalid decision for interrupt x: 'approve' was expected"),
        ({"x": {}}, "invalid decision for interrupt x: 'type' is a required property"),
    ],
)
def test_validate_resume_rejects(resume, detail):
    with pytest.raises(Invalid) as exc_info:
        queue.validate_resume([_intr("x"), _intr("y")], resume)
    assert exc_info.value.detail == detail


@pytest.mark.parametrize(
    "schema", [{"$ref": "http://example.invalid/x.json"}, {"type": "nope"}, None]
)
def test_validate_resume_unusable_schema_is_invalid(schema):
    intr = {**_intr("x"), "response_schema": schema}
    with pytest.raises(Invalid) as exc_info:
        queue.validate_resume([intr], {"x": {"type": "approve"}})
    assert exc_info.value.detail.startswith("invalid decision for interrupt x: ")


def test_validate_resume_accepts_partial_answers():
    resume = {"y": {"type": "approve"}}
    assert queue.validate_resume([_intr("x"), _intr("y")], resume) == resume


def test_validate_resume_truncates_long_messages():
    schema = {"type": "object", "properties": {"m": {"const": "x" * 500}}}
    intr = {**_intr("x"), "response_schema": schema}
    with pytest.raises(Invalid) as exc_info:
        queue.validate_resume([intr], {"x": {"m": "y"}})
    prefix = "invalid decision for interrupt x: "
    assert exc_info.value.detail.startswith(prefix)
    assert len(exc_info.value.detail) == len(prefix) + 200
