"""Interrupted runs and resume by interrupt id, end to end through the run API and worker."""

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from sqlalchemy import func, select, text

from box_elephant.db import get_engine
from box_elephant.runtime import harness, queue
from box_elephant.runtime import tools as runtime_tools
from box_elephant.runtime import worker as worker_module
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.models import Run
from box_elephant.runtime.worker import execute
from tests.agents.helpers import make_agent, make_model, publish
from tests.conftest import fast_worker_settings, wait_for_status
from tests.factories import project_client
from tests.runtime.test_harness import Env, _agent, _call, _env, _mcp, _reply
from tests.runtime.test_worker import SLOW, Gate, Running, _events, _make_stale, _until

ECHO = "mcp__srv__echo"
ADD = "mcp__srv__add"
APPROVE = {"type": "approve"}
RULES = [{"header": "Authorization", "context_key": "user_token"}]


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    fast_worker_settings(monkeypatch)


def script(*calls: tuple[str, dict[str, Any]]):
    """All `calls` in one step, then "done"; a new message "second" is answered plainly."""

    def fn(messages: list[BaseMessage]) -> AIMessage:
        last = messages[-1]
        if isinstance(last, HumanMessage) and last.content == "second":
            return _reply("ok")
        if isinstance(last, ToolMessage):
            return _reply("done")
        return _reply(calls=[_call(n, a, messages, i) for i, (n, a) in enumerate(calls)])

    return fn


def echoes(*words: str):
    return script(*((ECHO, {"text": w}) for w in words))


async def _setup(
    app, db, monkeypatch, mcp_server, fn, patterns=("echo",), **server
) -> tuple[Env, str]:
    env = await _env(app, db, monkeypatch, fn)
    sid = await _mcp(env, mcp_server, **server)
    mounts = [{"server": sid, "require_approval": list(patterns)}]
    return env, await _agent(env, mcp_servers=mounts)


def _input(agent_id: str, content: str = "hi", **extra: Any) -> dict[str, Any]:
    return {
        "assistant_id": agent_id,
        "input": {"messages": [{"role": "user", "content": content}]},
        **extra,
    }


def _resume(agent_id: str, answers: Any, **extra: Any) -> dict[str, Any]:
    return {"assistant_id": agent_id, "command": {"resume": answers}, **extra}


async def _new_thread(env: Env) -> str:
    resp = await env.c.post("/api/lg/threads", json={})
    assert resp.status_code == 200, resp.text
    return str(resp.json()["thread_id"])


async def _post(env: Env, thread_id: str, body: dict[str, Any]) -> httpx.Response:
    return await env.c.post(f"/api/lg/threads/{thread_id}/runs", json=body)


async def _wait(env: Env, thread_id: str, run_id: str) -> dict:
    async with asyncio.timeout(10):
        while True:
            resp = await env.c.get(f"/api/lg/threads/{thread_id}/runs/{run_id}")
            if resp.json()["status"] not in queue.ACTIVE:
                return dict(resp.json())
            await asyncio.sleep(0.02)


async def run_to_end(env: Env, thread_id: str, body: dict[str, Any]) -> dict:
    resp = await _post(env, thread_id, body)
    assert resp.status_code == 200, resp.text
    return await _wait(env, thread_id, str(resp.json()["run_id"]))


async def pending(env: Env, thread_id: str) -> list[dict]:
    resp = await env.c.get(f"/api/lg/threads/{thread_id}/state")
    assert resp.status_code == 200, resp.text
    return list(resp.json()["interrupts"])


async def _thread(env: Env, thread_id: str) -> dict:
    return dict((await env.c.get(f"/api/lg/threads/{thread_id}")).json())


async def _interrupted(env: Env, agent_id: str, **extra: Any) -> tuple[str, list[dict]]:
    thread = await _new_thread(env)
    run = await run_to_end(env, thread, _input(agent_id, **extra))
    assert run["status"] == "interrupted"
    return thread, await pending(env, thread)


def _by_text(intrs: list[dict]) -> dict[str, dict]:
    return {i["value"]["args"]["text"]: i for i in intrs}


async def _run_count(db) -> int:
    return int((await db.execute(select(func.count()).select_from(Run))).scalar_one())


async def _row(db, run_id: str) -> Run:
    stmt = select(Run).where(Run.id == uuid.UUID(run_id)).execution_options(populate_existing=True)
    return (await db.execute(stmt)).scalar_one()


# --- interrupting ---


async def test_gated_tool_interrupts_run(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread = await _new_thread(env)
    run = await run_to_end(env, thread, _input(agent_id, context={"k": "v"}))
    assert run["status"] == "interrupted"
    assert mcp_server.calls == []

    out = await _thread(env, thread)
    assert out["status"] == "interrupted"
    ((task_id, group),) = out["interrupts"].items()
    (intr,) = group
    assert set(intr) == {"id", "value", "response_schema", "task_id", "agent_path", "agent_version"}
    assert intr["task_id"] == task_id and intr["agent_path"] == ["a"]
    assert intr["value"]["name"] == ECHO and intr["value"]["args"] == {"text": "x"}

    state = (await env.c.get(f"/api/lg/threads/{thread}/state")).json()
    assert state["interrupts"] == [intr] and state["next"] == ["tools"]
    assert state["tasks"] == [
        {
            "id": task_id,
            "name": "tools",
            "error": None,
            "interrupts": [intr],
            "checkpoint": None,
            "state": None,
            "result": None,
        }
    ]
    assert (await _row(db, run["run_id"])).context_enc is None

    evs = await _events(uuid.UUID(run["run_id"]))
    assert evs[-1] == ("end", {"run_id": run["run_id"], "status": "interrupted"})
    raised = [d["__interrupt__"] for n, d in evs if n == "values" and "__interrupt__" in d]
    assert raised and all(i["agent_path"] == ["a"] for group in raised for i in group)


async def test_context_is_wiped_on_interrupt(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    await _interrupted(env, agent_id, context={"k": "ctx-secret-41"})
    rows = await db.execute(text("SELECT r::text FROM runs r"))
    assert not any("ctx-secret-41" in r for (r,) in rows)


# --- resuming ---


async def test_resume_approve_completes(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, (intr,) = await _interrupted(env, agent_id)
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "x"})]
    out = await _thread(env, thread)
    assert out["status"] == "idle" and out["interrupts"] == {}


async def test_resume_reject_and_edit(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("a", "b"))
    thread, intrs = await _interrupted(env, agent_id)
    a, b = _by_text(intrs)["a"], _by_text(intrs)["b"]
    edit = {"type": "edit", "edited_action": {"name": ECHO, "args": {"text": "edited"}}}
    answers = {a["id"]: {"type": "reject", "message": "not this one"}, b["id"]: edit}
    run = await run_to_end(env, thread, _resume(agent_id, answers))
    assert run["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "edited"})]
    results = {m.tool_call_id: m for m in env.calls[-1] if isinstance(m, ToolMessage)}
    rejected = results[a["value"]["tool_call_id"]]
    assert rejected.status == "error" and "not this one" in str(rejected.content)
    assert "edited" in str(results[b["value"]["tool_call_id"]].content)


async def test_partial_resume(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("a", "b"))
    thread, intrs = await _interrupted(env, agent_id)
    a, b = _by_text(intrs)["a"], _by_text(intrs)["b"]
    run = await run_to_end(env, thread, _resume(agent_id, {a["id"]: APPROVE}))
    assert run["status"] == "interrupted"
    assert mcp_server.calls == [("echo", {"text": "a"})]
    assert [i["id"] for i in await pending(env, thread)] == [b["id"]]
    state = (await env.c.get(f"/api/lg/threads/{thread}/state")).json()
    assert state["next"] == ["tools"]
    run = await run_to_end(env, thread, _resume(agent_id, {b["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "a"}), ("echo", {"text": "b"})]
    assert (await _thread(env, thread))["status"] == "idle"


def _bad_resumes():
    edit = {"type": "edit", "edited_action": {"name": ECHO, "args": {"text": "y"}}}
    switch = {"type": "edit", "edited_action": {"name": ADD, "args": {"a": 1, "b": 2}}}
    wrong_type = {"type": "edit", "edited_action": {"name": ECHO, "args": {"text": 5}}}
    shape = "resume must be an object keyed by interrupt id"
    invalid = "invalid decision for interrupt {id}: "
    return [
        (lambda i: "yes", shape),
        (lambda i: {}, shape),
        (lambda i: {"nope": APPROVE}, "unknown interrupt id: nope"),
        (lambda i: {i: APPROVE, "nope": APPROVE}, "unknown interrupt id: nope"),
        (lambda i: {i: {"type": "respond", "message": "x"}}, invalid),
        (lambda i: {i: switch}, invalid),
        (lambda i: {i: wrong_type}, invalid),
        (lambda i: {i: {"edited_action": edit["edited_action"]}}, invalid),
    ]


@pytest.mark.parametrize(("answers", "detail"), _bad_resumes())
async def test_resume_validation(app, db, monkeypatch, mcp_server, worker, answers, detail):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, (intr,) = await _interrupted(env, agent_id)
    before = await _run_count(db)
    resp = await _post(env, thread, _resume(agent_id, answers(intr["id"])))
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"].startswith(detail.format(id=intr["id"]))
    assert await _run_count(db) == before
    assert mcp_server.calls == []
    assert (await _thread(env, thread))["status"] == "interrupted"


@pytest.mark.parametrize(
    ("body", "detail"),
    [
        ({"command": "x"}, "command must be an object"),
        ({"command": {}}, "command.resume is required"),
        ({"command": {"goto": "tools"}}, "unsupported field: command.goto"),
        (
            {"command": {"resume": {"i": APPROVE}, "update": {}}},
            "unsupported field: command.update",
        ),
        (
            {"input": {"messages": [{"role": "user", "content": "hi"}]}, "command": {"resume": {}}},
            "provide exactly one of input and command",
        ),
        ({}, "provide exactly one of input and command"),
    ],
)
async def test_command_shape(app, db, monkeypatch, body, detail):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    resp = await _post(env, await _new_thread(env), {"assistant_id": agent_id, **body})
    assert resp.status_code == 422, resp.text
    assert resp.json() == {"detail": detail}


async def test_resume_on_idle_thread_is_409(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env)
    resp = await _post(env, await _new_thread(env), _resume(agent_id, {"x": APPROVE}))
    assert resp.status_code == 409 and resp.json() == {"detail": "thread is not interrupted"}


async def test_resume_while_busy_is_409(app, db, monkeypatch, mcp_server):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    async with Running():
        thread, (intr,) = await _interrupted(env, agent_id)
    assert (await _post(env, thread, _input(agent_id, "second"))).status_code == 200
    resp = await _post(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert resp.status_code == 409 and resp.json() == {"detail": "thread is busy"}


async def test_double_submit(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, (intr,) = await _interrupted(env, agent_id)
    body = _resume(agent_id, {intr["id"]: APPROVE})
    first, second = await asyncio.gather(_post(env, thread, body), _post(env, thread, body))
    codes = sorted([first.status_code, second.status_code])
    assert codes in ([200, 409], [200, 422]), (first.text, second.text)
    accepted = first if first.status_code == 200 else second
    assert (await _wait(env, thread, accepted.json()["run_id"]))["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "x"})]


async def test_plain_input_abandons_interrupts(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, (intr,) = await _interrupted(env, agent_id)
    run = await run_to_end(env, thread, _input(agent_id, "second"))
    assert run["status"] == "success"
    out = await _thread(env, thread)
    assert out["status"] == "idle" and out["interrupts"] == {}
    (patched,) = [m for m in env.calls[-1] if isinstance(m, ToolMessage)]
    assert patched.tool_call_id == intr["value"]["tool_call_id"] and patched.status == "error"
    assert mcp_server.calls == []


async def test_resume_must_resend_context(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(
        app,
        db,
        monkeypatch,
        mcp_server,
        echoes("x"),
        auth_type="forward",
        forward_rules=RULES,
        context={"user_token": "Bearer t"},
    )
    ctx = {"user_token": "Bearer fwd-58"}
    thread, (intr,) = await _interrupted(env, agent_id, context=ctx)
    answers = {intr["id"]: APPROVE}
    run = await run_to_end(env, thread, _resume(agent_id, answers))
    assert run["status"] == "error"
    assert (await _row(db, run["run_id"])).error == "missing context key: user_token"
    assert (await _thread(env, thread))["status"] == "interrupted"
    assert [i["id"] for i in await pending(env, thread)] == [intr["id"]]

    run = await run_to_end(env, thread, _resume(agent_id, answers, context=ctx))
    assert run["status"] == "success"
    assert mcp_server.last_headers["authorization"] == "Bearer fwd-58"
    assert mcp_server.calls == [("echo", {"text": "x"})]


async def test_resume_runs_on_the_version_that_paused(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, echoes("x"))
    sid = await _mcp(env, mcp_server)
    agent_id = await _agent(env, mcp_servers=[{"server": sid, "require_approval": ["echo"]}])
    thread, (intr,) = await _interrupted(env, agent_id)
    assert intr["agent_version"] == 1
    ungated = {"model": env.model_id, "mcp_servers": [{"server": sid}]}
    await publish(env.c, agent_id, ungated, 1)
    answers = {intr["id"]: {"type": "reject", "message": "no"}}

    before = await _run_count(db)
    resp = await _post(
        env, thread, _resume(agent_id, answers, config={"configurable": {"agent_version": 2}})
    )
    assert resp.status_code == 409
    assert resp.json()["detail"] == "thread is interrupted at agent version 1"
    assert await _run_count(db) == before

    run = await run_to_end(env, thread, _resume(agent_id, answers))
    assert run["status"] == "success"
    assert (await _row(db, run["run_id"])).agent_version == 1
    assert mcp_server.calls == []


async def test_failed_build_on_newer_version_keeps_paused_version(
    app, db, monkeypatch, mcp_server, worker
):
    env = await _env(app, db, monkeypatch, echoes("x"))
    sid = await _mcp(env, mcp_server)
    agent_id = await _agent(env, mcp_servers=[{"server": sid, "require_approval": ["echo"]}])
    thread, (intr,) = await _interrupted(env, agent_id)
    await publish(env.c, agent_id, {"model": env.model_id, "mcp_servers": [{"server": sid}]}, 1)
    real_build = worker_module.build_agent

    async def build(db, scope, agent_id, version, **kw):
        if version == 2:
            raise harness.BuildError("v2 down")
        return await real_build(db, scope, agent_id, version, **kw)

    monkeypatch.setattr(worker_module, "build_agent", build)
    assert (await run_to_end(env, thread, _input(agent_id, "second")))["status"] == "error"
    assert await pending(env, thread) == [intr]

    answers = {intr["id"]: {"type": "reject", "message": "no"}}
    run = await run_to_end(env, thread, _resume(agent_id, answers))
    assert run["status"] == "success"
    assert (await _row(db, run["run_id"])).agent_version == 1
    assert mcp_server.calls == []


async def test_failed_resume_keeps_other_interrupts(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("a", "b"))
    thread, intrs = await _interrupted(env, agent_id)
    a, b = _by_text(intrs)["a"], _by_text(intrs)["b"]

    # The other call stays paused, so no model call follows; the approved tool's failure is
    # what ends this run.
    def boom(**kwargs: Any) -> httpx.AsyncClient:
        raise RuntimeError("tool transport down")

    monkeypatch.setattr(runtime_tools, "guarded_client", boom)
    monkeypatch.setattr(harness, "_on_tool_error", lambda exc, request: None)
    run = await run_to_end(env, thread, _resume(agent_id, {a["id"]: APPROVE}))
    assert run["status"] == "error"
    assert (await _thread(env, thread))["status"] == "interrupted"
    assert b["id"] in [i["id"] for i in await pending(env, thread)]


async def test_cancel_resume_run_keeps_interrupts(app, db, monkeypatch, mcp_server):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    async with Running():
        thread, intrs = await _interrupted(env, agent_id)
    resp = await _post(env, thread, _resume(agent_id, {intrs[0]["id"]: APPROVE}))
    assert resp.status_code == 200, resp.text
    run_id = resp.json()["run_id"]
    cancel = await env.c.post(f"/api/lg/threads/{thread}/runs/{run_id}/cancel")
    assert cancel.status_code == 204, cancel.text
    assert (await _row(db, run_id)).status == "cancelled"
    assert (await _thread(env, thread))["status"] == "interrupted"
    assert await pending(env, thread) == intrs


# --- retries of a resume run ---


async def _resume_run(env: Env, agent_id: str, *answer: str):
    """Runs the agent in-process up to its interrupts, then queues a resume run approving the
    calls whose text is in `answer` and claims it."""
    thread = await _new_thread(env)
    resp = await _post(env, thread, _input(agent_id))
    first = await queue.claim("w0")
    assert first is not None
    await execute(first, lambda: None)
    assert (await _wait(env, thread, resp.json()["run_id"]))["status"] == "interrupted"
    intrs = _by_text(await pending(env, thread))
    resp = await _post(env, thread, _resume(agent_id, {intrs[w]["id"]: APPROVE for w in answer}))
    assert resp.status_code == 200, resp.text
    claimed = await queue.claim("w1")
    assert claimed is not None
    return thread, intrs, claimed


async def _retry(db, claimed: queue.ClaimedRun, task: asyncio.Task[None]) -> Run:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await _make_stale(claimed.id)
    assert await queue.sweep() == [(claimed.id, "pending")]
    second = await queue.claim("w2")
    assert second is not None and second.attempts == 2
    await execute(second, lambda: None)
    return await wait_for_status(db, claimed.id, "success", "interrupted", "error")


async def _has_tool_result(thread: str) -> bool:
    saved = await (await get_checkpointer()).aget_tuple({"configurable": {"thread_id": thread}})
    assert saved is not None
    return any(
        channel == "messages" and isinstance(v, list) and isinstance(v[0], ToolMessage)
        for _, channel, v in saved.pending_writes or []
    )


async def test_lost_resume_run_does_not_replay_consumed_answers(app, db, monkeypatch, mcp_server):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("quick", SLOW))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    thread, _, claimed = await _resume_run(env, agent_id, "quick", SLOW)
    task = asyncio.create_task(execute(claimed, lambda: "lost"))
    await asyncio.wait_for(gate.entered.wait(), 10)
    await _until(lambda: _has_tool_result(thread))  # the quick call's result is saved
    row = await _retry(db, claimed, task)  # Gate(times=1): the retry's call is not held
    assert row.status == "success" and row.error is None and row.attempts == 2
    assert gate.calls["quick"] == 1 and gate.calls[SLOW] == 2
    gate.release.set()


def _held_finish(monkeypatch) -> tuple[asyncio.Event, asyncio.Event, list[asyncio.Task]]:
    """The first `queue.finish` signals `reached`, then waits for `release`. The returned list
    gets the (shielded, so detachable) settle task that call runs in."""
    reached, release, real, settles = asyncio.Event(), asyncio.Event(), queue.finish, []

    async def finish(*args: Any, **kwargs: Any) -> bool:
        if not settles:
            task = asyncio.current_task()
            assert task is not None
            settles.append(task)
            reached.set()
            await release.wait()
        return await real(*args, **kwargs)

    monkeypatch.setattr(queue, "finish", finish)
    return reached, release, settles


async def test_retried_partial_resume_does_not_answer_the_rest(app, db, monkeypatch, mcp_server):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("a", "b"))
    thread, intrs, claimed = await _resume_run(env, agent_id, "a")
    reached, release, settles = _held_finish(monkeypatch)
    task = asyncio.create_task(execute(claimed, lambda: "lost"))
    await asyncio.wait_for(reached.wait(), 10)
    assert mcp_server.calls == [("echo", {"text": "a"})]

    row = await _retry(db, claimed, task)
    assert row.status == "interrupted" and row.attempts == 2
    assert mcp_server.calls == [("echo", {"text": "a"})]  # b was never run
    assert [i["id"] for i in await pending(env, thread)] == [intrs["b"]["id"]]
    release.set()  # the stale settle goes through, fenced
    await asyncio.wait_for(settles[0], 10)
    assert (await _row(db, str(claimed.id))).status == "interrupted"


FAKE = {
    "id": "stale-interrupt",
    "value": {"type": "tool_approval", "name": ECHO, "args": {"text": "x"}},
    "response_schema": {"type": "object"},
    "task_id": "t",
    "agent_path": ["a"],
    "agent_version": 1,
}


async def _forge_interrupt(thread: str) -> None:
    async with get_engine().begin() as conn:
        await conn.execute(
            text(
                "UPDATE threads SET interrupts = jsonb_build_array(CAST(:i AS jsonb)),"
                " status = 'interrupted' WHERE id = :id"
            ),
            {"i": json.dumps(FAKE), "id": uuid.UUID(thread)},
        )


async def test_stale_interrupt_ids_never_reach_the_graph(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, lambda m: _reply("hello"))
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "success"
    await _forge_interrupt(thread)
    calls = len(env.calls)
    run = await run_to_end(env, thread, _resume(agent_id, {FAKE["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [] and len(env.calls) == calls
    out = await _thread(env, thread)
    assert out["status"] == "idle" and out["interrupts"] == {}


async def test_stale_id_is_not_handed_to_the_one_pending(app, db, monkeypatch, mcp_server, worker):
    # A dict not keyed by interrupt-id-shaped (hex digest) keys is no resume map to LangGraph:
    # it would go, whole, to the one pending interrupt.
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, real = await _interrupted(env, agent_id)
    await _forge_interrupt(thread)
    run = await run_to_end(env, thread, _resume(agent_id, {FAKE["id"]: APPROVE}))
    assert run["status"] == "interrupted"
    assert (await _row(db, run["run_id"])).error is None
    assert mcp_server.calls == []
    assert await pending(env, thread) == real


async def test_interrupted_run_then_queued_input(app, db, monkeypatch, mcp_server):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread = await _new_thread(env)
    a = (await _post(env, thread, _input(agent_id))).json()["run_id"]
    b = (await _post(env, thread, _input(agent_id, "second"))).json()["run_id"]
    async with Running():
        assert (await _wait(env, thread, a))["status"] == "interrupted"
        assert (await _wait(env, thread, b))["status"] == "success"
    out = await _thread(env, thread)
    assert out["status"] == "idle" and out["interrupts"] == {}
    assert mcp_server.calls == []


async def test_ask_user_flow_over_api(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch, script(("ask_user", {"question": "color?"})))
    agent_id = await _agent(env, ask_user=True)
    thread, (intr,) = await _interrupted(env, agent_id)
    assert intr["value"]["name"] == "ask_user"
    respond = {"type": "respond", "message": "blue"}
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: respond}))
    assert run["status"] == "success"
    (tm,) = [m for m in env.calls[-1] if isinstance(m, ToolMessage)]
    assert tm.content == "blue"


async def test_ask_user_rejects_approve(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch, script(("ask_user", {"question": "color?"})))
    agent_id = await _agent(env, ask_user=True)
    thread, (intr,) = await _interrupted(env, agent_id)
    before = await _run_count(db)
    resp = await _post(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"].startswith(f"invalid decision for interrupt {intr['id']}: ")
    assert await _run_count(db) == before


async def test_interrupts_invisible_from_other_project(app, db, monkeypatch, mcp_server, worker):
    env, agent_id = await _setup(app, db, monkeypatch, mcp_server, echoes("x"))
    thread, (intr,) = await _interrupted(env, agent_id)
    other, _ = await project_client(app, db)
    own = await make_agent(other, "b", {"model": await make_model(other)})
    resp = await other.post(
        f"/api/lg/threads/{thread}/runs", json=_resume(own["id"], {intr["id"]: APPROVE})
    )
    assert resp.status_code == 404 and resp.json() == {"detail": "thread not found"}
    assert (await other.get(f"/api/lg/threads/{thread}")).status_code == 404
    assert (await other.get(f"/api/lg/threads/{thread}/state")).status_code == 404
