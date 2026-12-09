"""Subagents as tools: delegation, nested approvals, shared budget and checkpoints."""

import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from langchain_core.messages import (
    AIMessage,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.messages.ai import UsageMetadata
from sqlalchemy import text

from box_elephant.db import get_engine
from box_elephant.runtime import queue
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.harness import BuildError
from box_elephant.runtime.worker import execute
from tests.conftest import fast_worker_settings, wait_for_status
from tests.fakes import RaisingChatModel
from tests.runtime.test_harness import (
    Closer,
    ClosingScripted,
    Env,
    _agent,
    _build,
    _env,
    _mcp,
    _reply,
    _skill,
)
from tests.runtime.test_interrupt_flow import (
    APPROVE,
    RULES,
    _input,
    _new_thread,
    _post,
    _resume,
    _row,
    pending,
    run_to_end,
)
from tests.runtime.test_worker import (
    SLOW,
    Gate,
    Running,
    _checkpoint_messages,
    _events,
    _make_stale,
    _new_run,
    _until,
)

ECHO = "mcp__srv__echo"
ADD = "mcp__srv__add"
Step = list[tuple[str, dict[str, Any]]]


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    fast_worker_settings(monkeypatch)


def _task(messages: list[BaseMessage]) -> str:
    return str(next(m for m in messages if isinstance(m, HumanMessage)).content)


def steps(who: str, *plan: Step) -> Callable[[list[BaseMessage]], AIMessage]:
    """Step n (n = AI messages so far) makes the calls in plan[n]; then answers
    "<who> done: <task>". Call ids include the agent and its task, so they are unique."""

    def fn(messages: list[BaseMessage]) -> AIMessage:
        n = sum(isinstance(m, AIMessage) for m in messages)
        task = _task(messages)
        if n >= len(plan):
            return _reply(f"{who} done: {task}")
        calls = [
            {"name": name, "args": args, "id": f"{who}-{task}-{n}-{i}", "type": "tool_call"}
            for i, (name, args) in enumerate(plan[n])
        ]
        return _reply(calls=calls)

    return fn


def delegate(child: str, *tasks: str) -> Step:
    return [(f"agent__{child}", {"task": t}) for t in tasks]


async def _model(env: Env, key: str, fn=None, model: Any = None) -> tuple[str, list]:
    """A model record with model_id `key`, answered by `fn` (or `model` as is); returns its id
    and the histories it was called with."""
    calls: list[list[BaseMessage]] = []

    def recording(messages: list[BaseMessage]) -> AIMessage:
        calls.append(list(messages))
        return fn(messages)

    env.models[key] = model or ClosingScripted(fn=recording, closer=Closer())
    (provider,) = (await env.c.get("/api/v1/model-providers")).json()
    resp = await env.c.post(
        "/api/v1/models", json={"provider_id": provider["id"], "name": key, "model_id": key}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"]), calls


async def _child(env: Env, name: str, fn, **config) -> tuple[str, list]:
    model_id, calls = await _model(env, name, fn)
    return await _agent(env, name=name, model=model_id, **config), calls


def mount(agent_id: str, **extra: Any) -> dict[str, Any]:
    return {"agent": agent_id, "description": "does sub-tasks", **extra}


async def _parent(env: Env, *children: str, **config) -> str:
    return await _agent(env, name="parent", subagents=[mount(c) for c in children], **config)


def _tools(messages: list[BaseMessage]) -> list[ToolMessage]:
    return [m for m in messages if isinstance(m, ToolMessage)]


async def _gated_srv(env: Env, mcp_server, patterns=("echo",), **server) -> list[dict]:
    return [{"server": await _mcp(env, mcp_server, **server), "require_approval": list(patterns)}]


# --- delegation ---


async def test_delegation_returns_child_result(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    child, _ = await _child(env, "child", steps("child"))
    agent_id = await _parent(env, child)
    run = await run_to_end(env, await _new_thread(env), _input(agent_id))
    assert run["status"] == "success"
    history = env.calls[-1]
    assert [m.type for m in history] == ["human", "ai", "tool"]
    (tm,) = _tools(history)
    assert tm.name == "agent__child" and tm.content == "child done: x"


async def test_child_sees_only_the_task(app, db, monkeypatch, worker):
    plan = steps("parent", delegate("child", "x"), delegate("child", "y"))
    env = await _env(app, db, monkeypatch, plan)
    child, calls = await _child(env, "child", steps("child"), system_prompt="CHILD-PROMPT")
    run = await run_to_end(env, await _new_thread(env), _input(await _parent(env, child)))
    assert run["status"] == "success"
    assert len(calls) == 2
    for history, task in zip(calls, ["x", "y"], strict=True):
        system, human = history
        assert isinstance(system, SystemMessage) and system.content == "CHILD-PROMPT"
        assert isinstance(human, HumanMessage) and human.content == task


async def test_child_tool_approval_interrupts_top_level_run(
    app, db, monkeypatch, mcp_server, worker
):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ADD, {"a": 1, "b": 2})], [(ECHO, {"text": "x"})])
    child, _ = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server))
    agent_id = await _parent(env, child)
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["agent_path"] == ["parent", "child"]
    assert intr["value"]["name"] == ECHO
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [("add", {"a": 1, "b": 2}), ("echo", {"text": "x"})]


async def test_same_subagent_called_twice_in_one_step(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "A", "B")))

    def child_fn(messages: list[BaseMessage]) -> AIMessage:
        task = _task(messages)
        return steps("child", [(ADD, {"a": 1, "b": 2})], [(ECHO, {"text": task})])(messages)

    child, _ = await _child(env, "child", child_fn, mcp_servers=await _gated_srv(env, mcp_server))
    agent_id = await _parent(env, child)
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    intrs = await pending(env, thread)
    assert len(intrs) == 2 and intrs[0]["id"] != intrs[1]["id"]
    by_task = {i["value"]["args"]["text"]: i for i in intrs}
    assert set(by_task) == {"A", "B"}

    run = await run_to_end(env, thread, _resume(agent_id, {by_task["A"]["id"]: APPROVE}))
    assert run["status"] == "interrupted"
    (rest,) = await pending(env, thread)
    assert rest["id"] == by_task["B"]["id"] and rest["agent_path"] == ["parent", "child"]
    assert [c for c in mcp_server.calls if c[0] == "echo"] == [("echo", {"text": "A"})]

    reject = {"type": "reject", "message": "not B"}
    run = await run_to_end(env, thread, _resume(agent_id, {rest["id"]: reject}))
    assert run["status"] == "success"
    assert sorted(str(m.content) for m in _tools(env.calls[-1])) == [
        "child done: A",
        "child done: B",
    ]
    assert [c for c in mcp_server.calls if c[0] == "echo"] == [("echo", {"text": "A"})]
    assert [c for c in mcp_server.calls if c[0] == "add"] == [("add", {"a": 1, "b": 2})] * 2


async def test_two_level_nesting(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("mid", "x")))
    plan = steps("leaf", [(ECHO, {"text": "x"})])
    leaf, _ = await _child(env, "leaf", plan, mcp_servers=await _gated_srv(env, mcp_server))
    mid, mid_calls = await _child(
        env, "mid", steps("mid", delegate("leaf", "x")), subagents=[mount(leaf)]
    )
    agent_id = await _parent(env, mid)
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["agent_path"] == ["parent", "mid", "leaf"]
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "x"})]
    assert [str(m.content) for m in _tools(mid_calls[-1])] == ["leaf done: x"]
    assert [str(m.content) for m in _tools(env.calls[-1])] == ["mid done: x"]


async def test_delegation_approval_is_independent_of_child_approval(
    app, db, monkeypatch, mcp_server, worker
):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ECHO, {"text": "x"})])
    child, calls = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server))
    agent_id = await _agent(env, name="parent", subagents=[mount(child, require_approval=True)])

    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["value"]["name"] == "agent__child" and intr["agent_path"] == ["parent"]
    assert calls == []
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert run["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["value"]["name"] == ECHO and intr["agent_path"] == ["parent", "child"]
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert run["status"] == "success"
    assert mcp_server.calls == [("echo", {"text": "x"})]

    calls.clear()
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    reject = {"type": "reject", "message": "no"}
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: reject}))
    assert run["status"] == "success"
    assert calls == []
    assert mcp_server.calls == [("echo", {"text": "x"})]


async def test_child_ask_user(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [("ask_user", {"question": "color?"})])
    child, calls = await _child(env, "child", plan, ask_user=True)
    agent_id = await _parent(env, child)
    thread = await _new_thread(env)
    assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["agent_path"] == ["parent", "child"] and intr["value"]["name"] == "ask_user"
    answer = {"type": "respond", "message": "blue"}
    run = await run_to_end(env, thread, _resume(agent_id, {intr["id"]: answer}))
    assert run["status"] == "success"
    assert [m.content for m in _tools(calls[-1])] == ["blue"]
    assert [m.content for m in _tools(env.calls[-1])] == ["child done: x"]


async def test_child_inherits_forward_context(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    sid = await _mcp(
        env,
        mcp_server,
        auth_type="forward",
        forward_rules=RULES,
        context={"user_token": "Bearer t"},
    )
    plan = steps("child", [(ECHO, {"text": "x"})])
    child, _ = await _child(env, "child", plan, mcp_servers=[{"server": sid}])
    agent_id = await _parent(env, child)
    ctx = {"user_token": "Bearer fwd-child-9"}
    run = await run_to_end(env, await _new_thread(env), _input(agent_id, context=ctx))
    assert run["status"] == "success"
    assert mcp_server.last_headers["authorization"] == "Bearer fwd-child-9"


# --- shared budget, own limits ---


async def test_usage_includes_children(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ADD, {"a": 1, "b": 2})])
    child, _ = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server, ()))
    run = await run_to_end(env, await _new_thread(env), _input(await _parent(env, child)))
    assert run["status"] == "success"
    assert (await _row(db, run["run_id"])).usage["input_tokens"] == 12


class Heavy(ClosingScripted):
    def _usage(self) -> dict[str, Any]:
        usage = UsageMetadata(input_tokens=1_000, output_tokens=0, total_tokens=1_000)
        return {"usage_metadata": usage, "response_metadata": {"model_name": "heavy"}}


async def test_token_budget_is_shared_across_tree(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    calls: list[list[BaseMessage]] = []
    plan = steps("child", [(ADD, {"a": 1, "b": 2})])

    def recording(messages: list[BaseMessage]) -> AIMessage:
        calls.append(list(messages))
        return plan(messages)

    model_id, _ = await _model(env, "child", model=Heavy(fn=recording, closer=Closer()))
    child = await _agent(
        env,
        name="child",
        model=model_id,
        mcp_servers=await _gated_srv(env, mcp_server, ()),
        limits={"max_tokens_per_run": 10_000_000},
    )
    agent_id = await _parent(env, child, limits={"max_tokens_per_run": 1_000})
    thread = await _new_thread(env)
    run = await run_to_end(env, thread, _input(agent_id))
    assert run["status"] == "success"
    assert len(calls) == 1  # the child's second call is over the top-level budget
    messages = await _checkpoint_messages(thread)
    (tm,) = _tools(messages)
    assert str(tm.content).startswith("Token limit exceeded")
    assert len(env.calls) == 1 and messages[-1].text.startswith("Token limit exceeded")


async def test_child_max_steps_is_its_own(app, db, monkeypatch, mcp_server, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    forever = steps("child", *[[(ADD, {"a": 1, "b": 2})]] * 10)
    child, calls = await _child(
        env,
        "child",
        forever,
        mcp_servers=await _gated_srv(env, mcp_server, ()),
        limits={"max_steps": 1},
    )
    run = await run_to_end(env, await _new_thread(env), _input(await _parent(env, child)))
    assert run["status"] == "success"
    assert len(calls) == 1
    (tm,) = _tools(env.calls[-1])
    assert "limit" in str(tm.content)
    assert len(env.calls) == 2


async def test_child_failure_becomes_tool_error(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    model_id, _ = await _model(env, "child", model=RaisingChatModel(RuntimeError("boom")))
    child = await _agent(env, name="child", model=model_id)
    run = await run_to_end(env, await _new_thread(env), _input(await _parent(env, child)))
    assert run["status"] == "success"
    (tm,) = _tools(env.calls[-1])
    assert tm.status == "error" and tm.content == "Tool `agent__child` failed: RuntimeError"


# --- building ---


async def test_archived_subagent_fails_build(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch)
    child, _ = await _child(env, "child", steps("child"))
    agent_id = await _parent(env, child)
    assert (await env.c.delete(f"/api/v1/agents/{child}")).status_code == 204
    run = await run_to_end(env, await _new_thread(env), _input(agent_id))
    assert run["status"] == "error"
    assert (await _row(db, run["run_id"])).error == f"agent is archived or missing: {child}"


async def test_long_subagent_name_fails_build(app, db, monkeypatch, worker):
    env = await _env(app, db, monkeypatch)
    child, _ = await _child(env, "c" * 60, steps("child"))
    run = await run_to_end(env, await _new_thread(env), _input(await _parent(env, child)))
    assert run["status"] == "error"
    error = (await _row(db, run["run_id"])).error
    assert error is not None
    assert error.startswith("agent name is too long to mount as a subagent")


async def test_unpinned_subagent_fails_build(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    child, _ = await _child(env, "child", steps("child"))
    agent_id = await _parent(env, child)
    async with get_engine().begin() as conn:  # publish always pins; simulate a row that did not
        await conn.execute(
            text("UPDATE agent_versions SET config = config #- '{subagents,0,version}'")
        )
    with pytest.raises(BuildError, match=f"subagent version not pinned: {child}"):
        await _build(env, agent_id)


async def test_failed_child_build_closes_models(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    first, _ = await _child(env, "first", steps("first"))
    sid = await _skill(env)
    second, _ = await _child(env, "second", steps("second"), skills=[{"skill": sid}])
    agent_id = await _parent(env, first, second)
    async with get_engine().begin() as conn:
        await conn.execute(text("UPDATE skills SET archived_at = now()"))
    with pytest.raises(BuildError):
        await _build(env, agent_id)
    assert {k: m.closer.closed for k, m in env.models.items()} == {
        "main": 1,
        "first": 1,
        "second": 1,
    }


async def test_aclose_closes_the_whole_tree(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    child, _ = await _child(env, "child", steps("child"))
    built = await _build(env, await _parent(env, child))
    assert len(built.chats) == 2
    await built.aclose()
    assert {k: m.closer.closed for k, m in env.models.items()} == {"main": 1, "child": 1}


async def test_secrets_cover_the_whole_tree(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(
        env, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "child-secret-5"}
    )
    child, _ = await _child(env, "child", steps("child"), mcp_servers=[{"server": sid}])
    built = await _build(env, await _parent(env, child))
    assert "child-secret-5" in built.context.secrets


# --- events and checkpoints ---


@pytest.mark.parametrize("flag", [False, True])
async def test_subgraph_events(app, db, monkeypatch, worker, flag):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    child, _ = await _child(env, "child", steps("child"))
    run = await _new_run(
        db,
        env,
        await _parent(env, child),
        stream_modes=["messages-tuple"],
        stream_subgraphs=flag,
    )
    evs = await _events(run.id)
    assert evs[-1][1]["status"] == "success"
    nested = [(name, data) for name, data in evs if "|" in name]
    if not flag:
        assert nested == []
        return
    assert nested and all(name.startswith("messages|tools:") for name, _ in nested)
    assert {data[1]["lc_agent_name"] for _, data in nested} == {"child"}


async def _namespaces(thread: str) -> set[str]:
    async with get_engine().connect() as conn:
        rows = await conn.execute(
            text("SELECT DISTINCT checkpoint_ns FROM checkpoints WHERE thread_id = :t"),
            {"t": thread},
        )
        return {ns for (ns,) in rows}


async def test_child_state_is_checkpointed_under_parent_thread(
    app, db, monkeypatch, mcp_server, worker
):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ECHO, {"text": "x"})])
    child, _ = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server))
    thread = await _new_thread(env)
    run = await run_to_end(env, thread, _input(await _parent(env, child)))
    assert run["status"] == "interrupted"
    assert any(ns.startswith("tools:") for ns in await _namespaces(thread))


async def _child_has_tool_result(thread: str) -> bool:
    saver = await get_checkpointer()
    async for saved in saver.alist({"configurable": {"thread_id": thread}}):
        if saved.config["configurable"]["checkpoint_ns"].startswith("tools:"):
            messages = saved.checkpoint["channel_values"].get("messages", [])
            if any(isinstance(m, ToolMessage) for m in messages):
                return True
    return False


async def test_lost_run_resumes_child_from_its_checkpoint(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ECHO, {"text": "quick"})], [(ECHO, {"text": SLOW})])
    child, _ = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server, ()))
    gate = Gate(times=1)
    gate.install(monkeypatch)
    run = await _new_run(db, env, await _parent(env, child))
    claimed = await queue.claim("w1")
    assert claimed is not None and claimed.id == run.id
    task = asyncio.create_task(execute(claimed, lambda: "lost"))
    await asyncio.wait_for(gate.entered.wait(), 10)
    await _until(lambda: _child_has_tool_result(str(run.thread_id)))
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await _make_stale(claimed.id)
    assert await queue.sweep() == [(claimed.id, "pending")]
    second = await queue.claim("w2")
    assert second is not None and second.attempts == 2
    await execute(second, lambda: None)
    row = await wait_for_status(db, claimed.id, "success", "interrupted", "error")
    assert row.status == "success"
    assert gate.calls["quick"] == 1 and gate.calls[SLOW] == 2
    gate.release.set()


async def test_cancelled_resume_keeps_child_agent_path(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, steps("parent", delegate("child", "x")))
    plan = steps("child", [(ECHO, {"text": "x"})])
    child, _ = await _child(env, "child", plan, mcp_servers=await _gated_srv(env, mcp_server))
    agent_id = await _parent(env, child)
    thread = await _new_thread(env)
    async with Running():
        assert (await run_to_end(env, thread, _input(agent_id)))["status"] == "interrupted"
    (intr,) = await pending(env, thread)
    assert intr["agent_path"] == ["parent", "child"]

    # The resume run is cancelled while the approved tool runs: the child never re-raises,
    # so this attempt does not know the interrupt's path.
    gate = Gate(word="x")
    gate.install(monkeypatch)
    resp = await _post(env, thread, _resume(agent_id, {intr["id"]: APPROVE}))
    assert resp.status_code == 200, resp.text
    claimed = await queue.claim("w1")
    assert claimed is not None
    task = asyncio.create_task(execute(claimed, lambda: "cancel"))
    await asyncio.wait_for(gate.entered.wait(), 10)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    gate.release.set()
    assert (await _row(db, str(claimed.id))).status == "cancelled"
    assert [i["agent_path"] for i in await pending(env, thread)] == [["parent", "child"]]
