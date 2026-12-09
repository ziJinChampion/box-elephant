import uuid
from typing import Any

import jsonschema
import pytest
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langgraph.types import Command
from pydantic import ValidationError

from box_elephant.agents.schemas import McpMount
from box_elephant.db import get_sessionmaker
from box_elephant.mcp_servers import service as mcp_service
from box_elephant.runtime.harness import BuiltAgent, approval_rules
from box_elephant.runtime.tools import mcp_tools
from tests.runtime.test_harness import (
    _agent,
    _bound,
    _build,
    _call,
    _config,
    _env,
    _mcp,
    _reply,
    _tool_messages,
)

ECHO = "mcp__srv__echo"
ADD = "mcp__srv__add"


def calls_then_done(*calls: tuple[str, dict[str, Any]]):
    """One step with all `calls` in parallel, then answers once every result is in."""

    def fn(messages: list[BaseMessage]) -> AIMessage:
        if isinstance(messages[-1], ToolMessage):
            return _reply("done")
        return _reply(calls=[_call(n, a, messages, i) for i, (n, a) in enumerate(calls)])

    return fn


async def _gated(app, db, monkeypatch, mcp_server, patterns: list[str], *calls, **mount):
    env = await _env(app, db, monkeypatch, calls_then_done(*calls))
    sid = await _mcp(env, mcp_server)
    mounts = [{"server": sid, "require_approval": patterns, **mount}]
    return env, await _build(env, await _agent(env, mcp_servers=mounts))


async def _start(built: BuiltAgent, thread: str) -> None:
    await built.graph.ainvoke(
        {"messages": [HumanMessage("hi")]}, _config(thread), context=built.context
    )


async def _resume(built: BuiltAgent, thread: str, answers: dict[str, Any]) -> None:
    await built.graph.ainvoke(Command(resume=answers), _config(thread), context=built.context)


async def _state(built: BuiltAgent, thread: str):
    return await built.graph.aget_state(_config(thread))


async def test_gated_tool_pauses_before_running(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    assert intr.value["type"] == "tool_approval"
    assert intr.value["name"] == ECHO
    assert intr.value["args"] == {"text": "x"}
    assert mcp_server.calls == []
    assert any("HumanInTheLoopMiddleware" in n for n in built.graph.nodes)


async def test_approve_runs_the_tool(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    await _resume(built, thread, {intr.id: {"type": "approve"}})
    assert mcp_server.calls == [("echo", {"text": "x"})]
    state = await _state(built, thread)
    assert state.next == () and state.interrupts == ()
    assert state.values["messages"][-1].content == "done"


async def test_reject_skips_the_tool(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    await _resume(built, thread, {intr.id: {"type": "reject", "message": "no"}})
    assert mcp_server.calls == []
    (tm,) = _tool_messages((await _state(built, thread)).values["messages"])
    assert tm.status == "error" and "no" in str(tm.content)
    assert len(env.calls) == 2


async def test_edit_runs_with_edited_args(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    edit = {"type": "edit", "edited_action": {"name": ECHO, "args": {"text": "edited"}}}
    await _resume(built, thread, {intr.id: edit})
    assert mcp_server.calls == [("echo", {"text": "edited"})]


async def test_edit_cannot_switch_tool(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    edit = {"type": "edit", "edited_action": {"name": ADD, "args": {"a": 1, "b": 2}}}
    with pytest.raises(ValidationError):
        await _resume(built, thread, {intr.id: edit})
    assert [i.id for i in (await _state(built, thread)).interrupts] == [intr.id]
    assert mcp_server.calls == []


@pytest.mark.parametrize(
    ("patterns", "gated"),
    [
        (["ec*"], {ECHO}),
        (["*"], {ECHO, ADD}),
        (["ECHO"], set()),
        (["delete_*"], set()),
        (["mcp__*"], set()),
    ],
)
async def test_patterns(app, db, monkeypatch, mcp_server, patterns, gated):
    env, built = await _gated(
        app, db, monkeypatch, mcp_server, patterns, (ECHO, {"text": "x"}), (ADD, {"a": 1, "b": 2})
    )
    thread = str(uuid.uuid4())
    await _start(built, thread)
    assert {i.value["name"] for i in (await _state(built, thread)).interrupts} == gated


async def test_whitelisted_out_tool_gets_no_rule(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    mount = McpMount(server=uuid.UUID(sid), tools=["add"], require_approval=["*"])
    async with get_sessionmaker()() as s:
        server = await mcp_service.get_server(s, env.scope, mount.server)
    assert set(approval_rules(server, mount, mcp_tools(server, mount, {}))) == {ADD}


async def test_ungated_tool_in_same_step_runs_once(app, db, monkeypatch, mcp_server):
    env, built = await _gated(
        app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}), (ADD, {"a": 1, "b": 2})
    )
    thread = str(uuid.uuid4())
    await _start(built, thread)
    assert mcp_server.calls == [("add", {"a": 1, "b": 2})]
    (intr,) = (await _state(built, thread)).interrupts
    await _resume(built, thread, {intr.id: {"type": "approve"}})
    assert mcp_server.calls == [("add", {"a": 1, "b": 2}), ("echo", {"text": "x"})]
    assert (await _state(built, thread)).next == ()


async def test_two_gated_calls_are_answered_independently(app, db, monkeypatch, mcp_server):
    env, built = await _gated(
        app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "a"}), (ECHO, {"text": "b"})
    )
    thread = str(uuid.uuid4())
    await _start(built, thread)
    pending = (await _state(built, thread)).interrupts
    assert len(pending) == 2 and pending[0].id != pending[1].id
    by_text = {i.value["args"]["text"]: i for i in pending}
    await _resume(built, thread, {by_text["a"].id: {"type": "approve"}})
    assert mcp_server.calls == [("echo", {"text": "a"})]
    assert [i.id for i in (await _state(built, thread)).interrupts] == [by_text["b"].id]
    await _resume(built, thread, {by_text["b"].id: {"type": "approve"}})
    assert mcp_server.calls == [("echo", {"text": "a"}), ("echo", {"text": "b"})]
    state = await _state(built, thread)
    assert state.next == () and state.values["messages"][-1].content == "done"


async def _ask(app, db, monkeypatch) -> tuple[Any, BuiltAgent, str]:
    env = await _env(app, db, monkeypatch, calls_then_done(("ask_user", {"question": "color?"})))
    built = await _build(env, await _agent(env, ask_user=True))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    return env, built, thread


async def test_ask_user_roundtrip(app, db, monkeypatch):
    env, built, thread = await _ask(app, db, monkeypatch)
    (intr,) = (await _state(built, thread)).interrupts
    assert intr.value["name"] == "ask_user"
    assert intr.value["args"] == {"question": "color?"}
    await _resume(built, thread, {intr.id: {"type": "respond", "message": "blue"}})
    (tm,) = _tool_messages(env.calls[-1])
    assert tm.content == "blue"


async def test_ask_user_only_allows_respond(app, db, monkeypatch):
    env, built, thread = await _ask(app, db, monkeypatch)
    (intr,) = (await _state(built, thread)).interrupts
    with pytest.raises(ValidationError):
        await _resume(built, thread, {intr.id: {"type": "approve"}})
    assert [i.id for i in (await _state(built, thread)).interrupts] == [intr.id]


async def test_ask_user_disabled_means_no_tool(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    await _start(built, str(uuid.uuid4()))
    assert "ask_user" not in _bound(env) and ECHO in _bound(env)


async def test_no_rules_means_no_hitl_middleware(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    assert not any("HumanInTheLoopMiddleware" in n for n in built.graph.nodes)


async def test_interrupt_carries_response_schema(app, db, monkeypatch, mcp_server):
    env, built = await _gated(app, db, monkeypatch, mcp_server, ["echo"], (ECHO, {"text": "x"}))
    thread = str(uuid.uuid4())
    await _start(built, thread)
    (intr,) = (await _state(built, thread)).interrupts
    assert isinstance(intr.response_schema, dict)
    jsonschema.validate({"type": "approve"}, intr.response_schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"type": "respond", "message": "x"}, intr.response_schema)
