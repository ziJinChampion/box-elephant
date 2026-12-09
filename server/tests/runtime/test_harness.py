import asyncio
import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from sqlalchemy import text

from box_elephant.db import get_engine, get_sessionmaker
from box_elephant.gateway.providers import RETRIABLE_ERRORS
from box_elephant.runtime import tools as runtime_tools
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.harness import BuildError, BuiltAgent, build_agent
from box_elephant.tenancy.scope import Principal, Scope
from tests.factories import project_client
from tests.fakes import RaisingChatModel, ScriptedChatModel, patch_provider
from tests.skills.helpers import make_skill_zip

SECRET = "sk-harness-secret-value"
SKILL_BODY = "Follow the SKILL-BODY-MARKER steps."

Script = Callable[[list[BaseMessage]], AIMessage]


def _call(name: str, args: dict[str, Any], messages: list[BaseMessage], i: int = 0) -> dict:
    # Ids derive from the history, so a replay produces the same reply.
    return {"name": name, "args": args, "id": f"call_{len(messages)}_{i}", "type": "tool_call"}


def _reply(content: str = "", calls: list[dict] | None = None) -> AIMessage:
    return AIMessage(content=content, tool_calls=calls or [])


def tool_then_answer(name: str, args: dict[str, Any]) -> Script:
    def fn(messages: list[BaseMessage]) -> AIMessage:
        if isinstance(messages[-1], ToolMessage):
            return _reply("done")
        return _reply(calls=[_call(name, args, messages)])

    return fn


class Closer:
    def __init__(self) -> None:
        self.closed = 0

    async def close(self) -> None:
        self.closed += 1


class ClosingScripted(ScriptedChatModel):
    closer: Any = None

    @property
    def root_async_client(self) -> Closer:
        return self.closer


@dataclass
class Env:
    c: httpx.AsyncClient
    scope: Scope
    model_id: str
    calls: list[list[BaseMessage]]
    models: dict[str, Any]


async def _env(app, db, monkeypatch, fn: Script | None = None, *, fallback: Script | None = None):
    c, project = await project_client(app, db)
    resp = await c.post(
        "/api/v1/model-providers", json={"name": "p", "type": "openai", "secret": SECRET}
    )
    assert resp.status_code == 201, resp.text
    pid = resp.json()["id"]
    calls: list[list[BaseMessage]] = []

    def recording(f: Script) -> Script:
        def inner(messages: list[BaseMessage]) -> AIMessage:
            calls.append(list(messages))
            return f(messages)

        return inner

    models: dict[str, Any] = {
        "main": ClosingScripted(fn=recording(fn or (lambda m: _reply("hello"))), closer=Closer())
    }
    fallback_ids = []
    if fallback is not None:
        models["backup"] = ClosingScripted(fn=recording(fallback), closer=Closer())
        resp = await c.post(
            "/api/v1/models", json={"provider_id": pid, "name": "backup", "model_id": "backup"}
        )
        fallback_ids.append(resp.json()["id"])
    resp = await c.post(
        "/api/v1/models",
        json={"provider_id": pid, "name": "main", "model_id": "main", "fallbacks": fallback_ids},
    )
    assert resp.status_code == 201, resp.text
    patch_provider(monkeypatch, "openai", lambda config, model_id, params: models[model_id])
    scope = Scope(project.id, project.org_id, "member", Principal(None, None))
    return Env(c, scope, resp.json()["id"], calls, models)


async def _mcp(env: Env, mcp_server, name: str = "srv", **extra) -> str:
    body = {"name": name, "url": mcp_server.url, "auth_type": "none", **extra}
    resp = await env.c.post("/api/v1/mcp-servers", json=body)
    assert resp.status_code == 201, resp.text
    assert resp.json()["status"] == "ok", resp.text
    return str(resp.json()["id"])


async def _skill(env: Env, name: str = "guide-skill", extra: dict[str, bytes] | None = None) -> str:
    zipped = make_skill_zip(
        name=name, description="Helps with guides", body=SKILL_BODY, extra=extra
    )
    resp = await env.c.post("/api/v1/skills", files={"file": ("s.zip", zipped, "application/zip")})
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def _agent(env: Env, **config) -> str:
    resp = await env.c.post(
        "/api/v1/agents", json={"name": "a", "config": {"model": env.model_id, **config}}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def _build(env: Env, agent_id: str, **kw) -> BuiltAgent:
    kw.setdefault("forward", {})
    kw.setdefault("run_id", uuid.uuid4())
    async with get_sessionmaker()() as s:
        return await build_agent(
            s, env.scope, uuid.UUID(agent_id), 1, checkpointer=await get_checkpointer(), **kw
        )


def _config(thread: str | None = None) -> dict:
    return {"configurable": {"thread_id": thread or str(uuid.uuid4())}}


async def _run(built: BuiltAgent, msg: str = "hi", thread: str | None = None) -> list:
    out = await built.graph.ainvoke(
        {"messages": [HumanMessage(msg)]}, _config(thread), context=built.context
    )
    return out["messages"]


def _bound(env: Env) -> set[str]:
    return {t.name for t in env.models["main"].bound}


def _tool_messages(messages: list) -> list[ToolMessage]:
    return [m for m in messages if isinstance(m, ToolMessage)]


async def test_plain_reply(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch, lambda m: _reply("scripted answer"))
    built = await _build(env, await _agent(env))
    messages = await _run(built)
    assert messages[-1].content == "scripted answer"
    assert built.context.tokens_used() == 5  # one model call: 3 in + 2 out


async def test_system_prompt_includes_skill_catalog(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    sid = await _skill(env)
    built = await _build(
        env, await _agent(env, system_prompt="You are helpful.", skills=[{"skill": sid}])
    )
    await _run(built)
    first = env.calls[0][0]
    assert isinstance(first, SystemMessage)
    assert "You are helpful." in first.text
    assert "guide-skill" in first.text and "Helps with guides" in first.text
    assert "SKILL-BODY-MARKER" not in first.text


async def test_mcp_tool_roundtrip(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, tool_then_answer("mcp__srv__echo", {"text": "ping-42"}))
    sid = await _mcp(env, mcp_server)
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    (tm,) = _tool_messages(await _run(built))
    assert tm.status == "success"
    assert "ping-42" in str(tm.content)


async def test_mcp_whitelist(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    mounts = [{"server": sid, "tools": ["echo", "not-in-catalog"]}]
    built = await _build(env, await _agent(env, mcp_servers=mounts))
    await _run(built)
    assert _bound(env) == {"mcp__srv__echo"}


async def test_forward_header_reaches_mcp_server(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, tool_then_answer("mcp__srv__echo", {"text": "x"}))
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    sid = await _mcp(
        env,
        mcp_server,
        auth_type="forward",
        forward_rules=rules,
        context={"user_token": "Bearer at-create"},
    )
    built = await _build(
        env, await _agent(env, mcp_servers=[{"server": sid}]), forward={"user_token": "Bearer abc"}
    )
    await _run(built)
    assert mcp_server.last_headers["authorization"] == "Bearer abc"


async def test_one_mcp_session_per_tool_call(app, db, monkeypatch, mcp_server):
    def twice(messages: list[BaseMessage]) -> AIMessage:
        done = len(_tool_messages(messages))
        if done == 2:
            return _reply("done")
        return _reply(calls=[_call("mcp__srv__echo", {"text": str(done)}, messages)])

    env = await _env(app, db, monkeypatch, twice)
    sid = await _mcp(env, mcp_server)
    agent_id = await _agent(env, mcp_servers=[{"server": sid}])
    clients: list[httpx.AsyncClient] = []
    real = runtime_tools.guarded_client

    def recording(**kwargs: Any) -> httpx.AsyncClient:
        clients.append(real(**kwargs))
        return clients[-1]

    monkeypatch.setattr(runtime_tools, "guarded_client", recording)
    mcp_server.last_headers = {"marker": "before-build"}
    built = await _build(env, agent_id)
    assert mcp_server.last_headers == {"marker": "before-build"}
    assert clients == []
    messages = await _run(built)
    assert [tm.status for tm in _tool_messages(messages)] == ["success", "success"]
    assert len(clients) == 2
    assert all(c.is_closed for c in clients)


async def test_unusable_tool_names_are_skipped(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(env, mcp_server)
    schema = {"type": "object", "properties": {}}
    catalog = [
        {"name": "echo", "description": "Echo", "input_schema": schema},
        {"name": "bad name!", "description": "x", "input_schema": schema},
        {"name": "t" * 60, "description": "x", "input_schema": schema},
    ]
    async with get_engine().begin() as conn:
        await conn.execute(
            text("UPDATE mcp_servers SET tool_catalog = CAST(:c AS jsonb) WHERE id = :id"),
            {"c": json.dumps(catalog), "id": uuid.UUID(sid)},
        )
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    await _run(built)
    assert _bound(env) == {"mcp__srv__echo"}


async def test_mcp_server_down_becomes_tool_error(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, tool_then_answer("mcp__srv__echo", {"text": "x"}))
    sid = await _mcp(env, mcp_server)
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    mcp_server.stop()
    try:
        messages = await _run(built)
    finally:
        mcp_server.start()
    (tm,) = _tool_messages(messages)
    assert tm.status == "error"
    assert str(tm.content).startswith("Tool `mcp__srv__echo` failed: ")
    assert messages[-1].content == "done"


SKILL_FILES = {
    "references/guide.md": b"Guide content here",
    "references/blob.bin": b"\xff\xfe\x00\x01",
    "scripts/run.sh": b"echo hi",
}


async def test_activate_skill_and_read_file(app, db, monkeypatch):
    requests = [
        ("activate_skill", {"name": "guide-skill"}),
        ("read_skill_file", {"skill": "guide-skill", "path": "references/guide.md"}),
        ("read_skill_file", {"skill": "guide-skill", "path": "scripts/run.sh"}),
        ("read_skill_file", {"skill": "guide-skill", "path": "references/missing.md"}),
        ("activate_skill", {"name": "other-skill"}),
        ("read_skill_file", {"skill": "guide-skill", "path": "references/blob.bin"}),
    ]

    def fn(messages: list[BaseMessage]) -> AIMessage:
        if isinstance(messages[-1], ToolMessage):
            return _reply("done")
        return _reply(calls=[_call(n, a, messages, i) for i, (n, a) in enumerate(requests)])

    env = await _env(app, db, monkeypatch, fn)
    sid = await _skill(env, extra=SKILL_FILES)
    built = await _build(env, await _agent(env, skills=[{"skill": sid}]))
    by_id = {tm.tool_call_id: str(tm.content) for tm in _tool_messages(await _run(built))}
    results = [by_id[f"call_2_{i}"] for i in range(len(requests))]
    assert "SKILL-BODY-MARKER" in results[0] and "references/guide.md" in results[0]
    assert "scripts/run.sh" not in results[0]
    assert results[1] == "Guide content here"
    assert results[2] == "File not found: scripts/run.sh"
    assert results[3] == "File not found: references/missing.md"
    assert results[4] == "Unknown skill: other-skill. Available: guide-skill"
    assert results[5] == "File is not text: references/blob.bin"


async def test_read_skill_file_truncates(app, db, monkeypatch):
    args = {"skill": "guide-skill", "path": "references/big.md"}
    env = await _env(app, db, monkeypatch, tool_then_answer("read_skill_file", args))
    sid = await _skill(env, extra={"references/big.md": b"a" * 150_000})
    built = await _build(env, await _agent(env, skills=[{"skill": sid}]))
    (tm,) = _tool_messages(await _run(built))
    content = str(tm.content)
    assert content.endswith("[truncated]")
    assert len(content) <= 100_000 + len("\n[truncated]")


async def test_max_steps_ends_gracefully(app, db, monkeypatch, mcp_server):
    def forever(messages: list[BaseMessage]) -> AIMessage:
        return _reply(calls=[_call("mcp__srv__echo", {"text": "again"}, messages)])

    env = await _env(app, db, monkeypatch, forever)
    sid = await _mcp(env, mcp_server)
    agent_id = await _agent(env, mcp_servers=[{"server": sid}], limits={"max_steps": 3})
    messages = await _run(await _build(env, agent_id))
    assert len(env.calls) == 3
    assert "limit" in messages[-1].content


async def test_token_budget_ends_gracefully(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch)
    agent_id = await _agent(env, limits={"max_tokens_per_run": 1_000})
    messages = await _run(await _build(env, agent_id, usage_base=1_000))
    assert env.calls == []
    assert messages[-1].content.startswith("Token limit exceeded")


async def test_dangling_tool_calls_are_patched(app, db, monkeypatch, mcp_server):
    def fn(messages: list[BaseMessage]) -> AIMessage:
        if any(isinstance(m, HumanMessage) and m.content == "second" for m in messages):
            return _reply("ok")
        return _reply(calls=[_call("mcp__srv__echo", {"text": "x"}, messages)])

    env = await _env(app, db, monkeypatch, fn)
    sid = await _mcp(env, mcp_server)
    built = await _build(env, await _agent(env, mcp_servers=[{"server": sid}]))
    entered = asyncio.Event()

    class Hang(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            entered.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    monkeypatch.setattr(
        runtime_tools, "guarded_client", lambda **kw: httpx.AsyncClient(transport=Hang())
    )
    thread = str(uuid.uuid4())
    task = asyncio.create_task(_run(built, "first", thread))
    await asyncio.wait_for(entered.wait(), 10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await _run(built, "second", thread)
    history = env.calls[-1]
    i = next(i for i, m in enumerate(history) if isinstance(m, AIMessage) and m.tool_calls)
    patch = history[i + 1]
    assert isinstance(patch, ToolMessage) and patch.status == "error"
    assert patch.tool_call_id == history[i].tool_calls[0]["id"]
    assert isinstance(history[i + 2], HumanMessage) and history[i + 2].content == "second"


def _retriable() -> Exception:
    request = httpx.Request("POST", "https://llm.example.com/v1")
    return RETRIABLE_ERRORS[0](
        "rate limited", response=httpx.Response(429, request=request), body=None
    )


async def test_fallback_model_is_used_in_streaming(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch, fallback=lambda m: _reply("from backup"))
    env.models["main"] = RaisingChatModel(_retriable())
    built = await _build(env, await _agent(env))
    chunks = [
        chunk
        async for chunk, _ in built.graph.astream(
            {"messages": [HumanMessage("hi")]},
            _config(),
            context=built.context,
            stream_mode="messages",
        )
        if isinstance(chunk, AIMessageChunk)
    ]
    assert len(chunks) > 1
    assert "".join(str(c.content) for c in chunks) == "from backup"


BREAK = {
    "model": "UPDATE models SET archived_at = now() WHERE id = '{model}'",
    "mcp": "UPDATE mcp_servers SET archived_at = now() WHERE id = '{mcp}'",
    "skill": "UPDATE skills SET archived_at = now() WHERE id = '{skill}'",
    "agent": "UPDATE agents SET archived_at = now() WHERE id = '{agent}'",
    "secret": "UPDATE model_providers SET secret_enc = 'v1:garbage'",
}
EXPECTED = {
    "model": "model is archived or missing: {model}",
    "mcp": "mcp server is archived or missing: {mcp}",
    "skill": "skill is archived or missing: {skill}",
    "agent": "agent is archived",
    "secret": "secret cannot be decrypted",
    "context": "missing context key: user_token",
}


@pytest.mark.parametrize("case", list(EXPECTED))
async def test_build_errors(app, db, monkeypatch, mcp_server, case):
    env = await _env(app, db, monkeypatch)
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    ids = {
        "model": env.model_id,
        "mcp": await _mcp(
            env,
            mcp_server,
            auth_type="forward",
            forward_rules=rules,
            context={"user_token": "Bearer t"},
        ),
        "skill": await _skill(env),
    }
    ids["agent"] = await _agent(
        env, mcp_servers=[{"server": ids["mcp"]}], skills=[{"skill": ids["skill"]}]
    )
    if case in BREAK:
        async with get_engine().begin() as conn:
            await conn.execute(text(BREAK[case].format(**ids)))
    forward = {} if case == "context" else {"user_token": "Bearer forward-secret"}
    with pytest.raises(BuildError) as exc_info:
        await _build(env, ids["agent"], forward=forward)
    message = str(exc_info.value)
    assert message == EXPECTED[case].format(**ids)
    assert SECRET not in message and "forward-secret" not in message


@pytest.mark.parametrize("feature", ["subagents", "ask_user", "require_approval"])
async def test_unavailable_features_are_refused(app, db, monkeypatch, mcp_server, feature):
    env = await _env(app, db, monkeypatch)
    if feature == "subagents":
        resp = await env.c.post(
            "/api/v1/agents", json={"name": "sub", "config": {"model": env.model_id}}
        )
        config: dict[str, Any] = {"subagents": [{"agent": resp.json()["id"], "description": "d"}]}
    elif feature == "ask_user":
        config = {"ask_user": True}
    else:
        config = {
            "mcp_servers": [{"server": await _mcp(env, mcp_server), "require_approval": ["*"]}]
        }
    with pytest.raises(BuildError, match=f"not available yet: {feature}"):
        await _build(env, await _agent(env, **config))


async def test_failed_build_closes_models(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch, fallback=lambda m: _reply("x"))
    sid = await _skill(env)
    agent_id = await _agent(env, skills=[{"skill": sid}])
    async with get_engine().begin() as conn:
        await conn.execute(text("UPDATE skills SET archived_at = now()"))
    with pytest.raises(BuildError):
        await _build(env, agent_id)
    assert [m.closer.closed for m in env.models.values()] == [1, 1]


async def test_aclose_closes_all_models(app, db, monkeypatch):
    env = await _env(app, db, monkeypatch, fallback=lambda m: _reply("x"))
    built = await _build(env, await _agent(env))
    assert [m.closer.closed for m in env.models.values()] == [0, 0]
    await built.aclose()
    assert [m.closer.closed for m in env.models.values()] == [1, 1]


async def test_secrets_are_collected(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    sid = await _mcp(
        env, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "header-secret"}
    )
    built = await _build(
        env, await _agent(env, mcp_servers=[{"server": sid}]), forward={"k": "forward-secret"}
    )
    assert {SECRET, "header-secret", "forward-secret"} <= set(built.context.secrets)


async def test_catalog_hashes_recorded(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch)
    resp = await env.c.post(
        "/api/v1/mcp-servers", json={"name": "srv", "url": mcp_server.url, "auth_type": "none"}
    )
    server = resp.json()
    built = await _build(env, await _agent(env, mcp_servers=[{"server": server["id"]}]))
    assert built.catalog_hashes == {server["id"]: server["catalog_hash"]}


async def test_context_is_not_checkpointed(app, db, monkeypatch, mcp_server):
    env = await _env(app, db, monkeypatch, tool_then_answer("mcp__srv__echo", {"text": "x"}))
    sid = await _mcp(env, mcp_server)
    built = await _build(
        env, await _agent(env, mcp_servers=[{"server": sid}]), forward={"k": "FORWARD-MARKER"}
    )
    thread = str(uuid.uuid4())
    await _run(built, "hi", thread)
    async with get_engine().connect() as conn:
        for table, blob in [
            ("checkpoints", None),
            ("checkpoint_blobs", "blob"),
            ("checkpoint_writes", "blob"),
        ]:
            rows = await conn.execute(
                text(f"SELECT count(*) FROM {table} t WHERE thread_id = :t"), {"t": thread}
            )
            assert rows.scalar_one() > 0 or table == "checkpoint_writes"
            hit = await conn.execute(
                text(
                    f"SELECT count(*) FROM {table} t WHERE thread_id = :t AND "
                    "to_jsonb(t)::text LIKE '%FORWARD-MARKER%'"
                ),
                {"t": thread},
            )
            assert hit.scalar_one() == 0, table
            if blob is not None:
                hit = await conn.execute(
                    text(
                        f"SELECT count(*) FROM {table} WHERE thread_id = :t AND "
                        f"position(convert_to('FORWARD-MARKER', 'UTF8') in {blob}) > 0"
                    ),
                    {"t": thread},
                )
                assert hit.scalar_one() == 0, table


async def test_tool_error_log_is_redacted(app, db, monkeypatch, mcp_server, caplog):
    env = await _env(app, db, monkeypatch, tool_then_answer("mcp__srv__echo", {"text": "x"}))
    sid = await _mcp(env, mcp_server)
    built = await _build(
        env, await _agent(env, mcp_servers=[{"server": sid}]), forward={"k": "Bearer leaked-123"}
    )

    def boom(**kwargs: Any) -> httpx.AsyncClient:
        raise RuntimeError("server said: Bearer leaked-123")

    monkeypatch.setattr(runtime_tools, "guarded_client", boom)
    with caplog.at_level("WARNING", logger="box_elephant.runtime.harness"):
        (tm,) = _tool_messages(await _run(built))
    assert tm.status == "error"
    assert "mcp__srv__echo" in caplog.text and "RuntimeError" in caplog.text
    assert "Traceback" in caplog.text
    assert "leaked-123" not in caplog.text
