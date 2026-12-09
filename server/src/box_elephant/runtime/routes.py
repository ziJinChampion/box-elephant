"""Run API: the subset of the LangGraph Server wire format (langgraph-sdk) this server
implements, under /api/lg. Request fields whose meaning is not implemented are rejected."""

import json
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import aclosing, suppress
from importlib.metadata import version
from typing import Annotated, Any

import anyio
from fastapi import APIRouter, Depends, Header, Query, Response
from fastapi.responses import StreamingResponse
from langgraph.checkpoint.base import CheckpointTuple
from sqlalchemy import Select, select
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.agents.models import Agent, AgentVersion
from box_elephant.db import SessionDep, get_sessionmaker
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.runtime import queue
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.events import (
    EVENT_ID,
    StreamUnavailable,
    jsonable,
    read_events,
    sse,
    sse_comment,
    write_end,
)
from box_elephant.runtime.models import Run
from box_elephant.runtime.schemas import (
    AssistantOut,
    AssistantSearch,
    CheckpointRef,
    RunCreate,
    RunOut,
    RunSummary,
    ThreadCreate,
    ThreadOut,
    ThreadSearch,
    ThreadStateOut,
    ThreadSummary,
    by_task,
)
from box_elephant.tenancy.scope import Scope, project_scope, scoped

router = APIRouter()
ScopeDep = Annotated[Scope, Depends(project_scope)]

MAX_METADATA_BYTES = 16 * 1024
MAX_INT4 = 2**31 - 1
MAX_MESSAGES = 100
MAX_CONTEXT_KEYS = 50
MAX_CONTEXT_VALUE = 8192
CONTEXT_KEY = re.compile(r"[a-zA-Z0-9_.-]{1,100}")
STREAM_MODES = ("values", "updates", "messages-tuple", "custom")
# Forwarded whatever modes the client asked for.
_ALWAYS = {"metadata", "error", "end"}
# Rejected when given with a non-empty value; `None` means any non-empty value.
_UNSUPPORTED_RUN_FIELDS: dict[str, str | None] = {
    "checkpoint": None,
    "checkpoint_id": None,
    "interrupt_before": None,
    "interrupt_after": None,
    "webhook": None,
    "after_seconds": None,
    "on_completion": None,
    "if_not_exists": "create",
    "durability": "exit",
}


def _check_metadata(metadata: dict[str, Any] | None) -> dict[str, Any]:
    metadata = metadata or {}
    if len(json.dumps(metadata).encode()) > MAX_METADATA_BYTES:
        raise Invalid("metadata is too large")
    return metadata


# --- info and assistants ---


@router.get("/api/lg/info")
async def info(_: ScopeDep) -> dict[str, Any]:
    return {
        "version": version("box-elephant"),
        "flags": {"assistants": True, "crons": False, "langsmith": False},
    }


def _assistants(scope: Scope) -> Select[Agent]:
    return scoped(Agent, scope).where(Agent.archived_at.is_(None), Agent.kind == "hosted")


async def _assistant(db: AsyncSession, scope: Scope, assistant_id: str) -> Agent:
    """A UUID is an agent id, anything else a name: the scoped, live, hosted agent only."""
    try:
        cond = Agent.id == uuid.UUID(assistant_id)
    except ValueError:
        cond = Agent.name == assistant_id
    agent = (await db.execute(_assistants(scope).where(cond))).scalar_one_or_none()
    if agent is None:
        raise NotFound("assistant not found")
    return agent


@router.get("/api/lg/assistants/{assistant_id}")
async def get_assistant(assistant_id: str, db: SessionDep, scope: ScopeDep) -> AssistantOut:
    return AssistantOut.of(await _assistant(db, scope, assistant_id))


@router.post("/api/lg/assistants/search")
async def search_assistants(
    body: AssistantSearch, db: SessionDep, scope: ScopeDep
) -> list[AssistantOut]:
    if body.metadata:
        return []  # agents carry no metadata
    stmt = _assistants(scope)
    if body.graph_id is not None:
        stmt = stmt.where(Agent.name == body.graph_id)
    if body.name is not None:
        stmt = stmt.where(Agent.name.contains(body.name, autoescape=True))
    stmt = stmt.order_by(Agent.created_at, Agent.id).limit(body.limit).offset(body.offset)
    return [AssistantOut.of(a) for a in (await db.execute(stmt)).scalars()]


# --- threads ---


@router.post("/api/lg/threads")
async def create_thread(body: ThreadCreate, db: SessionDep, scope: ScopeDep) -> ThreadOut:
    for name in body.model_extra or {}:
        raise Invalid(f"unsupported field: {name}")
    metadata = _check_metadata(body.metadata)
    return ThreadOut.of(await queue.create_thread(db, scope, metadata))


async def _checkpoint(thread_id: uuid.UUID) -> CheckpointTuple | None:
    saver = await get_checkpointer()
    return await saver.aget_tuple({"configurable": {"thread_id": str(thread_id)}})


def _values(saved: CheckpointTuple) -> dict[str, Any]:
    channels = saved.checkpoint["channel_values"]
    return {"messages": jsonable(channels["messages"])} if "messages" in channels else {}


@router.get("/api/lg/threads/{thread_id}")
async def get_thread(thread_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> ThreadOut:
    thread = await queue.get_thread(db, scope, thread_id)
    saved = await _checkpoint(thread.id)
    return ThreadOut.of(thread, None if saved is None else _values(saved))


@router.post("/api/lg/threads/search")
async def search_threads(body: ThreadSearch, db: SessionDep, scope: ScopeDep) -> list[ThreadOut]:
    for name, value in (body.model_extra or {}).items():
        if value:  # the SDK sends ids/values/sort_by/sort_order/select/extract only when set
            raise Invalid(f"unsupported field: {name}")
    threads = await queue.list_threads(
        db,
        scope,
        limit=body.limit,
        offset=body.offset,
        status=body.status,
        metadata=body.metadata,
    )
    return [ThreadOut.of(t) for t in threads]


@router.get("/api/lg/threads/{thread_id}/state")
async def get_thread_state(thread_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> ThreadStateOut:
    thread = await queue.get_thread(db, scope, thread_id)
    saved = await _checkpoint(thread.id)
    tasks = [
        {
            "id": task_id,
            "name": "tools",
            "error": None,
            "interrupts": interrupts,
            "checkpoint": None,
            "state": None,
            "result": None,
        }
        for task_id, interrupts in by_task(thread.interrupts).items()
    ]
    return ThreadStateOut(
        values={} if saved is None else _values(saved),
        next=["tools"] * len(tasks),
        tasks=tasks,
        interrupts=thread.interrupts,
        metadata={} if saved is None else jsonable(saved.metadata),
        created_at=None if saved is None else saved.checkpoint["ts"],
        checkpoint=CheckpointRef(
            thread_id=thread.id,
            checkpoint_id=None if saved is None else saved.checkpoint["id"],
        ),
    )


@router.get("/api/v1/threads")
async def list_threads(
    db: SessionDep,
    scope: ScopeDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[ThreadSummary]:
    threads = await queue.list_threads(db, scope, limit=limit, offset=offset)
    return [ThreadSummary.model_validate(t) for t in threads]


# --- runs ---


def _check_input(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != {"messages"}:
        raise Invalid("input must be an object with only a messages key")
    messages = value["messages"]
    if not isinstance(messages, list) or not 1 <= len(messages) <= MAX_MESSAGES:
        raise Invalid(f"input.messages must be a list of 1 to {MAX_MESSAGES} messages")
    return value


def _check_command(value: Any) -> dict[str, Any]:
    """Shape only: the answers are checked against the thread's interrupts under its lock."""
    if not isinstance(value, dict):
        raise Invalid("command must be an object")
    for key in value.keys() - {"resume"}:
        raise Invalid(f"unsupported field: command.{key}")
    if "resume" not in value:
        raise Invalid("command.resume is required")
    return value


def _requested_version(config: dict[str, Any] | None) -> int | None:
    config = config or {}
    for key in config.keys() - {"configurable"}:
        raise Invalid(f"unsupported field: config.{key}")
    configurable = config.get("configurable") or {}
    if not isinstance(configurable, dict):
        raise Invalid("config.configurable must be an object")
    for key in configurable.keys() - {"agent_version"}:
        raise Invalid(f"unsupported field: config.configurable.{key}")
    v = configurable.get("agent_version")
    if v is not None and (type(v) is not int or not 1 <= v <= MAX_INT4):
        raise Invalid("config.configurable.agent_version must be an integer >= 1")
    return v


def _check_context(context: dict[str, str] | None) -> dict[str, str]:
    context = context or {}
    if len(context) > MAX_CONTEXT_KEYS:
        raise Invalid(f"context has more than {MAX_CONTEXT_KEYS} keys")
    for key, value in context.items():
        if not CONTEXT_KEY.fullmatch(key):
            raise Invalid("invalid context key")
        if len(value) > MAX_CONTEXT_VALUE:
            raise Invalid(f"context value too long: {key}")
    return context


def _stream_modes(stream_mode: str | list[str]) -> list[str]:
    modes = [stream_mode] if isinstance(stream_mode, str) else stream_mode
    for mode in modes:
        if mode not in STREAM_MODES:
            raise Invalid(f"unsupported stream_mode: {mode}")
    return list(dict.fromkeys(modes)) or ["values"]


async def _run_spec(db: AsyncSession, scope: Scope, body: RunCreate) -> queue.RunSpec:
    extra = body.model_extra or {}
    for name, rejected in _UNSUPPORTED_RUN_FIELDS.items():
        value = extra.get(name)
        if value and (rejected is None or value == rejected):
            raise Invalid(f"unsupported field: {name}")
    if (body.input is None) == (body.command is None):
        raise Invalid("provide exactly one of input and command")
    command = None if body.command is None else _check_command(body.command)
    input_ = None if command is not None else _check_input(body.input)
    requested = _requested_version(body.config)
    context = _check_context(body.context)
    stream_modes = _stream_modes(body.stream_mode)
    metadata = _check_metadata(body.metadata)

    agent = await _assistant(db, scope, body.assistant_id)
    # A resume without a version runs on the one the thread paused at (set under its lock).
    agent_version = requested if requested is not None or command else agent.current_version
    if agent_version is not None:
        found = await db.execute(
            select(AgentVersion.id).where(
                AgentVersion.agent_id == agent.id, AgentVersion.version == agent_version
            )
        )
        if found.first() is None:
            raise Invalid("agent version not found")
    return queue.RunSpec(
        agent_id=agent.id,
        agent_version=agent_version,
        input=input_,
        command=command,
        context=context,
        stream_modes=stream_modes,
        stream_subgraphs=body.stream_subgraphs,
        multitask_strategy=body.multitask_strategy,
        metadata=metadata,
    )


async def _create_run(thread_id: uuid.UUID, body: RunCreate, db: AsyncSession, scope: Scope) -> Run:
    return await queue.create_run(db, scope, thread_id, await _run_spec(db, scope, body))


@router.post("/api/lg/threads/{thread_id}/runs")
async def create_run(
    thread_id: uuid.UUID, body: RunCreate, db: SessionDep, scope: ScopeDep
) -> RunOut:
    return RunOut.of(await _create_run(thread_id, body, db, scope))


@router.post("/api/lg/threads/{thread_id}/runs/stream")
async def create_run_stream(
    thread_id: uuid.UUID, body: RunCreate, db: SessionDep, scope: ScopeDep
) -> StreamingResponse:
    run = await _create_run(thread_id, body, db, scope)
    return _stream_response(scope, run, None, None, cancel=body.on_disconnect == "cancel")


@router.get("/api/lg/threads/{thread_id}/runs")
async def list_thread_runs(
    thread_id: uuid.UUID,
    db: SessionDep,
    scope: ScopeDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
    offset: Annotated[int, Query(ge=0)] = 0,
    status: str | None = None,
) -> list[RunOut]:
    thread = await queue.get_thread(db, scope, thread_id)
    runs = await queue.list_runs(
        db, scope, thread_id=thread.id, limit=limit, offset=offset, status=status
    )
    return [RunOut.of(r) for r in runs]


@router.get("/api/lg/threads/{thread_id}/runs/{run_id}")
async def get_run(
    thread_id: uuid.UUID, run_id: uuid.UUID, db: SessionDep, scope: ScopeDep
) -> RunOut:
    return RunOut.of(await queue.get_run(db, scope, thread_id, run_id))


@router.get("/api/lg/threads/{thread_id}/runs/{run_id}/stream")
async def join_run_stream(
    thread_id: uuid.UUID,
    run_id: uuid.UUID,
    db: SessionDep,
    scope: ScopeDep,
    last_event_id: Annotated[str | None, Header()] = None,
    stream_mode: Annotated[list[str] | None, Query()] = None,
    cancel_on_disconnect: bool = False,
) -> StreamingResponse:
    run = await queue.get_run(db, scope, thread_id, run_id)
    if last_event_id is not None and not EVENT_ID.fullmatch(last_event_id):
        raise Invalid("invalid Last-Event-ID")
    # The SDK sends `stream_mode=` (empty) when the caller gives none.
    modes = [m for m in stream_mode or [] if m]
    for mode in modes:
        if mode not in run.stream_modes:
            raise Invalid(f"stream_mode not requested by the run: {mode}")
    return _stream_response(scope, run, modes, last_event_id, cancel=cancel_on_disconnect)


async def _cancel(db: AsyncSession, scope: Scope, thread_id: uuid.UUID, run_id: uuid.UUID) -> None:
    run = await queue.request_cancel(db, scope, thread_id, run_id)
    if run.status == "cancelled":
        # Never claimed, so no worker will end its stream; release clients already attached.
        await write_end(run.id, "cancelled")


@router.post("/api/lg/threads/{thread_id}/runs/{run_id}/cancel", status_code=204)
async def cancel_run(
    thread_id: uuid.UUID,
    run_id: uuid.UUID,
    db: SessionDep,
    scope: ScopeDep,
    wait: bool = False,
    action: str = "interrupt",
) -> Response:
    if wait:
        raise Invalid("wait is not supported")
    if action != "interrupt":
        raise Invalid(f"unsupported action: {action}")
    await _cancel(db, scope, thread_id, run_id)
    return Response(status_code=204)


@router.get("/api/v1/runs")
async def list_runs(
    db: SessionDep,
    scope: ScopeDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    status: str | None = None,
    thread_id: uuid.UUID | None = None,
) -> list[RunSummary]:
    runs = await queue.list_runs(
        db, scope, thread_id=thread_id, limit=limit, offset=offset, status=status
    )
    return [RunSummary.model_validate(r) for r in runs]


# --- SSE ---


def _sse_without_id(event: str, data: dict[str, Any]) -> bytes:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n".encode()


def _stream_response(
    scope: Scope,
    run: Run,
    modes: list[str] | None,
    last_id: str | None,
    *,
    cancel: bool,
) -> StreamingResponse:
    path = f"/threads/{run.thread_id}/runs/{run.id}"  # relative to the SDK's base URL
    wanted = {"messages" if m == "messages-tuple" else m for m in modes or run.stream_modes}
    body = _events(scope, run.thread_id, run.id, wanted, last_id, cancel)
    return StreamingResponse(
        body,
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
            "Content-Location": path,
            "Location": f"{path}/stream",
        },
    )


async def _events(
    scope: Scope,
    thread_id: uuid.UUID,
    run_id: uuid.UUID,
    wanted: set[str],
    last_id: str | None,
    cancel_on_disconnect: bool,
) -> AsyncIterator[bytes]:
    """No DB session is held here except the short ones below."""
    done = False
    try:
        async with aclosing(read_events(run_id, last_id)) as stream:
            async for event in stream:
                if event is None:
                    yield sse_comment("heartbeat")
                    async with get_sessionmaker()() as db:
                        status = (await queue.get_run(db, scope, thread_id, run_id)).status
                    if status not in queue.ACTIVE:
                        # The stream expired or Redis lost it; the run is over anyway.
                        done = True
                        yield _sse_without_id("end", {"run_id": str(run_id), "status": status})
                        return
                    continue
                if event.event in _ALWAYS or event.event.split("|")[0] in wanted:
                    yield sse(event)
                if event.event == "end":
                    done = True
                    return
    except StreamUnavailable:
        done = True
        yield _sse_without_id(
            "error", {"error": "StreamUnavailable", "message": "event stream is unavailable"}
        )
    finally:
        if not done and cancel_on_disconnect:
            # The client went away; the response task is being cancelled, so shield the cancel.
            with anyio.CancelScope(shield=True):
                async with get_sessionmaker()() as db:
                    with suppress(Conflict):  # already finished
                        await _cancel(db, scope, thread_id, run_id)
