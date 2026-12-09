"""Thread and run lifecycle. The `runs` table is the queue; Redis only wakes workers and
carries cancel notices, so losing it degrades to polling.

The worker-side functions below are the only data access without a `Scope`. Every worker
write is conditioned on `worker_id = me AND status = 'running' AND attempts = mine`: the
attempt number fences an earlier attempt of the same worker after a sweep and re-claim.

Lock order is always thread row, then run rows.
"""

import json
import logging
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import jsonschema
from redis.exceptions import RedisError
from referencing.exceptions import Unresolvable
from sqlalchemy import ColumnElement, and_, case, exists, func, select, text, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from box_elephant.crypto import encrypt_secret
from box_elephant.db import get_engine
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.redis import get_redis
from box_elephant.runtime.models import Run, Thread
from box_elephant.settings import get_settings
from box_elephant.tenancy.scope import Principal, Scope, scoped

logger = logging.getLogger(__name__)

ACTIVE = ("pending", "running")
WAKE_KEY = "be:wake"
CANCEL_CHANNEL = "be:cancel"
MAX_QUEUED_PER_THREAD = 100

# Thread status once a thread has no active run left, by the status its last run ended with.
_SETTLED = {
    "success": "idle",
    "cancelled": "idle",
    "error": "error",
    "timeout": "error",
    "interrupted": "interrupted",
}
_LOST_ERROR = "worker lost; max attempts exceeded"


@dataclass(frozen=True)
class RunSpec:
    agent_id: uuid.UUID
    agent_version: int | None  # None only for a resume: the version the thread paused at
    input: dict[str, Any] | None
    command: dict[str, Any] | None  # {"resume": {interrupt id: answer}}; None for input
    context: dict[str, str]
    stream_modes: list[str]
    stream_subgraphs: bool
    multitask_strategy: Literal["enqueue", "reject"]
    metadata: dict[str, Any]


@dataclass(frozen=True)
class ClaimedRun:
    id: uuid.UUID
    project_id: uuid.UUID
    org_id: uuid.UUID
    thread_id: uuid.UUID
    agent_id: uuid.UUID
    agent_version: int
    kwargs: dict[str, Any]
    context_enc: str | None
    stream_modes: list[str]
    stream_subgraphs: bool
    attempts: int
    started_at: datetime
    usage: dict[str, int]
    worker_id: str


# --- shared helpers ---


async def _lock_thread(db: AsyncSession | AsyncConnection, thread_id: uuid.UUID) -> None:
    await db.execute(select(Thread.id).where(Thread.id == thread_id).with_for_update())


async def _settle_thread(
    db: AsyncSession | AsyncConnection, thread_id: uuid.UUID, run_status: str
) -> None:
    """Caller holds the thread lock, so the EXISTS below sees every committed run."""
    active = exists().where(Run.thread_id == thread_id, Run.status.in_(ACTIVE))
    pending = func.jsonb_array_length(Thread.interrupts) > 0
    await db.execute(
        update(Thread)
        .where(Thread.id == thread_id)
        .values(status=case((active, "busy"), (pending, "interrupted"), else_=_SETTLED[run_status]))
    )


def _owned(run: "ClaimedRun") -> ColumnElement[bool]:
    return and_(
        Run.id == run.id,
        Run.worker_id == run.worker_id,
        Run.status == "running",
        Run.attempts == run.attempts,
    )


async def wake() -> None:
    try:
        async with get_redis().pipeline(transaction=False) as pipe:
            pipe.lpush(WAKE_KEY, 1)
            pipe.ltrim(WAKE_KEY, 0, 99)
            await pipe.execute()
    except (RedisError, OSError) as exc:
        logger.warning("could not wake workers: %s", type(exc).__name__)


# --- API side (scoped) ---


def validate_resume(interrupts: Sequence[Mapping[str, Any]], resume: object) -> dict[str, Any]:
    """Partial answers are allowed; every answer must fit its interrupt's response schema."""
    if not isinstance(resume, dict) or not resume:
        raise Invalid("resume must be an object keyed by interrupt id")
    schemas = {i["id"]: i.get("response_schema") for i in interrupts}
    for id_, answer in resume.items():
        if id_ not in schemas:
            raise Invalid(f"unknown interrupt id: {id_}")
        schema = schemas[id_]
        try:
            if not isinstance(schema, dict):
                raise jsonschema.SchemaError("interrupt has no response schema")
            # The schema embeds the tool's input schema: it may itself be broken.
            jsonschema.validate(answer, schema)
        except (jsonschema.ValidationError, jsonschema.SchemaError, Unresolvable) as exc:
            first = (str(exc).splitlines() or [""])[0][:200]
            raise Invalid(f"invalid decision for interrupt {id_}: {first}") from None
    return resume


async def create_thread(db: AsyncSession, scope: Scope, metadata: dict[str, Any]) -> Thread:
    thread = Thread(id=uuid.uuid4(), project_id=scope.project_id, meta=metadata)
    db.add(thread)
    await db.flush()
    return thread


async def get_thread(
    db: AsyncSession, scope: Scope, thread_id: uuid.UUID, *, lock: bool = False
) -> Thread:
    stmt = scoped(Thread, scope).where(Thread.id == thread_id)
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    thread = (await db.execute(stmt)).scalar_one_or_none()
    if thread is None:
        raise NotFound("thread not found")
    return thread


async def list_threads(
    db: AsyncSession,
    scope: Scope,
    *,
    limit: int,
    offset: int,
    status: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> Sequence[Thread]:
    stmt = scoped(Thread, scope)
    if status is not None:
        stmt = stmt.where(Thread.status == status)
    if metadata:
        stmt = stmt.where(Thread.meta.contains(metadata))
    stmt = stmt.order_by(Thread.updated_at.desc(), Thread.id).limit(limit).offset(offset)
    return (await db.execute(stmt)).scalars().all()


async def create_run(db: AsyncSession, scope: Scope, thread_id: uuid.UUID, spec: RunSpec) -> Run:
    thread = await get_thread(db, scope, thread_id, lock=True)
    if thread.agent_id is not None and thread.agent_id != spec.agent_id:
        raise Conflict("thread is bound to another agent")
    counts = dict(
        (
            await db.execute(
                select(Run.status, func.count())
                .where(Run.thread_id == thread.id, Run.status.in_(ACTIVE))
                .group_by(Run.status)
            )
        ).all()
    )
    command = None
    version = spec.agent_version
    if spec.command is not None:  # a resume answers the pending interrupts, so never queues
        if counts:
            raise Conflict("thread is busy")
        if thread.status != "interrupted":
            raise Conflict("thread is not interrupted")
        # A newer version may no longer gate the tool a reviewer rejected: resume where it paused.
        paused = {i["agent_version"] for i in thread.interrupts}
        if len(paused) != 1 or version not in (None, *paused):
            shown = ", ".join(map(str, sorted(paused)))
            raise Conflict(f"thread is interrupted at agent version {shown}")
        (version,) = paused
        command = {"resume": validate_resume(thread.interrupts, spec.command["resume"])}
    assert version is not None
    if spec.multitask_strategy == "reject" and counts:
        raise Conflict("thread is busy")
    if counts.get("pending", 0) >= MAX_QUEUED_PER_THREAD:
        raise Conflict("too many queued runs")
    run = Run(
        project_id=scope.project_id,
        thread_id=thread.id,
        agent_id=spec.agent_id,
        agent_version=version,
        kwargs={"input": spec.input, "command": command},
        context_enc=encrypt_secret(json.dumps(spec.context)) if spec.context else None,
        stream_modes=spec.stream_modes,
        stream_subgraphs=spec.stream_subgraphs,
        multitask_strategy=spec.multitask_strategy,
        meta=spec.metadata,
    )
    db.add(run)
    thread.agent_id = spec.agent_id
    thread.status = "busy"
    thread.updated_at = datetime.now(UTC)
    await db.commit()
    await wake()
    return run


async def get_run(db: AsyncSession, scope: Scope, thread_id: uuid.UUID, run_id: uuid.UUID) -> Run:
    thread = await get_thread(db, scope, thread_id)
    stmt = select(Run).where(Run.thread_id == thread.id, Run.id == run_id)
    run = (await db.execute(stmt.execution_options(populate_existing=True))).scalar_one_or_none()
    if run is None:
        raise NotFound("run not found")
    return run


async def list_runs(
    db: AsyncSession,
    scope: Scope,
    *,
    thread_id: uuid.UUID | None,
    limit: int,
    offset: int,
    status: str | None = None,
) -> Sequence[Run]:
    stmt = scoped(Run, scope)
    if thread_id is not None:
        stmt = stmt.where(Run.thread_id == thread_id)
    if status is not None:
        stmt = stmt.where(Run.status == status)
    stmt = stmt.order_by(Run.created_at.desc(), Run.id).limit(limit).offset(offset)
    return (await db.execute(stmt)).scalars().all()


async def request_cancel(
    db: AsyncSession, scope: Scope, thread_id: uuid.UUID, run_id: uuid.UUID
) -> Run:
    thread = await get_thread(db, scope, thread_id, lock=True)
    # Lock the run too (thread → run order): claim() takes only the run lock, so a claim that
    # commits while we wait is seen here as running instead of being overwritten.
    stmt = (
        select(Run)
        .where(Run.thread_id == thread.id, Run.id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    run = (await db.execute(stmt)).scalar_one_or_none()
    if run is None:
        raise NotFound("run not found")
    if run.status == "pending":
        run.status = "cancelled"
        run.context_enc = None
        run.finished_at = datetime.now(UTC)
        await db.flush()
        await _settle_thread(db, thread.id, "cancelled")
        await db.commit()
    elif run.status == "running":
        run.cancel_requested = True
        await db.commit()
        try:
            await get_redis().publish(CANCEL_CHANNEL, str(run.id))
        except (RedisError, OSError) as exc:
            # The worker still sees the flag on its next heartbeat.
            logger.warning("could not publish cancel: %s", type(exc).__name__)
    else:
        raise Conflict("run is not active")
    return run


# --- worker side (unscoped, short transactions) ---


_CLAIM = text(
    """
    WITH next AS (
        SELECT r.id FROM runs r
        WHERE r.status = 'pending'
          AND NOT EXISTS (
              SELECT 1 FROM runs o WHERE o.thread_id = r.thread_id AND o.status = 'running')
          AND NOT EXISTS (
              SELECT 1 FROM runs o
              WHERE o.thread_id = r.thread_id AND o.status = 'pending'
                AND (o.created_at, o.id) < (r.created_at, r.id))
        ORDER BY r.created_at, r.id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    UPDATE runs SET status = 'running', worker_id = :worker_id, heartbeat_at = now(),
        attempts = runs.attempts + 1, started_at = coalesce(runs.started_at, now()),
        updated_at = now()
    FROM next, projects p
    WHERE runs.id = next.id AND p.id = runs.project_id
    RETURNING runs.id, runs.project_id, p.org_id, runs.thread_id, runs.agent_id,
        runs.agent_version, runs.kwargs, runs.context_enc, runs.stream_modes,
        runs.stream_subgraphs, runs.attempts, runs.started_at, runs.usage, runs.worker_id
    """
)


async def claim(worker_id: str) -> ClaimedRun | None:
    try:
        async with get_engine().begin() as conn:
            row = (await conn.execute(_CLAIM, {"worker_id": worker_id})).mappings().first()
    except IntegrityError:
        return None  # another worker started a run on this thread first
    return None if row is None else ClaimedRun(**row)


async def heartbeat(worker_id: str, runs: Sequence[tuple[uuid.UUID, int]]) -> dict[uuid.UUID, bool]:
    """Refreshes only `runs`, (run id, attempt) pairs the worker still executes: a run whose
    task died without settling must go stale and be swept, not be kept alive forever."""
    if not runs:
        return {}
    async with get_engine().begin() as conn:
        rows = await conn.execute(
            update(Run)
            .where(
                Run.worker_id == worker_id,
                Run.status == "running",
                tuple_(Run.id, Run.attempts).in_(runs),
            )
            .values(heartbeat_at=func.now())
            .returning(Run.id, Run.cancel_requested)
        )
        return {run_id: flag for run_id, flag in rows}


async def finish(
    run: ClaimedRun,
    status: str,
    *,
    error: str | None,
    usage: dict[str, int],
    catalog_hashes: dict[str, str],
    interrupts: list[dict[str, Any]] | None = None,
) -> bool:
    """`interrupts` replaces the thread's pending interrupts; `None` leaves them as they are."""
    if status not in _SETTLED:
        raise ValueError(f"not a final run status: {status}")
    async with get_engine().begin() as conn:
        await _lock_thread(conn, run.thread_id)
        result = await conn.execute(
            update(Run)
            .where(_owned(run))
            .values(
                status=status,
                finished_at=func.now(),
                error=error,
                usage=usage,
                catalog_hashes=catalog_hashes,
                context_enc=None,
                worker_id=None,
            )
            .returning(Run.id)
        )
        if result.first() is None:
            return False
        if interrupts is not None:
            old = await conn.scalar(select(Thread.interrupts).where(Thread.id == run.thread_id))
            # An attempt cut short before re-reaching a subagent's pause point does not know
            # that interrupt's path; the one recorded when it was raised stays. Likewise the
            # version that raised an interrupt stays: a resume must run on it.
            raised = {i["id"]: i for i in old or []}
            kept = [
                {
                    **i,
                    "agent_path": raised.get(i["id"], i)["agent_path"],
                    "agent_version": raised.get(i["id"], {}).get(
                        "agent_version", run.agent_version
                    ),
                }
                for i in interrupts
            ]
            await conn.execute(
                update(Thread).where(Thread.id == run.thread_id).values(interrupts=kept)
            )
        await _settle_thread(conn, run.thread_id, status)
    await wake()
    return True


async def release(run: ClaimedRun, *, usage: dict[str, int]) -> bool:
    async with get_engine().begin() as conn:
        result = await conn.execute(
            update(Run)
            .where(_owned(run))
            .values(status="pending", worker_id=None, attempts=Run.attempts - 1, usage=usage)
            .returning(Run.id)
        )
        released = result.first() is not None
    if released:
        await wake()
    return released


async def sweep() -> list[tuple[uuid.UUID, str]]:
    settings = get_settings()
    stale = (Run.status == "running") & (
        Run.heartbeat_at < func.now() - timedelta(seconds=settings.heartbeat_timeout_seconds)
    )
    engine = get_engine()
    async with engine.connect() as conn:
        candidates = (await conn.execute(select(Run.id, Run.thread_id).where(stale))).all()
    swept: list[tuple[uuid.UUID, str]] = []
    # One short transaction per run, each taking the thread lock first like finish() does.
    for run_id, thread_id in candidates:
        async with engine.begin() as conn:
            await _lock_thread(conn, thread_id)
            ended = None
            for status, condition, error in (
                ("cancelled", Run.cancel_requested, None),
                ("error", Run.attempts >= settings.run_max_attempts, _LOST_ERROR),
            ):
                result = await conn.execute(
                    update(Run)
                    .where(Run.id == run_id, stale, condition)
                    .values(
                        status=status,
                        error=error,
                        finished_at=func.now(),
                        context_enc=None,
                        worker_id=None,
                    )
                    .returning(Run.id)
                )
                if result.first() is not None:
                    ended = status
                    break
            if ended is not None:
                await _settle_thread(conn, thread_id, ended)
                swept.append((run_id, ended))
                continue
            requeued = await conn.execute(
                update(Run)
                .where(Run.id == run_id, stale)
                .values(status="pending", worker_id=None)
                .returning(Run.id)
            )
            if requeued.first() is not None:
                swept.append((run_id, "pending"))
    if swept:
        await wake()
    return swept


def worker_scope(run: ClaimedRun) -> Scope:
    return Scope(run.project_id, run.org_id, "member", Principal(None, None))
