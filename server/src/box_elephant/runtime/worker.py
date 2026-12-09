"""Worker: claims runs from the queue, executes them, heartbeats, honours cancels and sweeps
runs whose worker died. Recovery resumes from the run's last checkpoint."""

import asyncio
import json
import logging
import os
import secrets
import socket
import time
import traceback
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, cast

from langchain_core.runnables import RunnableConfig
from langgraph.types import Command, PregelTask, StreamMode
from redis.exceptions import RedisError

from box_elephant.crypto import SecretDecryptError, decrypt_secret, redact
from box_elephant.db import get_sessionmaker
from box_elephant.redis import get_blocking_redis
from box_elephant.runtime import queue
from box_elephant.runtime.checkpoint import get_checkpointer
from box_elephant.runtime.events import EventWriter, event_name, jsonable, write_end
from box_elephant.runtime.harness import BuildError, BuiltAgent, build_agent
from box_elephant.runtime.queue import CANCEL_CHANNEL, WAKE_KEY, ClaimedRun
from box_elephant.settings import get_settings

logger = logging.getLogger(__name__)

ERROR_MAX = 2000
_LOST = {"error": "WorkerLost", "message": "worker lost; max attempts exceeded"}
_MODES: dict[str, StreamMode] = {
    "values": "values",
    "updates": "updates",
    "messages-tuple": "messages",
    "custom": "custom",
}


def _usage(run: ClaimedRun, built: BuiltAgent | None) -> dict[str, int]:
    keys = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens")
    usage = {k: run.usage.get(k, 0) for k in keys}
    if built is not None:
        for u in built.context.usage.usage_metadata.values():
            details = u.get("input_token_details", {})
            usage["input_tokens"] += u["input_tokens"]
            usage["output_tokens"] += u["output_tokens"]
            usage["cache_read_tokens"] += details.get("cache_read", 0)
            usage["cache_write_tokens"] += details.get("cache_creation", 0)
    return usage


def pending_interrupts(
    tasks: Sequence[PregelTask], paths: Mapping[str, list[str]], root: str
) -> list[dict[str, Any]]:
    return [
        {
            "id": i.id,
            "value": jsonable(i.value),
            "response_schema": jsonable(i.response_schema),
            "task_id": t.id,
            "agent_path": list(paths.get(i.id, [root])),
        }
        for t in tasks
        for i in t.interrupts
    ]


def _config(run: ClaimedRun) -> RunnableConfig:
    return {"configurable": {"thread_id": str(run.thread_id)}}


async def _build(run: ClaimedRun, forward: dict[str, str]) -> BuiltAgent:
    checkpointer = await get_checkpointer()
    async with get_sessionmaker()() as db:
        return await build_agent(
            db,
            queue.worker_scope(run),
            run.agent_id,
            run.agent_version,
            run_id=run.id,
            forward=forward,
            usage_base=run.usage.get("input_tokens", 0) + run.usage.get("output_tokens", 0),
            checkpointer=checkpointer,
        )


async def _stream(run: ClaimedRun, built: BuiltAgent, writer: EventWriter) -> None:
    # The usage callback is already attached inside the graph (build_agent).
    config: RunnableConfig = {**_config(run), "metadata": {"be_run_id": str(run.id)}}
    graph = built.graph
    state = await graph.aget_state(config)
    input_: Any = run.kwargs["input"]
    retry = (state.metadata or {}).get("be_run_id") == str(run.id)
    resume = (run.kwargs.get("command") or {}).get("resume")
    if resume:
        # Not judged by be_run_id: a partial resume writes no new top-level checkpoint. Only
        # answers to interrupts still pending go in, on first attempts and retries alike.
        pending = {i.id for t in state.tasks for i in t.interrupts}
        answers = {k: v for k, v in resume.items() if k in pending}
        if answers:
            input_ = Command(resume=answers)
        elif state.next:
            input_ = None  # an earlier attempt handed the answers over; carry on
        else:
            return
    elif retry:
        if not state.next:
            return  # an earlier attempt finished the graph; only recording it was lost
        input_ = None  # resume from the checkpoint
    if retry and "values" in run.stream_modes:
        await writer.write("values", state.values)
    root: dict[str, Any] = {
        "interrupt_paths": built.context.interrupt_paths,
        "root": graph.name or "",
    }
    async for item in graph.astream(
        input_,
        config,
        context=built.context,
        stream_mode=[_MODES[m] for m in run.stream_modes],
        subgraphs=True,
        durability="async",
    ):
        ns, mode, chunk = cast(tuple[tuple[str, ...], str, Any], item)  # subgraphs=True shape
        if ns and not run.stream_subgraphs:
            continue
        await writer.write(event_name(mode, ns), chunk, **({} if ns else root))


async def _settle(
    run: ClaimedRun,
    built: BuiltAgent | None,
    writer: EventWriter,
    status: str | None,
    error: dict[str, str] | None,
    release: bool,
) -> None:
    if built is not None:
        try:
            await built.aclose()
        except Exception:
            logger.exception("closing the model of run %s failed", run.id)
    interrupts = None
    if built is not None and status is not None and not release:
        try:
            state = await built.graph.aget_state(_config(run))
        except Exception as exc:
            if status == "success":
                raise  # left running: the sweep retries it, without re-running any tool
            why = type(exc).__name__
            logger.warning("could not read the interrupts of run %s: %s", run.id, why)
        else:
            context = built.context
            interrupts = pending_interrupts(
                state.tasks, context.interrupt_paths, built.graph.name or ""
            )
            if status == "success" and interrupts:
                status = "interrupted"
    # ponytail: a `lost` attempt's tokens go unrecorded (no ownership left to write with);
    # per-call llm spans (phase 2) fix that.
    if release:
        await queue.release(run, usage=_usage(run, built))
    elif status is not None and await queue.finish(
        run,
        status,
        error=None if error is None else error["message"],
        usage=_usage(run, built),
        catalog_hashes={} if built is None else built.catalog_hashes,
        interrupts=interrupts,
    ):
        await writer.close(status, error)


async def execute(run: ClaimedRun, reason: Callable[[], str | None]) -> None:
    """`reason()` says why the task was cancelled: cancel, shutdown or lost."""
    writer = EventWriter(run.id)
    built: BuiltAgent | None = None
    forward: dict[str, str] = {}
    status: str | None = "success"
    error: dict[str, str] | None = None
    release = False
    deadline: asyncio.Timeout | None = None
    try:
        await writer.write("metadata", {"run_id": str(run.id), "attempt": run.attempts})
        try:
            if run.context_enc:
                forward = json.loads(decrypt_secret(run.context_enc))
            built = await _build(run, forward)
        except (SecretDecryptError, BuildError) as exc:
            status, error = "error", {"error": type(exc).__name__, "message": str(exc)}
            shown = str(exc) if isinstance(exc, BuildError) else type(exc).__name__
            logger.warning("run %s could not be built: %s", run.id, shown)
        else:
            elapsed = (datetime.now(UTC) - run.started_at).total_seconds()
            async with asyncio.timeout(get_settings().run_timeout_seconds - elapsed) as deadline:
                await _stream(run, built, writer)
    except asyncio.CancelledError:
        why = reason()
        status = "cancelled" if why == "cancel" else None
        release = why == "shutdown"
        if why not in ("cancel", "shutdown", "lost"):
            raise
    except Exception as exc:
        if isinstance(exc, TimeoutError) and deadline is not None and deadline.expired():
            status = "timeout"
        else:
            secrets_ = built.context.secrets if built is not None else list(forward.values())
            message = redact(f"{type(exc).__name__}: {exc}", *secrets_)[:ERROR_MAX]
            trace = redact("".join(traceback.format_exception(exc)), *secrets_)
            logger.warning("run %s failed\n%s", run.id, trace)
            status, error = "error", {"error": type(exc).__name__, "message": message}
    finally:
        # ponytail: a second cancel makes execute stop waiting for the shielded settle, which
        # still runs to completion on its own; stop() can return before it (now including a
        # graph-state read). Track settles in the worker if shutdown must wait for them.
        await asyncio.shield(_settle(run, built, writer, status, error, release))


class Worker:
    def __init__(self) -> None:
        self.worker_id = f"{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        # Keyed by task, not run id: a re-claimed run has a new task next to the fenced one.
        self._attempts: dict[asyncio.Task[None], int] = {}
        self._reasons: dict[asyncio.Task[None], str] = {}
        self._loops: list[asyncio.Task[None]] = []
        self._slot = asyncio.Event()
        self._stopped = asyncio.Event()

    async def run(self) -> None:
        if self._stopped.is_set():
            return
        self._loops = [
            asyncio.create_task(c)
            for c in (self._claim(), self._heartbeat(), self._listen(), self._sweep())
        ]
        try:
            await self._stopped.wait()
        finally:
            for t in self._loops:
                t.cancel()
            await asyncio.gather(*self._loops, return_exceptions=True)

    async def stop(self) -> None:
        self._stopped.set()
        for t in self._loops:
            t.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        for task in list(self._tasks.values()):
            self._cancel(task, "shutdown")
        await asyncio.gather(*self._tasks.values(), return_exceptions=True)

    def _cancel(self, task: asyncio.Task[None], why: str) -> None:
        if task in self._reasons:
            return  # the first reason wins
        self._reasons[task] = why
        task.cancel()

    def _start(self, run: ClaimedRun) -> None:
        old = self._tasks.get(run.id)
        if old is not None:  # our own earlier attempt went stale and was swept; it is fenced
            self._cancel(old, "lost")
        task = asyncio.create_task(self._execute(run))
        self._tasks[run.id] = task
        self._attempts[task] = run.attempts
        task.add_done_callback(lambda t: self._done(run.id, t))

    def _done(self, run_id: uuid.UUID, task: asyncio.Task[None]) -> None:
        if self._tasks.get(run_id) is task:
            del self._tasks[run_id]
        self._attempts.pop(task, None)
        self._reasons.pop(task, None)
        self._slot.set()

    async def _execute(self, run: ClaimedRun) -> None:
        task = asyncio.current_task()
        assert task is not None
        try:
            await execute(run, lambda: self._reasons.get(task))
        except Exception:
            logger.exception("run %s could not be settled", run.id)

    async def _claim(self) -> None:
        while True:
            settings = get_settings()
            if len(self._tasks) >= settings.worker_concurrency:
                self._slot.clear()
                await self._slot.wait()
                continue
            try:
                run = await queue.claim(self.worker_id)
            except Exception:
                logger.exception("claiming a run failed")
                await asyncio.sleep(settings.poll_interval_seconds)
                continue
            if run is not None:
                self._start(run)
                continue
            try:
                await get_blocking_redis().blpop([WAKE_KEY], timeout=settings.poll_interval_seconds)
            except (RedisError, OSError):
                await asyncio.sleep(settings.poll_interval_seconds)

    async def _heartbeat(self) -> None:
        last_ok = time.monotonic()
        while True:
            settings = get_settings()
            await asyncio.sleep(settings.heartbeat_interval_seconds)
            local = list(self._tasks.items())  # taken before the query: later claims not judged
            try:
                owned = await queue.heartbeat(
                    self.worker_id, [(run_id, self._attempts[t]) for run_id, t in local]
                )
            except Exception:
                logger.exception("heartbeat failed")
                # Stop before a sweep can hand our runs to another worker.
                margin = settings.heartbeat_timeout_seconds - settings.heartbeat_interval_seconds
                if time.monotonic() - last_ok > margin:
                    for task in list(self._tasks.values()):
                        self._cancel(task, "lost")
                continue
            last_ok = time.monotonic()
            for run_id, task in local:
                if run_id not in owned:
                    self._cancel(task, "lost")
                elif owned[run_id]:
                    self._cancel(task, "cancel")

    async def _listen(self) -> None:
        while True:
            poll = get_settings().poll_interval_seconds
            try:
                async with get_blocking_redis().pubsub() as pubsub:
                    await pubsub.subscribe(CANCEL_CHANNEL)
                    while True:
                        msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=poll)
                        if msg is not None:
                            try:
                                run_id = uuid.UUID(msg["data"].decode())
                            except ValueError:
                                continue
                            if (task := self._tasks.get(run_id)) is not None:
                                self._cancel(task, "cancel")
            except (RedisError, OSError):
                await asyncio.sleep(poll)

    async def _sweep(self) -> None:
        while True:
            await asyncio.sleep(get_settings().sweep_interval_seconds)
            try:
                for run_id, status in await queue.sweep():
                    if status == "error":
                        await write_end(run_id, "error", _LOST)
                    elif status == "cancelled":
                        await write_end(run_id, "cancelled")
            except Exception:
                logger.exception("sweeping lost runs failed")
