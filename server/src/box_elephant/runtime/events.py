"""Run event stream: one Redis Stream per run, written by the worker, read by the run API as SSE."""

import dataclasses
import json
import logging
import math
import re
import uuid
from collections.abc import AsyncGenerator, Mapping
from dataclasses import dataclass
from typing import Any

from langgraph.types import Interrupt
from pydantic import BaseModel
from redis.exceptions import RedisError

from box_elephant.redis import get_blocking_redis, get_redis
from box_elephant.settings import get_settings

logger = logging.getLogger(__name__)

EVENT_ID = re.compile(r"^\d{1,20}-\d{1,20}$")
MAX_EVENT_BYTES = 4 * 1024 * 1024
READ_BLOCK_MS = 15_000


@dataclass(frozen=True)
class StoredEvent:
    id: str
    event: str
    data: str


class StreamUnavailable(Exception):
    pass


def stream_key(run_id: uuid.UUID) -> str:
    return f"be:run:{run_id}:events"


def jsonable(
    obj: Any,
    *,
    interrupt_paths: Mapping[str, list[str]] | None = None,
    root: str | None = None,
) -> Any:
    """JSON- and JSONB-safe. With `interrupt_paths` and `root`, an `Interrupt` also carries
    the agent path it was raised from (`[root]` when unknown)."""

    def rec(o: Any) -> Any:
        return jsonable(o, interrupt_paths=interrupt_paths, root=root)

    if isinstance(obj, BaseModel):
        return obj.model_dump(mode="json")  # NaN and infinities already become None
    if isinstance(obj, Interrupt):
        out = {"id": obj.id, "value": rec(obj.value)}
        if obj.response_schema:
            out["response_schema"] = rec(obj.response_schema)
        if interrupt_paths is not None and root is not None:
            out["agent_path"] = list(interrupt_paths.get(obj.id, [root]))
        return out
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: rec(getattr(obj, f.name)) for f in dataclasses.fields(obj)}
    if isinstance(obj, dict):
        return {str(k): rec(v) for k, v in obj.items()}
    if isinstance(obj, list | tuple | set | frozenset):
        return [rec(v) for v in obj]
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    if obj is None or isinstance(obj, str | int | float | bool):
        return obj
    return str(obj)


def event_name(mode: str, ns: tuple[str, ...]) -> str:
    return "|".join((mode, *ns))


class EventWriter:
    def __init__(self, run_id: uuid.UUID) -> None:
        self._key = stream_key(run_id)
        self._run_id = run_id
        self._logged = False

    def _failed(self, exc: Exception) -> None:
        if not self._logged:
            self._logged = True
            logger.warning("run event stream write failed: %s", type(exc).__name__)

    async def write(
        self,
        event: str,
        data: Any,
        *,
        interrupt_paths: Mapping[str, list[str]] | None = None,
        root: str | None = None,
    ) -> None:
        out = jsonable(data, interrupt_paths=interrupt_paths, root=root)
        payload = json.dumps(out, ensure_ascii=False, separators=(",", ":"))
        if len(payload.encode()) > MAX_EVENT_BYTES:
            logger.warning("dropping oversized %s event for run %s", event, self._run_id)
            return
        try:
            # ponytail: one Redis round trip per event (per token); pipeline to batch writes.
            await get_redis().xadd(
                self._key,
                {"event": event, "data": payload},
                maxlen=get_settings().stream_maxlen,
                approximate=True,
            )
        except (RedisError, OSError) as exc:
            self._failed(exc)

    async def close(self, status: str, error: dict[str, str] | None = None) -> None:
        if error is not None:
            await self.write(
                "error", {"error": error.get("error"), "message": error.get("message")}
            )
        await self.write("end", {"run_id": str(self._run_id), "status": status})
        try:
            await get_redis().expire(self._key, get_settings().stream_ttl_seconds)
        except (RedisError, OSError) as exc:
            self._failed(exc)


async def write_end(run_id: uuid.UUID, status: str, error: dict[str, str] | None = None) -> None:
    await EventWriter(run_id).close(status, error)


async def read_events(run_id: uuid.UUID, last_id: str | None) -> AsyncGenerator[StoredEvent | None]:
    key, last = stream_key(run_id), last_id or "0-0"
    while True:
        try:
            resp: Any = await get_blocking_redis().xread(
                {key: last}, block=READ_BLOCK_MS, count=100
            )
        except (RedisError, OSError) as exc:
            raise StreamUnavailable(type(exc).__name__) from exc
        if not resp:
            yield None
            continue
        for _, entries in resp:
            for raw_id, fields in entries:
                last = raw_id.decode()
                yield StoredEvent(last, fields[b"event"].decode(), fields[b"data"].decode())


def sse(event: StoredEvent) -> bytes:
    return f"id: {event.id}\nevent: {event.event}\ndata: {event.data}\n\n".encode()


def sse_comment(text: str) -> bytes:
    return f": {text}\n\n".encode()
