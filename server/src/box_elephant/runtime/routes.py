import json
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query

from box_elephant.db import SessionDep
from box_elephant.errors import Invalid
from box_elephant.runtime import queue
from box_elephant.runtime.schemas import ThreadCreate, ThreadOut, ThreadSummary
from box_elephant.tenancy.scope import Scope, project_scope

router = APIRouter()
ScopeDep = Annotated[Scope, Depends(project_scope)]

MAX_METADATA_BYTES = 16 * 1024
# Fields whose meaning (caller-chosen ids, upsert) this server does not implement.
_UNSUPPORTED_THREAD_FIELDS = ("thread_id", "if_exists")


@router.post("/api/lg/threads")
async def create_thread(body: ThreadCreate, db: SessionDep, scope: ScopeDep) -> ThreadOut:
    for name in _UNSUPPORTED_THREAD_FIELDS:
        if name in (body.model_extra or {}):
            raise Invalid(f"unsupported field: {name}")
    metadata = body.metadata or {}
    if len(json.dumps(metadata).encode()) > MAX_METADATA_BYTES:
        raise Invalid("metadata is too large")
    return ThreadOut.of(await queue.create_thread(db, scope, metadata))


@router.get("/api/lg/threads/{thread_id}")
async def get_thread(thread_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> ThreadOut:
    return ThreadOut.of(await queue.get_thread(db, scope, thread_id))


@router.get("/api/v1/threads")
async def list_threads(
    db: SessionDep,
    scope: ScopeDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[ThreadSummary]:
    threads = await queue.list_threads(db, scope, limit=limit, offset=offset)
    return [ThreadSummary.model_validate(t) for t in threads]
