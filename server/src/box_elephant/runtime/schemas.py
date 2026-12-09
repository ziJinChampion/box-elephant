import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from box_elephant.runtime.models import Thread


class ThreadCreate(BaseModel):
    # Extra keys are kept so the route can reject the ones whose meaning it would drop.
    model_config = ConfigDict(extra="allow")
    metadata: dict[str, Any] | None = None


class ThreadOut(BaseModel):
    thread_id: uuid.UUID
    created_at: datetime
    updated_at: datetime
    metadata: dict[str, Any]
    status: str
    values: dict[str, Any] | None = None
    interrupts: dict[str, Any] = Field(default_factory=dict)

    @classmethod
    def of(cls, thread: Thread, values: dict[str, Any] | None = None) -> "ThreadOut":
        return cls(
            thread_id=thread.id,
            created_at=thread.created_at,
            updated_at=thread.updated_at,
            metadata=thread.meta,
            status=thread.status,
            values=values,
        )


class ThreadSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    agent_id: uuid.UUID | None
    status: str
    created_at: datetime
    updated_at: datetime
