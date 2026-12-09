import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from box_elephant.agents.models import Agent
from box_elephant.runtime.models import Run, Thread


class ThreadCreate(BaseModel):
    # Extra keys are kept so the route can reject them: only `metadata` is implemented.
    model_config = ConfigDict(extra="allow")
    metadata: dict[str, Any] | None = None


def by_task(interrupts: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for i in interrupts:
        grouped.setdefault(i["task_id"], []).append(i)
    return grouped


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
            interrupts=by_task(thread.interrupts),
        )


class ThreadSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    agent_id: uuid.UUID | None
    status: str
    created_at: datetime
    updated_at: datetime


class ThreadSearch(BaseModel):
    # Extra keys are kept so the route can reject filters and sorts it does not implement.
    model_config = ConfigDict(extra="allow")
    limit: int = Field(10, ge=1, le=100)
    offset: int = Field(0, ge=0)
    status: Literal["idle", "busy", "interrupted", "error"] | None = None
    metadata: dict[str, Any] | None = None


class CheckpointRef(BaseModel):
    thread_id: uuid.UUID
    checkpoint_ns: str = ""
    checkpoint_id: str | None
    checkpoint_map: None = None


class ThreadStateOut(BaseModel):
    values: dict[str, Any]
    next: list[str] = Field(default_factory=list)
    tasks: list[dict[str, Any]] = Field(default_factory=list)
    metadata: dict[str, Any]
    created_at: str | None
    checkpoint: CheckpointRef
    parent_checkpoint: None = None
    interrupts: list[dict[str, Any]] = Field(default_factory=list)


class AssistantOut(BaseModel):
    assistant_id: uuid.UUID
    graph_id: str
    name: str
    description: str
    config: dict[str, Any] = Field(default_factory=lambda: {"configurable": {}})
    context: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)
    version: int
    created_at: datetime
    updated_at: datetime

    @classmethod
    def of(cls, agent: Agent) -> "AssistantOut":
        return cls(
            assistant_id=agent.id,
            graph_id=agent.name,
            name=agent.name,
            description=agent.description,
            version=agent.current_version,
            created_at=agent.created_at,
            updated_at=agent.created_at,
        )


class AssistantSearch(BaseModel):
    limit: int = Field(10, ge=1, le=100)
    offset: int = Field(0, ge=0)
    graph_id: str | None = None
    name: str | None = None
    metadata: dict[str, Any] | None = None


class RunCreate(BaseModel):
    """Shapes only; the route checks the rules. Extra keys are kept so the route can reject
    the ones whose meaning it would drop (the SDK also sends harmless ones)."""

    model_config = ConfigDict(extra="allow")
    assistant_id: str
    input: Any = None
    command: Any = None
    config: dict[str, Any] | None = None
    context: dict[str, str] | None = None
    stream_mode: str | list[str] = "values"
    stream_subgraphs: bool = False
    multitask_strategy: Literal["enqueue", "reject"] = "enqueue"
    on_disconnect: Literal["continue", "cancel"] = "continue"
    metadata: dict[str, Any] | None = None


class RunOut(BaseModel):
    run_id: uuid.UUID
    thread_id: uuid.UUID
    assistant_id: uuid.UUID
    created_at: datetime
    updated_at: datetime
    status: str
    metadata: dict[str, Any]
    multitask_strategy: str

    @classmethod
    def of(cls, run: Run) -> "RunOut":
        return cls(
            run_id=run.id,
            thread_id=run.thread_id,
            assistant_id=run.agent_id,
            created_at=run.created_at,
            updated_at=run.updated_at,
            status=run.status,
            metadata=run.meta,
            multitask_strategy=run.multitask_strategy,
        )


class RunSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    thread_id: uuid.UUID
    agent_id: uuid.UUID
    agent_version: int
    status: str
    attempts: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    usage: dict[str, Any]
    error: str | None
