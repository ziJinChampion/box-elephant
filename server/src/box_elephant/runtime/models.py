import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from box_elephant.db import Base, IdMixin, ProjectScoped


class Thread(IdMixin, ProjectScoped, Base):
    """`id` is the LangGraph thread_id; only the server generates it."""

    __tablename__ = "threads"
    __table_args__ = (
        CheckConstraint("status IN ('idle','busy','interrupted','error')", name="status"),
        Index("ix_threads_project_id_updated_at", "project_id", "updated_at"),
    )
    # Server-side values (updated_at on UPDATE) come back via RETURNING, never a lazy load.
    __mapper_args__ = {"eager_defaults": True}

    agent_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("agents.id"))
    status: Mapped[str] = mapped_column(default="idle", server_default="idle")
    interrupts: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    meta: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class Run(IdMixin, ProjectScoped, Base):
    __tablename__ = "runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending','running','success','error','cancelled','interrupted','timeout')",
            name="status",
        ),
        Index("ix_runs_thread_id_created_at", "thread_id", "created_at"),
        Index("ix_runs_pending", "created_at", "id", postgresql_where=text("status = 'pending'")),
        # At most one running run per thread, whatever the application does.
        Index(
            "uq_runs_thread_id_running",
            "thread_id",
            unique=True,
            postgresql_where=text("status = 'running'"),
        ),
    )
    __mapper_args__ = {"eager_defaults": True}

    thread_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("threads.id", ondelete="CASCADE"))
    agent_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("agents.id"))
    agent_version: Mapped[int]
    status: Mapped[str] = mapped_column(default="pending", server_default="pending")
    kwargs: Mapped[dict[str, Any]] = mapped_column(JSONB)  # {"input": …, "command": …}
    context_enc: Mapped[str | None]
    stream_modes: Mapped[list[str]] = mapped_column(JSONB)
    stream_subgraphs: Mapped[bool]
    multitask_strategy: Mapped[str]
    meta: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    worker_id: Mapped[str | None]
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    cancel_requested: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error: Mapped[str | None]
    usage: Mapped[dict[str, Any]] = mapped_column(
        JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    catalog_hashes: Mapped[dict[str, Any]] = mapped_column(
        JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
