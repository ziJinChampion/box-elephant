import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from box_elephant.db import Base, IdMixin, ProjectScoped


class Agent(IdMixin, ProjectScoped, Base):
    __tablename__ = "agents"
    __table_args__ = (
        CheckConstraint("kind IN ('hosted','external')", name="kind"),
        Index(
            "uq_agents_project_id_name_active",
            "project_id",
            "name",
            unique=True,
            postgresql_where=text("archived_at IS NULL"),
        ),
    )
    name: Mapped[str]
    description: Mapped[str] = mapped_column(default="", server_default="")
    current_version: Mapped[int]
    kind: Mapped[str] = mapped_column(default="hosted", server_default="hosted")
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AgentVersion(IdMixin, ProjectScoped, Base):
    __tablename__ = "agent_versions"
    __table_args__ = (UniqueConstraint("agent_id", "version"),)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("agents.id", ondelete="CASCADE"), index=True
    )
    version: Mapped[int]
    config: Mapped[dict[str, Any]] = mapped_column(JSONB)  # a resolved AgentConfig
    note: Mapped[str] = mapped_column(default="", server_default="")
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("users.id", ondelete="SET NULL")
    )
