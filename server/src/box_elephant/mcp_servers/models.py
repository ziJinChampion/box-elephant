from datetime import datetime
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, Index, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from box_elephant.db import Base, IdMixin, ProjectScoped

_EMPTY = text("'[]'::jsonb")


class McpServer(IdMixin, ProjectScoped, Base):
    __tablename__ = "mcp_servers"
    __table_args__ = (
        CheckConstraint("auth_type IN ('none','static_headers','forward')", name="auth_type"),
        CheckConstraint("status IN ('unknown','ok','error')", name="status"),
        Index(
            "uq_mcp_servers_project_id_name_active",
            "project_id",
            "name",
            unique=True,
            postgresql_where=text("archived_at IS NULL"),
        ),
    )
    name: Mapped[str]
    url: Mapped[str]
    auth_type: Mapped[str]
    headers_enc: Mapped[str | None]  # encrypted JSON object {name: value}
    forward_rules: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, default=list, server_default=_EMPTY
    )
    tool_catalog: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, default=list, server_default=_EMPTY
    )
    catalog_hash: Mapped[str | None]
    status: Mapped[str] = mapped_column(default="unknown", server_default="unknown")
    last_error: Mapped[str | None]
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
