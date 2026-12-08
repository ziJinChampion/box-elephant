import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from box_elephant.db import Base, IdMixin, ProjectScoped

_ACTIVE = text("archived_at IS NULL")


class ModelProvider(IdMixin, ProjectScoped, Base):
    __tablename__ = "model_providers"
    __table_args__ = (
        # Keep in sync with providers.PROVIDER_BUILDERS.
        CheckConstraint("type IN ('openai','anthropic','openai_compatible')", name="type"),
        Index(
            "uq_model_providers_project_id_name_active",
            "project_id",
            "name",
            unique=True,
            postgresql_where=_ACTIVE,
        ),
    )
    name: Mapped[str]
    type: Mapped[str]
    base_url: Mapped[str | None]
    secret_enc: Mapped[str | None]
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Model(IdMixin, ProjectScoped, Base):
    __tablename__ = "models"
    __table_args__ = (
        Index(
            "uq_models_project_id_name_active",
            "project_id",
            "name",
            unique=True,
            postgresql_where=_ACTIVE,
        ),
    )
    provider_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("model_providers.id", ondelete="CASCADE"), index=True
    )
    name: Mapped[str]
    model_id: Mapped[str]
    # Ids (as strings) of other models in the same project, tried in order.
    fallbacks: Mapped[list[str]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
