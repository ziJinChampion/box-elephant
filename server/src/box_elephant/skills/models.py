import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import DateTime, ForeignKey, Index, LargeBinary, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from box_elephant.db import Base, IdMixin, ProjectScoped


class Skill(IdMixin, ProjectScoped, Base):
    __tablename__ = "skills"
    __table_args__ = (
        Index(
            "uq_skills_project_id_name_active",
            "project_id",
            "name",
            unique=True,
            postgresql_where=text("archived_at IS NULL"),
        ),
    )
    name: Mapped[str]
    description: Mapped[str]
    current_version: Mapped[int]
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SkillVersion(IdMixin, ProjectScoped, Base):
    __tablename__ = "skill_versions"
    __table_args__ = (UniqueConstraint("skill_id", "version"),)
    skill_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("skills.id", ondelete="CASCADE"), index=True
    )
    version: Mapped[int]
    content_hash: Mapped[str]
    instructions: Mapped[str] = mapped_column(Text)
    frontmatter: Mapped[dict[str, Any]] = mapped_column(JSONB)
    size_bytes: Mapped[int]


class SkillFile(IdMixin, ProjectScoped, Base):
    __tablename__ = "skill_files"
    __table_args__ = (UniqueConstraint("skill_version_id", "path"),)
    skill_version_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("skill_versions.id", ondelete="CASCADE"), index=True
    )
    path: Mapped[str]
    content: Mapped[bytes] = mapped_column(LargeBinary)
    size: Mapped[int]
