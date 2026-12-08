import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class SkillOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    name: str
    description: str
    current_version: int
    created_at: datetime


class SkillVersionSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    version: int
    content_hash: str
    size_bytes: int
    created_at: datetime


class SkillFileInfo(BaseModel):
    path: str
    size: int


class SkillVersionOut(BaseModel):
    skill_id: uuid.UUID
    version: int
    content_hash: str
    instructions: str
    files: list[SkillFileInfo]
    has_scripts: bool
    size_bytes: int
    created_at: datetime
