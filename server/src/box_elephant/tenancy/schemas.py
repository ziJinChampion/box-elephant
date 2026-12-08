import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from box_elephant.tenancy.security import PASSWORD_MAX, PASSWORD_MIN, normalize_email


class _EmailModel(BaseModel):
    email: str

    @field_validator("email")
    @classmethod
    def _normalize(cls, v: str) -> str:
        v = normalize_email(v)
        if "@" not in v:
            raise ValueError("email must contain @")
        return v


class Credentials(_EmailModel):
    password: str = Field(min_length=PASSWORD_MIN, max_length=PASSWORD_MAX)


class ApiKeyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)


class ApiKeyOut(BaseModel):
    id: uuid.UUID
    name: str
    prefix: str
    last_used_at: datetime | None
    created_at: datetime


class ApiKeyCreated(BaseModel):
    id: uuid.UUID
    name: str
    prefix: str
    key: str


class ProjectCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)


class ProjectOut(BaseModel):
    id: uuid.UUID
    name: str


class MemberOut(BaseModel):
    user_id: uuid.UUID
    email: str
    role: str


class InviteCreate(_EmailModel):
    role: Literal["owner", "member"]


class InviteCreated(BaseModel):
    invite_url: str
    expires_at: datetime


class AcceptInvite(BaseModel):
    token: str
    password: str = Field(min_length=PASSWORD_MIN, max_length=PASSWORD_MAX)


class Signup(Credentials):
    org_name: str = Field(min_length=1, max_length=100)
