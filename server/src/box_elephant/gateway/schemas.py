import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

ProviderName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)
]
# Exposed as the model name on public endpoints.
ModelName = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,99}$")]
Secret = Annotated[str, Field(min_length=1, max_length=4096)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SamplingParams(_Strict):
    temperature: float | None = Field(default=None, ge=0, le=2)
    top_p: float | None = Field(default=None, ge=0, le=1)
    max_tokens: int | None = Field(default=None, ge=1, le=1_000_000)


class ProviderCreate(_Strict):
    name: ProviderName
    type: str
    base_url: str | None = Field(default=None, max_length=2048)
    secret: Secret | None = None


class ProviderUpdate(_Strict):
    name: ProviderName | None = None
    secret: Secret | None = None


class ProviderOut(BaseModel):
    id: uuid.UUID
    name: str
    type: str
    base_url: str | None
    has_secret: bool
    created_at: datetime


class ModelCreate(_Strict):
    provider_id: uuid.UUID
    name: ModelName
    model_id: str = Field(min_length=1, max_length=200)
    fallbacks: list[uuid.UUID] = []


class ModelUpdate(_Strict):
    name: ModelName | None = None
    fallbacks: list[uuid.UUID] | None = None


class ModelOut(BaseModel):
    id: uuid.UUID
    name: str
    provider_id: uuid.UUID
    model_id: str
    fallbacks: list[uuid.UUID]
    created_at: datetime


class TestResult(BaseModel):
    ok: bool
    latency_ms: int | None
    error: str | None
