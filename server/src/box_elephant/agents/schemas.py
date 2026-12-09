import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from box_elephant.gateway.schemas import SamplingParams

# Becomes part of tool names (agent__<name>): no underscores, no upper case.
AgentName = Annotated[str, Field(pattern=r"^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$")]
Description = Annotated[str, Field(max_length=1024)]
Note = Annotated[str, Field(max_length=500)]
Name200 = Annotated[str, Field(min_length=1, max_length=200)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _unique[T](items: list[T], what: str) -> list[T]:
    if len(set(items)) != len(items):
        raise ValueError(f"duplicate {what}")
    return items


class McpMount(_Strict):
    server: uuid.UUID
    tools: list[Name200] | None = Field(default=None, min_length=1, max_length=200)  # None = all
    require_approval: list[Name200] = Field(default=[], max_length=50)  # fnmatch patterns

    @field_validator("tools")
    @classmethod
    def _tools_unique(cls, v: list[str] | None) -> list[str] | None:
        return None if v is None else _unique(v, "tool")


class SkillMount(_Strict):
    skill: uuid.UUID
    version: int | None = Field(default=None, ge=1)  # pinned at publish


class SubagentMount(_Strict):
    agent: uuid.UUID
    version: int | None = Field(default=None, ge=1)  # pinned at publish
    description: str = Field(min_length=1, max_length=1024)  # tells the parent when to delegate
    require_approval: bool = False  # delegating to this subagent needs approval


class Limits(_Strict):
    max_steps: int = Field(default=50, ge=1, le=500)
    max_tokens_per_run: int = Field(default=200_000, ge=1_000, le=10_000_000)
    compact_at_tokens: int = Field(default=100_000, ge=1_000, le=2_000_000)  # summarise history


class AgentConfig(_Strict):
    model: uuid.UUID
    system_prompt: str = Field(default="", max_length=100_000)
    params: SamplingParams = SamplingParams()
    mcp_servers: list[McpMount] = Field(default=[], max_length=20)
    skills: list[SkillMount] = Field(default=[], max_length=20)
    subagents: list[SubagentMount] = Field(default=[], max_length=20)
    ask_user: bool = False
    limits: Limits = Limits()

    @field_validator("mcp_servers")
    @classmethod
    def _servers_unique(cls, v: list[McpMount]) -> list[McpMount]:
        _unique([m.server for m in v], "mcp server")
        return v

    @field_validator("skills")
    @classmethod
    def _skills_unique(cls, v: list[SkillMount]) -> list[SkillMount]:
        _unique([m.skill for m in v], "skill")
        return v

    @field_validator("subagents")
    @classmethod
    def _subagents_unique(cls, v: list[SubagentMount]) -> list[SubagentMount]:
        _unique([m.agent for m in v], "subagent")
        return v


class AgentCreate(_Strict):
    name: AgentName
    description: Description = ""
    config: AgentConfig
    note: Note = ""


class AgentUpdate(_Strict):
    description: Description


class VersionCreate(_Strict):
    config: AgentConfig
    note: Note = ""
    base_version: int


class OutdatedRef(BaseModel):
    kind: Literal["skill", "agent"]
    id: uuid.UUID
    pinned: int
    current: int


class AgentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    name: str
    description: str
    kind: str
    current_version: int
    created_at: datetime


class AgentDetail(AgentOut):
    config: dict[str, Any]
    outdated_refs: list[OutdatedRef]


class VersionSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    agent_id: uuid.UUID
    version: int
    note: str
    created_by: uuid.UUID | None
    created_at: datetime


class VersionOut(VersionSummary):
    config: dict[str, Any]
