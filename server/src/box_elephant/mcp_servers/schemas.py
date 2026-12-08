import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

# Becomes part of tool names (mcp__<name>__<tool>): no underscores, no upper case.
McpName = Annotated[str, Field(pattern=r"^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$")]
AuthType = Literal["none", "static_headers", "forward"]
Url = Annotated[str, Field(max_length=2048)]
HeaderName = Annotated[str, Field(max_length=256)]
Headers = dict[HeaderName, Annotated[str, Field(max_length=4096)]]
Context = dict[str, Annotated[str, Field(max_length=4096)]]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ForwardRule(_Strict):
    header: HeaderName
    context_key: str = Field(pattern=r"^[a-zA-Z0-9_.-]{1,100}$")
    required: bool = True


class McpServerCreate(_Strict):
    name: McpName
    url: Url
    auth_type: AuthType
    headers: Headers | None = None
    forward_rules: list[ForwardRule] | None = None
    context: Context | None = None  # only for this create's refresh; never stored


class McpServerUpdate(_Strict):
    url: Url | None = None
    auth_type: AuthType | None = None
    headers: Headers | None = None
    forward_rules: list[ForwardRule] | None = None
    context: Context | None = None  # only for the refresh this update triggers


class RefreshBody(_Strict):
    context: Context | None = None


class ToolOut(BaseModel):
    name: str
    description: str
    input_schema: dict[str, Any]


class McpServerOut(BaseModel):
    id: uuid.UUID
    name: str
    url: str
    auth_type: str
    header_names: list[str]
    forward_rules: list[ForwardRule]
    tools: list[ToolOut]
    catalog_hash: str | None
    status: str
    last_error: str | None
    last_refreshed_at: datetime | None
    created_at: datetime
