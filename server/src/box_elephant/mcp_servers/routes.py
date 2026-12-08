import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Response

from box_elephant.db import SessionDep
from box_elephant.mcp_servers import service
from box_elephant.mcp_servers.models import McpServer
from box_elephant.mcp_servers.schemas import (
    McpServerCreate,
    McpServerOut,
    McpServerUpdate,
    RefreshBody,
)
from box_elephant.tenancy.scope import Scope, project_scope

router = APIRouter(prefix="/api/v1/mcp-servers")
ScopeDep = Annotated[Scope, Depends(project_scope)]


def _out(s: McpServer) -> McpServerOut:
    return McpServerOut.model_validate(
        {
            "id": s.id,
            "name": s.name,
            "url": s.url,
            "auth_type": s.auth_type,
            "header_names": service.header_names(s),
            "forward_rules": s.forward_rules,
            "tools": s.tool_catalog,
            "catalog_hash": s.catalog_hash,
            "status": s.status,
            "last_error": s.last_error,
            "last_refreshed_at": s.last_refreshed_at,
            "created_at": s.created_at,
        }
    )


@router.get("")
async def list_servers(db: SessionDep, scope: ScopeDep) -> list[McpServerOut]:
    return [_out(s) for s in await service.list_servers(db, scope)]


@router.get("/{server_id}")
async def get_server(server_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> McpServerOut:
    return _out(await service.get_server(db, scope, server_id))


@router.post("", status_code=201)
async def create_server(body: McpServerCreate, db: SessionDep, scope: ScopeDep) -> McpServerOut:
    return _out(await service.create_server(db, scope, body))


@router.patch("/{server_id}")
async def update_server(
    server_id: uuid.UUID, body: McpServerUpdate, db: SessionDep, scope: ScopeDep
) -> McpServerOut:
    return _out(await service.update_server(db, scope, server_id, body))


@router.post("/{server_id}/refresh")
async def refresh_server(
    server_id: uuid.UUID, db: SessionDep, scope: ScopeDep, body: RefreshBody | None = None
) -> McpServerOut:
    context = body.context if body is not None else None
    return _out(await service.refresh(db, scope, server_id, context))


@router.delete("/{server_id}", status_code=204)
async def delete_server(server_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> Response:
    await service.archive_server(db, scope, server_id)
    return Response(status_code=204)
