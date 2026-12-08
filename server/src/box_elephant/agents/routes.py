import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Response

from box_elephant.agents import service
from box_elephant.agents.models import Agent
from box_elephant.agents.schemas import (
    AgentConfig,
    AgentCreate,
    AgentDetail,
    AgentOut,
    AgentUpdate,
    VersionCreate,
    VersionOut,
    VersionSummary,
)
from box_elephant.db import SessionDep
from box_elephant.tenancy.scope import Scope, project_scope

router = APIRouter(prefix="/api/v1/agents")
ScopeDep = Annotated[Scope, Depends(project_scope)]


async def _detail(db: SessionDep, scope: Scope, agent: Agent) -> AgentDetail:
    av = await service.get_version(db, agent, agent.current_version)
    refs = await service.outdated_refs(db, scope, AgentConfig.model_validate(av.config))
    return AgentDetail(
        **AgentOut.model_validate(agent).model_dump(), config=av.config, outdated_refs=refs
    )


@router.get("")
async def list_agents(db: SessionDep, scope: ScopeDep) -> list[AgentOut]:
    return [AgentOut.model_validate(a) for a in await service.list_agents(db, scope)]


@router.post("", status_code=201)
async def create_agent(body: AgentCreate, db: SessionDep, scope: ScopeDep) -> AgentDetail:
    agent, _ = await service.create_agent(db, scope, body)
    return await _detail(db, scope, agent)


@router.get("/{agent_id}")
async def get_agent(agent_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> AgentDetail:
    return await _detail(db, scope, await service.get_agent(db, scope, agent_id))


@router.patch("/{agent_id}")
async def update_agent(
    agent_id: uuid.UUID, body: AgentUpdate, db: SessionDep, scope: ScopeDep
) -> AgentOut:
    agent = await service.update_description(db, scope, agent_id, body.description)
    return AgentOut.model_validate(agent)


@router.delete("/{agent_id}", status_code=204)
async def delete_agent(agent_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> Response:
    await service.archive_agent(db, scope, agent_id)
    return Response(status_code=204)


@router.get("/{agent_id}/versions")
async def list_versions(
    agent_id: uuid.UUID, db: SessionDep, scope: ScopeDep
) -> list[VersionSummary]:
    return [
        VersionSummary.model_validate(v) for v in await service.list_versions(db, scope, agent_id)
    ]


@router.post("/{agent_id}/versions", status_code=201)
async def publish_version(
    agent_id: uuid.UUID, body: VersionCreate, db: SessionDep, scope: ScopeDep
) -> VersionOut:
    return VersionOut.model_validate(await service.publish_version(db, scope, agent_id, body))


@router.get("/{agent_id}/versions/{version}")
async def get_version(
    agent_id: uuid.UUID, version: int, db: SessionDep, scope: ScopeDep
) -> VersionOut:
    agent = await service.get_agent(db, scope, agent_id)
    return VersionOut.model_validate(await service.get_version(db, agent, version))


@router.post("/{agent_id}/versions/{version}/activate")
async def activate_version(
    agent_id: uuid.UUID, version: int, db: SessionDep, scope: ScopeDep
) -> AgentOut:
    return AgentOut.model_validate(await service.activate_version(db, scope, agent_id, version))
