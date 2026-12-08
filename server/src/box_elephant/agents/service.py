import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.agents.models import Agent, AgentVersion
from box_elephant.agents.schemas import (
    AgentConfig,
    AgentCreate,
    OutdatedRef,
    SubagentMount,
    VersionCreate,
)
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.gateway.models import Model
from box_elephant.mcp_servers.models import McpServer
from box_elephant.skills.models import Skill, SkillVersion
from box_elephant.tenancy.scope import Scope, scoped

# The published agent is level 0; agents at this level may not mount further subagents.
MAX_DEPTH = 2


async def _flush(db: AsyncSession, detail: str) -> None:
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict(detail) from None


# --- lookups ---


async def list_agents(db: AsyncSession, scope: Scope) -> Sequence[Agent]:
    stmt = scoped(Agent, scope).where(Agent.archived_at.is_(None))
    return (await db.execute(stmt.order_by(Agent.created_at, Agent.id))).scalars().all()


async def get_agent(
    db: AsyncSession, scope: Scope, agent_id: uuid.UUID, *, lock: bool = False
) -> Agent:
    stmt = scoped(Agent, scope).where(Agent.id == agent_id, Agent.archived_at.is_(None))
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    agent = (await db.execute(stmt)).scalar_one_or_none()
    if agent is None:
        raise NotFound("agent not found")
    return agent


async def _find_version(db: AsyncSession, agent_id: uuid.UUID, version: int) -> AgentVersion | None:
    """Caller must already hold an agent obtained through a scoped lookup."""
    stmt = select(AgentVersion).where(
        AgentVersion.agent_id == agent_id, AgentVersion.version == version
    )
    return (await db.execute(stmt)).scalar_one_or_none()


async def get_version(db: AsyncSession, agent: Agent, version: int) -> AgentVersion:
    av = await _find_version(db, agent.id, version)
    if av is None:
        raise NotFound("agent version not found")
    return av


async def load_agent_version(
    db: AsyncSession, scope: Scope, agent_id: uuid.UUID, version: int | None
) -> AgentVersion:
    """`version=None` means the current version. Archived agents stay readable: old pinned
    references must keep resolving."""
    agent = (
        await db.execute(scoped(Agent, scope).where(Agent.id == agent_id))
    ).scalar_one_or_none()
    if agent is None:
        raise NotFound("agent not found")
    return await get_version(db, agent, agent.current_version if version is None else version)


async def list_versions(db: AsyncSession, scope: Scope, agent_id: uuid.UUID) -> list[AgentVersion]:
    agent = await get_agent(db, scope, agent_id)
    stmt = select(AgentVersion).where(AgentVersion.agent_id == agent.id)
    return list((await db.execute(stmt.order_by(AgentVersion.version.desc()))).scalars())


# --- config resolution ---


async def _active[T: (Model, McpServer, Skill, Agent)](
    db: AsyncSession, scope: Scope, model: type[T], id: uuid.UUID
) -> T | None:
    stmt = scoped(model, scope).where(model.id == id, model.archived_at.is_(None))
    return (await db.execute(stmt)).scalar_one_or_none()


async def _check_tree(
    db: AsyncSession,
    scope: Scope,
    mounts: list[SubagentMount],
    depth: int,
    self_id: uuid.UUID | None,
    seen: set[tuple[uuid.UUID, int | None, int]],
) -> None:
    """Walk pinned versions down from `mounts` (which sit at `depth`)."""
    if any(m.agent == self_id for m in mounts):
        raise Invalid("agent cannot mount itself")
    if mounts and depth > MAX_DEPTH:
        raise Invalid("subagent nesting too deep")
    for m in mounts:
        key = (m.agent, m.version, depth)
        if key in seen:
            continue
        seen.add(key)
        av = await load_agent_version(db, scope, m.agent, m.version)
        sub = AgentConfig.model_validate(av.config)
        await _check_tree(db, scope, sub.subagents, depth + 1, self_id, seen)


async def resolve_config(
    db: AsyncSession, scope: Scope, config: AgentConfig, *, self_agent_id: uuid.UUID | None
) -> AgentConfig:
    """Validate every reference and pin skill/subagent versions. Raises Invalid; a reference
    to another project's resource reads exactly like one to a missing id."""
    if await _active(db, scope, Model, config.model) is None:
        raise Invalid(f"model not found: {config.model}")
    for mount in config.mcp_servers:
        if await _active(db, scope, McpServer, mount.server) is None:
            raise Invalid(f"mcp server not found: {mount.server}")

    skills = []
    for sm in config.skills:
        skill = await _active(db, scope, Skill, sm.skill)
        if skill is None:
            raise Invalid(f"skill not found: {sm.skill}")
        if sm.version is not None:
            stmt = select(SkillVersion.id).where(
                SkillVersion.skill_id == skill.id, SkillVersion.version == sm.version
            )
            if (await db.execute(stmt)).first() is None:
                raise Invalid(f"skill version not found: {sm.skill}@{sm.version}")
        skills.append(
            sm.model_copy(
                update={"version": skill.current_version if sm.version is None else sm.version}
            )
        )

    subagents = []
    for am in config.subagents:
        agent = await _active(db, scope, Agent, am.agent)
        if agent is None or agent.kind != "hosted":
            raise Invalid(f"agent not found: {am.agent}")
        if am.version is not None and await _find_version(db, agent.id, am.version) is None:
            raise Invalid(f"agent version not found: {am.agent}@{am.version}")
        subagents.append(
            am.model_copy(
                update={"version": agent.current_version if am.version is None else am.version}
            )
        )
    await _check_tree(db, scope, subagents, 1, self_agent_id, set())

    return config.model_copy(update={"skills": skills, "subagents": subagents})


async def outdated_refs(db: AsyncSession, scope: Scope, config: AgentConfig) -> list[OutdatedRef]:
    """Pinned versions behind the referenced item's current version. Archived (or missing)
    references are skipped: there is nothing newer to move to."""
    refs = []
    for sm in config.skills:
        skill = await _active(db, scope, Skill, sm.skill)
        if skill and sm.version is not None and skill.current_version > sm.version:
            refs.append(
                OutdatedRef(
                    kind="skill", id=sm.skill, pinned=sm.version, current=skill.current_version
                )
            )
    for am in config.subagents:
        agent = await _active(db, scope, Agent, am.agent)
        if agent and am.version is not None and agent.current_version > am.version:
            refs.append(
                OutdatedRef(
                    kind="agent", id=am.agent, pinned=am.version, current=agent.current_version
                )
            )
    return refs


# --- writes ---


async def _add_version(
    db: AsyncSession, scope: Scope, agent: Agent, version: int, config: AgentConfig, note: str
) -> AgentVersion:
    av = AgentVersion(
        project_id=scope.project_id,
        agent_id=agent.id,
        version=version,
        config=config.model_dump(mode="json"),
        note=note,
        created_by=scope.principal.user_id,
    )
    db.add(av)
    await _flush(db, "version conflict")  # (agent_id, version) unique is the backstop
    return av


async def create_agent(
    db: AsyncSession, scope: Scope, body: AgentCreate
) -> tuple[Agent, AgentVersion]:
    config = await resolve_config(db, scope, body.config, self_agent_id=None)
    agent = Agent(
        project_id=scope.project_id,
        name=body.name,
        description=body.description,
        current_version=1,
        kind="hosted",
    )
    agent.id = uuid.uuid4()
    db.add(agent)
    await _flush(db, "name already exists")  # the partial unique index decides
    return agent, await _add_version(db, scope, agent, 1, config, body.note)


async def publish_version(
    db: AsyncSession, scope: Scope, agent_id: uuid.UUID, body: VersionCreate
) -> AgentVersion:
    agent = await get_agent(db, scope, agent_id, lock=True)  # serialises publishers
    if body.base_version != agent.current_version:
        raise Conflict("stale base_version", current_version=agent.current_version)
    config = await resolve_config(db, scope, body.config, self_agent_id=agent.id)
    # After a rollback the pointer is below the newest row: append after the newest.
    stmt = select(func.max(AgentVersion.version)).where(AgentVersion.agent_id == agent.id)
    latest = (await db.execute(stmt)).scalar_one()
    av = await _add_version(db, scope, agent, latest + 1, config, body.note)
    agent.current_version = av.version
    await db.flush()
    return av


async def activate_version(
    db: AsyncSession, scope: Scope, agent_id: uuid.UUID, version: int
) -> Agent:
    agent = await get_agent(db, scope, agent_id, lock=True)
    await get_version(db, agent, version)
    agent.current_version = version
    await db.flush()
    return agent


async def update_description(
    db: AsyncSession, scope: Scope, agent_id: uuid.UUID, description: str
) -> Agent:
    agent = await get_agent(db, scope, agent_id)
    agent.description = description
    await db.flush()
    return agent


async def archive_agent(db: AsyncSession, scope: Scope, agent_id: uuid.UUID) -> None:
    agent = await get_agent(db, scope, agent_id)
    agent.archived_at = datetime.now(UTC)
    await db.flush()
