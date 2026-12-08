import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.skills.models import Skill, SkillFile, SkillVersion
from box_elephant.skills.parser import ParsedSkill
from box_elephant.tenancy.scope import Scope, scoped


async def _flush(db: AsyncSession, detail: str) -> None:
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict(detail) from None


async def _add_version(
    db: AsyncSession, scope: Scope, skill: Skill, version: int, parsed: ParsedSkill
) -> SkillVersion:
    sv = SkillVersion(
        project_id=scope.project_id,
        skill_id=skill.id,
        version=version,
        content_hash=parsed.content_hash,
        instructions=parsed.instructions,
        frontmatter=parsed.frontmatter,
        size_bytes=parsed.size_bytes,
    )
    sv.id = uuid.uuid4()
    db.add(sv)
    await _flush(db, "version conflict")  # no relationship(): flush order is not inferred
    db.add_all(
        SkillFile(
            project_id=scope.project_id,
            skill_version_id=sv.id,
            path=path,
            content=content,
            size=len(content),
        )
        for path, content in parsed.files.items()
    )
    return sv


async def list_skills(db: AsyncSession, scope: Scope) -> Sequence[Skill]:
    stmt = scoped(Skill, scope).where(Skill.archived_at.is_(None))
    return (await db.execute(stmt.order_by(Skill.created_at, Skill.id))).scalars().all()


async def get_skill(
    db: AsyncSession, scope: Scope, skill_id: uuid.UUID, *, lock: bool = False
) -> Skill:
    stmt = scoped(Skill, scope).where(Skill.id == skill_id, Skill.archived_at.is_(None))
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    skill = (await db.execute(stmt)).scalar_one_or_none()
    if skill is None:
        raise NotFound("skill not found")
    return skill


async def create_skill(db: AsyncSession, scope: Scope, parsed: ParsedSkill) -> Skill:
    skill = Skill(
        project_id=scope.project_id,
        name=parsed.name,
        description=parsed.description,
        current_version=1,
    )
    skill.id = uuid.uuid4()
    db.add(skill)
    await _flush(db, "name already exists")  # the partial unique index decides
    await _add_version(db, scope, skill, 1, parsed)
    await db.flush()
    return skill


async def add_version(
    db: AsyncSession, scope: Scope, skill_id: uuid.UUID, parsed: ParsedSkill
) -> tuple[SkillVersion, bool]:
    """Returns (version, created). Identical content returns the current version."""
    skill = await get_skill(db, scope, skill_id, lock=True)  # serialises version numbering
    if parsed.name != skill.name:
        raise Invalid("skill name mismatch")
    current = await load_skill_version(db, scope, skill.id, None)
    if current.content_hash == parsed.content_hash:
        return current, False
    skill.current_version += 1
    skill.description = parsed.description
    # The (skill_id, version) unique constraint is the backstop; _add_version flushes.
    sv = await _add_version(db, scope, skill, skill.current_version, parsed)
    await db.flush()
    return sv, True


async def list_versions(db: AsyncSession, scope: Scope, skill_id: uuid.UUID) -> list[SkillVersion]:
    skill = await get_skill(db, scope, skill_id)
    stmt = select(SkillVersion).where(SkillVersion.skill_id == skill.id)
    return list((await db.execute(stmt.order_by(SkillVersion.version.desc()))).scalars())


async def load_skill_version(
    db: AsyncSession, scope: Scope, skill_id: uuid.UUID, version: int | None
) -> SkillVersion:
    """`version=None` means the current version."""
    skill = await get_skill(db, scope, skill_id)
    stmt = select(SkillVersion).where(
        SkillVersion.skill_id == skill.id,
        SkillVersion.version == (skill.current_version if version is None else version),
    )
    sv = (await db.execute(stmt)).scalar_one_or_none()
    if sv is None:
        raise NotFound("skill version not found")
    return sv


async def list_files(db: AsyncSession, version_id: uuid.UUID) -> list[tuple[str, int]]:
    """Caller must already hold a version obtained through a scoped lookup."""
    stmt = select(SkillFile.path, SkillFile.size).where(SkillFile.skill_version_id == version_id)
    return [(p, s) for p, s in await db.execute(stmt.order_by(SkillFile.path))]


async def read_skill_file(
    db: AsyncSession, scope: Scope, skill_version_id: uuid.UUID, path: str
) -> bytes:
    parent = scoped(Skill, scope).where(
        Skill.archived_at.is_(None),
        Skill.id.in_(select(SkillVersion.skill_id).where(SkillVersion.id == skill_version_id)),
    )
    if (await db.execute(parent)).scalar_one_or_none() is None:
        raise NotFound("skill version not found")
    stmt = select(SkillFile.content).where(
        SkillFile.skill_version_id == skill_version_id, SkillFile.path == path
    )
    content = (await db.execute(stmt)).scalar_one_or_none()
    if content is None:
        raise NotFound("file not found")
    return content


async def archive_skill(db: AsyncSession, scope: Scope, skill_id: uuid.UUID) -> None:
    skill = await get_skill(db, scope, skill_id)
    skill.archived_at = datetime.now(UTC)
    await db.flush()
