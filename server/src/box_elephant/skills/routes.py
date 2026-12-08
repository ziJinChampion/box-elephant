import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse
from starlette.datastructures import UploadFile

from box_elephant.db import SessionDep
from box_elephant.errors import Invalid, TooLarge
from box_elephant.skills import service
from box_elephant.skills.models import SkillVersion
from box_elephant.skills.parser import MAX_ZIP_BYTES, parse_skill_zip
from box_elephant.skills.schemas import (
    SkillFileInfo,
    SkillOut,
    SkillVersionOut,
    SkillVersionSummary,
)
from box_elephant.tenancy.scope import Scope, project_scope

router = APIRouter(prefix="/api/v1/skills")
ScopeDep = Annotated[Scope, Depends(project_scope)]


# Body limit for the two upload routes (the app-wide limit is lower; see app.py).
MAX_UPLOAD_BYTES = MAX_ZIP_BYTES + 64 * 1024  # multipart overhead


async def _read_upload(request: Request) -> bytes:
    """Check Content-Length before the form is parsed (parsing spools the body to disk)."""
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > MAX_UPLOAD_BYTES:
        raise TooLarge("skill is too large")
    async with request.form() as form:
        file = form.get("file")
        if not isinstance(file, UploadFile):
            raise Invalid("file field required")
        return await _read_zip(file)


async def _read_zip(file: UploadFile) -> bytes:
    # Stop at the limit instead of reading the whole part into memory.
    # (Starlette has already spooled the part to a temp file before the handler runs.)
    chunks: list[bytes] = []
    size = 0
    while chunk := await file.read(64 * 1024):
        size += len(chunk)
        if size > MAX_ZIP_BYTES:
            raise TooLarge("skill is too large")
        chunks.append(chunk)
    return b"".join(chunks)


async def _version_out(db: SessionDep, sv: SkillVersion) -> SkillVersionOut:
    files = [SkillFileInfo(path=p, size=s) for p, s in await service.list_files(db, sv.id)]
    return SkillVersionOut(
        skill_id=sv.skill_id,
        version=sv.version,
        content_hash=sv.content_hash,
        instructions=sv.instructions,
        files=files,
        has_scripts=any(f.path.startswith("scripts/") for f in files),
        size_bytes=sv.size_bytes,
        created_at=sv.created_at,
    )


@router.get("")
async def list_skills(db: SessionDep, scope: ScopeDep) -> list[SkillOut]:
    return [SkillOut.model_validate(s) for s in await service.list_skills(db, scope)]


@router.get("/{skill_id}")
async def get_skill(skill_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> SkillOut:
    return SkillOut.model_validate(await service.get_skill(db, scope, skill_id))


@router.post("", status_code=201)
async def create_skill(request: Request, db: SessionDep, scope: ScopeDep) -> SkillOut:
    parsed = parse_skill_zip(await _read_upload(request))
    return SkillOut.model_validate(await service.create_skill(db, scope, parsed))


@router.post("/{skill_id}/versions", status_code=201)
async def add_version(
    skill_id: uuid.UUID, request: Request, db: SessionDep, scope: ScopeDep
) -> Response:
    parsed = parse_skill_zip(await _read_upload(request))
    sv, created = await service.add_version(db, scope, skill_id, parsed)
    out = await _version_out(db, sv)
    return JSONResponse(out.model_dump(mode="json"), status_code=201 if created else 200)


@router.get("/{skill_id}/versions")
async def list_versions(
    skill_id: uuid.UUID, db: SessionDep, scope: ScopeDep
) -> list[SkillVersionSummary]:
    return [
        SkillVersionSummary.model_validate(v)
        for v in await service.list_versions(db, scope, skill_id)
    ]


@router.get("/{skill_id}/versions/{version}")
async def get_version(
    skill_id: uuid.UUID, version: int, db: SessionDep, scope: ScopeDep
) -> SkillVersionOut:
    return await _version_out(db, await service.load_skill_version(db, scope, skill_id, version))


@router.get("/{skill_id}/versions/{version}/files/{path:path}")
async def get_file(
    skill_id: uuid.UUID, version: int, path: str, db: SessionDep, scope: ScopeDep
) -> Response:
    sv = await service.load_skill_version(db, scope, skill_id, version)
    content = await service.read_skill_file(db, scope, sv.id, path)
    return Response(
        content,
        media_type="application/octet-stream",
        headers={"Content-Disposition": "attachment", "X-Content-Type-Options": "nosniff"},
    )


@router.delete("/{skill_id}", status_code=204)
async def delete_skill(skill_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> Response:
    await service.archive_skill(db, scope, skill_id)
    return Response(status_code=204)
