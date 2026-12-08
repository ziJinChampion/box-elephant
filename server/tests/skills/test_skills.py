import asyncio
import os
import uuid
from tempfile import SpooledTemporaryFile

import pytest
from sqlalchemy import func, select
from starlette import formparsers

from box_elephant.errors import NotFound
from box_elephant.skills import routes, service
from box_elephant.skills.models import Skill, SkillVersion
from box_elephant.tenancy.scope import Principal, Scope
from tests.factories import project_client
from tests.skills.helpers import make_skill_zip

URL = "/api/v1/skills"


def up(data: bytes):
    return {"file": ("s.zip", data, "application/zip")}


async def _upload(c, **kw):
    resp = await c.post(URL, files=up(make_skill_zip(**kw)))
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_upload_creates_skill_v1(app, db):
    c, _ = await project_client(app, db)
    body = await _upload(c)
    assert set(body) == {"id", "name", "description", "current_version", "created_at"}
    assert (body["name"], body["description"], body["current_version"]) == (
        "my-skill",
        "Does things",
        1,
    )
    assert (await c.get(f"{URL}/{body['id']}")).json() == body
    assert [s["id"] for s in (await c.get(URL)).json()] == [body["id"]]


async def test_duplicate_name_is_409_and_reusable_after_archive(app, db):
    c, _ = await project_client(app, db)
    first = await _upload(c)
    resp = await c.post(URL, files=up(make_skill_zip()))
    assert resp.status_code == 409
    assert (await c.delete(f"{URL}/{first['id']}")).status_code == 204
    assert (await c.get(f"{URL}/{first['id']}")).status_code == 404
    assert (await c.get(URL)).json() == []
    assert (await c.post(URL, files=up(make_skill_zip()))).status_code == 201


async def test_new_version_advances_current_and_updates_description(app, db):
    c, _ = await project_client(app, db)
    s = await _upload(c)
    resp = await c.post(
        f"{URL}/{s['id']}/versions", files=up(make_skill_zip(description="Newer", body="v2"))
    )
    assert resp.status_code == 201, resp.text
    v = resp.json()
    assert v["version"] == 2 and v["instructions"] == "v2" and v["skill_id"] == s["id"]
    cur = (await c.get(f"{URL}/{s['id']}")).json()
    assert cur["current_version"] == 2 and cur["description"] == "Newer"


async def test_identical_content_returns_200_without_new_version(app, db):
    c, _ = await project_client(app, db)
    s = await _upload(c)
    resp = await c.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip()))
    assert resp.status_code == 200, resp.text
    assert resp.json()["version"] == 1
    assert len((await c.get(f"{URL}/{s['id']}/versions")).json()) == 1


async def test_version_name_mismatch_is_422(app, db):
    c, _ = await project_client(app, db)
    s = await _upload(c)
    resp = await c.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip(name="other")))
    assert resp.status_code == 422
    assert resp.json() == {"detail": "skill name mismatch"}


async def test_oversized_upload_is_413(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, files=up(os.urandom(6 * 1024 * 1024)))
    assert resp.status_code == 413
    assert resp.json() == {"detail": "skill is too large"}


async def test_not_a_zip_is_422(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, files=up(b"hello"))
    assert resp.status_code == 422
    assert resp.json() == {"detail": "not a valid zip file"}


async def test_version_listing_and_detail(app, db):
    c, _ = await project_client(app, db)
    s = await _upload(c, extra={"scripts/run.sh": b"echo hi", "ref.md": b"abc"})
    await c.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip(body="v2")))
    listing = (await c.get(f"{URL}/{s['id']}/versions")).json()
    assert [v["version"] for v in listing] == [2, 1]
    assert "instructions" not in listing[0]
    v1 = (await c.get(f"{URL}/{s['id']}/versions/1")).json()
    assert v1["has_scripts"] is True
    assert {(f["path"], f["size"]) for f in v1["files"]} >= {("scripts/run.sh", 7), ("ref.md", 3)}
    assert set(v1) == {
        "skill_id", "version", "content_hash", "instructions", "files", "has_scripts",
        "size_bytes", "created_at",
    }  # fmt: skip
    v2 = (await c.get(f"{URL}/{s['id']}/versions/2")).json()
    assert v2["has_scripts"] is False
    assert (await c.get(f"{URL}/{s['id']}/versions/9")).status_code == 404


async def test_file_download_headers_and_bytes(app, db):
    c, _ = await project_client(app, db)
    content = b"<html><script>alert(1)</script>\x00\xff"
    s = await _upload(c, extra={"references/guide.md": content})
    resp = await c.get(f"{URL}/{s['id']}/versions/1/files/references/guide.md")
    assert resp.status_code == 200
    assert resp.content == content
    assert resp.headers["content-type"] == "application/octet-stream"
    assert resp.headers["content-disposition"] == "attachment"
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert (await c.get(f"{URL}/{s['id']}/versions/1/files/nope.md")).status_code == 404


async def test_child_routes_are_invisible_from_other_project(app, db):
    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    s = await _upload(a)
    for path in ("/versions", "/versions/1", "/versions/1/files/SKILL.md"):
        assert (await b.get(f"{URL}/{s['id']}{path}")).status_code == 404, path
    assert (
        await b.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip()))
    ).status_code == 404
    assert (await b.delete(f"{URL}/{s['id']}")).status_code == 404


async def test_concurrent_version_uploads_get_distinct_versions(app, db):
    c, _ = await project_client(app, db)
    s = await _upload(c)
    r = await asyncio.gather(
        c.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip(body="x"))),
        c.post(f"{URL}/{s['id']}/versions", files=up(make_skill_zip(body="y"))),
    )
    assert [x.status_code for x in r] == [201, 201], [x.text for x in r]
    assert sorted(x.json()["version"] for x in r) == [2, 3]


async def test_load_skill_version_and_read_file(app, db):
    a, pa = await project_client(app, db)
    b, pb = await project_client(app, db)
    s = await _upload(a, extra={"ref/x.txt": b"data"})
    row = (await db.execute(select(Skill).where(Skill.id == uuid.UUID(s["id"])))).scalar_one()
    principal = Principal(uuid.uuid4(), None)
    scope_a = Scope(pa.id, pa.org_id, "owner", principal)
    scope_b = Scope(pb.id, pb.org_id, "owner", principal)
    sv = await service.load_skill_version(db, scope_a, row.id, None)
    assert sv.version == 1
    assert (await service.load_skill_version(db, scope_a, row.id, 1)).id == sv.id
    assert await service.read_skill_file(db, scope_a, sv.id, "ref/x.txt") == b"data"
    with pytest.raises(NotFound):
        await service.read_skill_file(db, scope_a, sv.id, "missing")
    with pytest.raises(NotFound):
        await service.load_skill_version(db, scope_a, row.id, 7)
    with pytest.raises(NotFound):
        await service.load_skill_version(db, scope_b, row.id, None)
    with pytest.raises(NotFound):
        await service.read_skill_file(db, scope_b, sv.id, "SKILL.md")
    assert (await db.execute(select(func.count()).select_from(SkillVersion))).scalar_one() == 1


async def test_huge_content_length_is_413_before_parsing(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(
        URL, files=up(make_skill_zip()), headers={"Content-Length": str(10 * 1024**3)}
    )
    assert resp.status_code == 413
    assert resp.json() == {"detail": "skill is too large"}


async def test_missing_file_field_is_422(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, data={"other": "x"})
    assert resp.status_code == 422


async def _chunks(data: bytes, sent: list[int]):
    for i in range(0, len(data), 64 * 1024):
        sent.append(len(data[i : i + 64 * 1024]))
        yield data[i : i + 64 * 1024]


async def test_chunked_oversized_upload_is_413_and_cleans_up(app, db, monkeypatch):
    c, _ = await project_client(app, db)
    spooled: list[SpooledTemporaryFile[bytes]] = []

    def tracking_spool(*args, **kwargs):
        spooled.append(SpooledTemporaryFile(*args, **kwargs))
        return spooled[-1]

    parsed: list[bytes] = []
    monkeypatch.setattr(formparsers, "SpooledTemporaryFile", tracking_spool)
    monkeypatch.setattr(routes, "parse_skill_zip", parsed.append)
    req = c.build_request("POST", URL, files=up(os.urandom(6 * 1024 * 1024)))
    sent: list[int] = []
    # No Content-Length: only counting the received bytes can stop it.
    resp = await c.post(
        URL,
        content=_chunks(req.read(), sent),
        headers={"Content-Type": req.headers["Content-Type"]},
    )
    assert resp.status_code == 413
    assert resp.json() == {"detail": "request body too large"}
    assert sum(sent) <= routes.MAX_UPLOAD_BYTES + 64 * 1024  # stopped reading at the cap
    assert parsed == []
    assert spooled and all(f.closed for f in spooled)
    assert (await db.execute(select(func.count()).select_from(Skill))).scalar_one() == 0


async def test_upload_above_global_body_limit_is_accepted(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, files=up(make_skill_zip(extra={"big.bin": os.urandom(3 * 1024**2)})))
    assert resp.status_code == 201, resp.text
