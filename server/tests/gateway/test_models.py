import asyncio
import uuid

import httpx
import pytest

from box_elephant.gateway import service
from box_elephant.tenancy.scope import Principal, Scope
from tests.factories import project_client

URL = "/api/v1/models"
PROVIDERS = "/api/v1/model-providers"


def _scope(project) -> Scope:
    return Scope(project.id, project.org_id, "owner", Principal(None, None))


async def _provider(c, name="p") -> str:
    resp = await c.post(
        PROVIDERS,
        json={"name": name, "type": "openai_compatible", "base_url": "https://h.example.com/v1"},
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def _model(c, provider_id, name, **extra) -> str:
    resp = await c.post(
        URL, json={"provider_id": provider_id, "name": name, "model_id": "x", **extra}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def test_create_and_list(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    backup = await _model(c, pid, "backup")
    resp = await c.post(
        URL, json={"provider_id": pid, "name": "main", "model_id": "gpt-x", "fallbacks": [backup]}
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert set(body) == {"id", "name", "provider_id", "model_id", "fallbacks", "created_at"}
    assert body["fallbacks"] == [backup] and body["provider_id"] == pid
    listed = (await c.get(URL)).json()
    assert [m["name"] for m in listed] == ["backup", "main"]


@pytest.mark.parametrize(
    ("name", "status"),
    [
        ("my model", 422),
        ("模型", 422),
        ("", 422),
        ("-x", 422),
        ("a" * 101, 422),
        ("gpt-4o", 201),
        ("claude:latest", 201),
        ("a.b_c", 201),
    ],
)
async def test_model_name_rules(app, db, name, status):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    resp = await c.post(URL, json={"provider_id": pid, "name": name, "model_id": "x"})
    assert resp.status_code == status, resp.text


async def test_model_id_length_and_name_conflict(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    body = {"provider_id": pid, "name": "m"}
    assert (await c.post(URL, json={**body, "model_id": ""})).status_code == 422
    assert (await c.post(URL, json={**body, "model_id": "x" * 201})).status_code == 422
    await _model(c, pid, "m")
    dup = await c.post(URL, json={**body, "model_id": "x"})
    assert dup.status_code == 409 and dup.json() == {"detail": "name already exists"}


async def test_provider_from_other_project_is_422_provider_not_found(app, db):
    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    other = await _provider(b)
    body = {"name": "m", "model_id": "x"}
    r1 = await a.post(URL, json={**body, "provider_id": other})
    r2 = await a.post(URL, json={**body, "provider_id": str(uuid.uuid4())})
    assert r1.status_code == r2.status_code == 422
    assert r1.json() == r2.json() == {"detail": "provider not found"}


@pytest.mark.parametrize("case", ["too_many", "duplicate", "self", "missing", "other_project"])
async def test_fallback_rules(app, db, case):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    ids = [await _model(c, pid, f"f{i}") for i in range(4)]
    if case == "too_many":
        fallbacks, detail = ids, "too many fallbacks"
    elif case == "duplicate":
        fallbacks, detail = [ids[0], ids[0]], "duplicate fallback"
    elif case == "self":
        resp = await c.patch(f"{URL}/{ids[0]}", json={"fallbacks": [ids[0]]})
        assert resp.status_code == 422
        assert resp.json() == {"detail": "model cannot be its own fallback"}
        return
    elif case == "missing":
        fallbacks, detail = [str(uuid.uuid4())], "fallback model not found"
    else:
        other, _ = await project_client(app, db)
        fallbacks = [await _model(other, await _provider(other), "o")]
        detail = "fallback model not found"
    resp = await c.post(
        URL, json={"provider_id": pid, "name": "main", "model_id": "x", "fallbacks": fallbacks}
    )
    assert resp.status_code == 422 and resp.json() == {"detail": detail}
    resp = await c.patch(f"{URL}/{ids[0]}", json={"fallbacks": fallbacks})
    assert resp.status_code == 422


async def test_archived_model_is_not_a_valid_fallback(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    gone = await _model(c, pid, "gone")
    assert (await c.delete(f"{URL}/{gone}")).status_code == 204
    resp = await c.post(
        URL, json={"provider_id": pid, "name": "main", "model_id": "x", "fallbacks": [gone]}
    )
    assert resp.json() == {"detail": "fallback model not found"}


async def test_delete_model_used_as_fallback_is_409(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    backup = await _model(c, pid, "backup")
    main = await _model(c, pid, "main", fallbacks=[backup])
    resp = await c.delete(f"{URL}/{backup}")
    assert resp.status_code == 409 and resp.json() == {"detail": "model is used as a fallback"}
    assert (await c.patch(f"{URL}/{main}", json={"fallbacks": []})).status_code == 200
    assert (await c.delete(f"{URL}/{backup}")).status_code == 204
    assert backup not in [m["id"] for m in (await c.get(URL)).json()]
    assert (await c.patch(f"{URL}/{backup}", json={"name": "x"})).status_code == 404


async def test_immutable_fields(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    mid = await _model(c, pid, "m")
    assert (await c.patch(f"{URL}/{mid}", json={"model_id": "y"})).status_code == 422
    assert (await c.patch(f"{URL}/{mid}", json={"provider_id": pid})).status_code == 422
    resp = await c.patch(f"{URL}/{mid}", json={"name": "renamed"})
    assert resp.status_code == 200 and resp.json()["name"] == "renamed"


async def test_patch_duplicate_name_with_fallbacks_is_409(app, db):
    c, _ = await project_client(app, db)
    pid = await _provider(c)
    backup = await _model(c, pid, "backup")
    await _model(c, pid, "taken")
    mid = await _model(c, pid, "m")
    resp = await c.patch(f"{URL}/{mid}", json={"name": "taken", "fallbacks": [backup]})
    assert resp.status_code == 409 and resp.json() == {"detail": "name already exists"}


async def _racing(c, db, hold, request) -> httpx.Response:
    """Run `hold` (an archive, left uncommitted so it keeps its row lock), start `request`,
    then commit: the request must wait for the lock and see the archived row."""
    await hold
    task = asyncio.create_task(request)
    try:
        await asyncio.sleep(0.2)
        assert not task.done()  # blocked on the row lock
    finally:
        await db.commit()
    return await task


async def test_create_model_waits_for_concurrent_provider_archive(app, db):
    c, project = await project_client(app, db)
    pid = await _provider(c)
    hold = service.archive_provider(db, _scope(project), uuid.UUID(pid))
    resp = await _racing(
        c, db, hold, c.post(URL, json={"provider_id": pid, "name": "m", "model_id": "x"})
    )
    assert resp.status_code == 422 and resp.json() == {"detail": "provider not found"}


async def test_fallback_reference_waits_for_concurrent_model_archive(app, db):
    c, project = await project_client(app, db)
    pid = await _provider(c)
    gone = await _model(c, pid, "gone")
    hold = service.archive_model(db, _scope(project), uuid.UUID(gone))
    body = {"provider_id": pid, "name": "main", "model_id": "x", "fallbacks": [gone]}
    resp = await _racing(c, db, hold, c.post(URL, json=body))
    assert resp.status_code == 422 and resp.json() == {"detail": "fallback model not found"}
