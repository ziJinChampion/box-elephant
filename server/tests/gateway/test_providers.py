import pytest
from sqlalchemy import select

from box_elephant.gateway.models import ModelProvider
from tests.factories import api_key_client, project_client

URL = "/api/v1/model-providers"
SECRET = "sk-plaintext-secret-123"
OPENAI = {"name": "oa", "type": "openai", "secret": SECRET}


async def _row(db, provider_id) -> ModelProvider:
    db.expire_all()
    return (
        await db.execute(select(ModelProvider).where(ModelProvider.id == provider_id))
    ).scalar_one()


async def test_create_openai_provider_hides_and_encrypts_secret(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json=OPENAI)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["has_secret"] is True
    assert "secret" not in body and "secret_enc" not in body
    assert set(body) == {"id", "name", "type", "base_url", "has_secret", "created_at"}
    row = await _row(db, body["id"])
    assert row.secret_enc is not None and row.secret_enc.startswith("v1:")
    assert SECRET not in row.secret_enc
    assert SECRET not in (await c.get(URL)).text


@pytest.mark.parametrize(
    ("payload", "status"),
    [
        ({"type": "openai"}, 422),
        ({"type": "openai", "secret": "k", "base_url": "https://h.example.com/"}, 422),
        ({"type": "anthropic"}, 422),
        ({"type": "openai_compatible", "secret": "k"}, 422),
        ({"type": "openai_compatible", "base_url": "https://h.example.com/v1"}, 201),
        ({"type": "nope", "secret": "k"}, 422),
    ],
)
async def test_type_rules(app, db, payload, status):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json={"name": "p", **payload})
    assert resp.status_code == status, resp.text
    if status == 201:
        assert resp.json()["has_secret"] is False
        assert resp.json()["base_url"] == "https://h.example.com/v1"


@pytest.mark.parametrize("url", ["https://user:pass@h/", "file:///etc/passwd", "gopher://h/"])
async def test_base_url_validation(app, db, url):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json={"name": "p", "type": "openai_compatible", "base_url": url})
    assert resp.status_code == 422, resp.text


async def test_name_rules(app, db):
    c, _ = await project_client(app, db)
    assert (await c.post(URL, json={**OPENAI, "name": "   "})).status_code == 422
    assert (await c.post(URL, json={**OPENAI, "name": "x" * 101})).status_code == 422
    first = await c.post(URL, json=OPENAI)
    assert first.status_code == 201
    dup = await c.post(URL, json=OPENAI)
    assert dup.status_code == 409 and dup.json() == {"detail": "name already exists"}
    assert (await c.delete(f"{URL}/{first.json()['id']}")).status_code == 204
    assert (await c.post(URL, json=OPENAI)).status_code == 201


async def test_patch_rotates_secret_and_rejects_immutable_fields(app, db):
    c, _ = await project_client(app, db)
    pid = (await c.post(URL, json=OPENAI)).json()["id"]
    before = (await _row(db, pid)).secret_enc
    resp = await c.patch(f"{URL}/{pid}", json={"secret": "sk-new", "name": "renamed"})
    assert resp.status_code == 200 and resp.json()["name"] == "renamed"
    assert (await _row(db, pid)).secret_enc != before
    assert (await c.patch(f"{URL}/{pid}", json={"type": "anthropic"})).status_code == 422
    resp = await c.patch(f"{URL}/{pid}", json={"base_url": "https://h.example.com/"})
    assert resp.status_code == 422
    # rename into an existing name conflicts
    await c.post(URL, json={**OPENAI, "name": "other"})
    assert (await c.patch(f"{URL}/{pid}", json={"name": "other"})).status_code == 409


async def test_delete_archives_and_wipes_secret(app, db):
    c, _ = await project_client(app, db)
    pid = (await c.post(URL, json=OPENAI)).json()["id"]
    assert (await c.delete(f"{URL}/{pid}")).status_code == 204
    assert pid not in [p["id"] for p in (await c.get(URL)).json()]
    assert (await c.patch(f"{URL}/{pid}", json={"name": "x"})).status_code == 404
    assert (await c.delete(f"{URL}/{pid}")).status_code == 404
    row = await _row(db, pid)
    assert row.archived_at is not None and row.secret_enc is None


async def test_delete_with_models_is_409(app, db):
    c, _ = await project_client(app, db)
    pid = (await c.post(URL, json=OPENAI)).json()["id"]
    model = await c.post("/api/v1/models", json={"provider_id": pid, "name": "m", "model_id": "x"})
    assert model.status_code == 201
    resp = await c.delete(f"{URL}/{pid}")
    assert resp.status_code == 409 and resp.json() == {"detail": "provider has models"}
    assert (await c.delete(f"/api/v1/models/{model.json()['id']}")).status_code == 204
    assert (await c.delete(f"{URL}/{pid}")).status_code == 204


async def test_api_key_can_manage_registry(app, db):
    owner, _ = await project_client(app, db)
    key_client = await api_key_client(app, owner)
    assert (await key_client.post(URL, json=OPENAI)).status_code == 201


async def test_base_url_max_length(app, db):
    c, _ = await project_client(app, db)
    url = "https://h.example.com/" + "a" * (2049 - len("https://h.example.com/"))
    assert len(url) == 2049
    body = {"name": "p", "type": "openai_compatible", "base_url": url}
    assert (await c.post(URL, json=body)).status_code == 422
    assert (await c.post(URL, json={**body, "base_url": url[:-1]})).status_code == 201
