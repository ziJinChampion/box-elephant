from tests.factories import api_key_client, project_client

URL = "/api/v1/api-keys"


async def test_create_returns_plaintext_once_and_stores_hash(app, db):
    from sqlalchemy import select

    from box_elephant.tenancy.models import ApiKey

    c, _ = await project_client(app, db)
    created = (await c.post(URL, json={"name": "ci"})).json()
    assert created["key"].startswith("be_")
    assert created["prefix"] == created["key"][:8]
    row = (await db.execute(select(ApiKey))).scalar_one()
    assert row.key_hash != created["key"] and len(row.key_hash) == 64
    listed = (await c.get(URL)).json()
    assert len(listed) == 1 and "key" not in listed[0]


async def test_api_key_authenticates_and_updates_last_used(app, db):
    owner, _ = await project_client(app, db)
    await owner.post(URL, json={"name": "seed"})
    key_client = await api_key_client(app, owner)
    # API key 是 member 角色，管理 key 的路由要求 owner：鉴权通过但被拒
    assert (await key_client.get(URL)).status_code == 403
    listed = (await owner.get(URL)).json()
    assert any(k["last_used_at"] is not None for k in listed)


async def test_deleted_api_key_is_401(app, db):
    owner, _ = await project_client(app, db)
    key_client = await api_key_client(app, owner)
    key_id = [k for k in (await owner.get(URL)).json()][0]["id"]
    assert (await owner.delete(f"{URL}/{key_id}")).status_code == 204
    assert (await key_client.get(URL)).status_code == 401


async def test_api_key_ignores_project_header(app, db):
    owner_a, _ = await project_client(app, db)
    _, project_b = await project_client(app, db)
    key_client = await api_key_client(app, owner_a)
    # 带着别的 project 的头也不会越权：仍然落在 key 自己的 project，得到 403 而不是别人的数据
    resp = await key_client.get(URL, headers={"X-Project-Id": str(project_b.id)})
    assert resp.status_code == 403


async def test_name_validation(app, db):
    c, _ = await project_client(app, db)
    assert (await c.post(URL, json={"name": ""})).status_code == 422
    assert (await c.post(URL, json={"name": "x" * 101})).status_code == 422


async def test_create_api_key_requires_live_membership(app, db):
    import pytest
    from sqlalchemy import delete, func, select

    from box_elephant.tenancy import service
    from box_elephant.tenancy.models import ApiKey, Membership

    _, project = await project_client(app, db)
    user_id = (
        await db.execute(select(Membership.user_id).where(Membership.org_id == project.org_id))
    ).scalar_one()
    # A request that passed project_scope before the member was removed holds a stale Scope.
    await db.execute(delete(Membership).where(Membership.user_id == user_id))
    await db.commit()
    with pytest.raises(service.NotFound):
        await service.create_api_key(db, project.org_id, project.id, "stale", user_id)
    await db.rollback()
    assert (await db.execute(select(func.count()).select_from(ApiKey))).scalar_one() == 0
