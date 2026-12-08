from urllib.parse import parse_qs, urlparse

from tests.factories import project_client


async def _org_id(client) -> str:
    return (await client.get("/api/v1/auth/me")).json()["orgs"][0]["id"]


async def _invite(owner, org_id, email, role="member") -> str:
    resp = await owner.post(f"/api/v1/orgs/{org_id}/invites", json={"email": email, "role": role})
    assert resp.status_code == 201
    return parse_qs(urlparse(resp.json()["invite_url"]).query)["token"][0]


async def test_owner_creates_lists_and_deletes_project(app, db):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    created = await owner.post(f"/api/v1/orgs/{org}/projects", json={"name": "staging"})
    assert created.status_code == 201
    names = [p["name"] for p in (await owner.get(f"/api/v1/orgs/{org}/projects")).json()]
    assert sorted(names) == ["Default", "staging"]
    dup = await owner.post(f"/api/v1/orgs/{org}/projects", json={"name": "staging"})
    assert dup.status_code == 409
    pid = created.json()["id"]
    assert (await owner.delete(f"/api/v1/orgs/{org}/projects/{pid}")).status_code == 204


async def test_deleting_project_cascades_its_api_keys(app, db):
    from sqlalchemy import func, select

    from box_elephant.tenancy.models import ApiKey

    owner, project = await project_client(app, db)
    await owner.post("/api/v1/api-keys", json={"name": "k"})
    org = await _org_id(owner)
    await owner.delete(f"/api/v1/orgs/{org}/projects/{project.id}")
    assert (await db.execute(select(func.count()).select_from(ApiKey))).scalar_one() == 0


async def test_other_org_is_404_not_403(app, db):
    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    org_b = await _org_id(b)
    assert (await a.get(f"/api/v1/orgs/{org_b}/projects")).status_code == 404
    assert (await a.get(f"/api/v1/orgs/{org_b}/members")).status_code == 404


async def test_project_of_other_org_cannot_be_deleted_via_own_org_path(app, db):
    a, _ = await project_client(app, db)
    _, project_b = await project_client(app, db)
    org_a = await _org_id(a)
    resp = await a.delete(f"/api/v1/orgs/{org_a}/projects/{project_b.id}")
    assert resp.status_code == 404


async def test_invite_new_user_flow(app, db, client):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    token = await _invite(owner, org, "New@Example.com")
    resp = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert resp.status_code == 200
    me = (await client.get("/api/v1/auth/me")).json()
    assert me["user"]["email"] == "new@example.com"
    assert me["orgs"][0]["role"] == "member"
    # 邀请只能用一次
    again = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert again.status_code == 404


async def test_invite_existing_user_requires_their_password(app, db, client):
    owner, _ = await project_client(app, db)
    await project_client(app, db, email="existing@example.com")
    org = await _org_id(owner)
    token = await _invite(owner, org, "existing@example.com")
    bad = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "wrong-password"}
    )
    assert bad.status_code == 401
    ok = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert ok.status_code == 200
    assert len((await client.get("/api/v1/auth/me")).json()["orgs"]) == 2


async def test_expired_invite_is_404(app, db, client):
    from sqlalchemy import func, update

    from box_elephant.tenancy.models import Invite

    owner, _ = await project_client(app, db)
    token = await _invite(owner, await _org_id(owner), "late@example.com")
    await db.execute(update(Invite).values(expires_at=func.now() - func.make_interval(0, 0, 0, 1)))
    await db.commit()
    resp = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert resp.status_code == 404


async def test_inviting_existing_member_is_409_and_bad_role_is_422(app, db):
    owner, _ = await project_client(app, db, email="boss@example.com")
    org = await _org_id(owner)
    dup = await owner.post(
        f"/api/v1/orgs/{org}/invites", json={"email": "boss@example.com", "role": "member"}
    )
    assert dup.status_code == 409
    bad = await owner.post(
        f"/api/v1/orgs/{org}/invites", json={"email": "x@example.com", "role": "admin"}
    )
    assert bad.status_code == 422


async def test_member_cannot_manage_org(app, db):
    from box_elephant.tenancy.models import Org

    owner, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    base = f"/api/v1/orgs/{org.id}"
    assert (await member.get(f"{base}/projects")).status_code == 200
    assert (await member.post(f"{base}/projects", json={"name": "x"})).status_code == 403
    assert (
        await member.post(f"{base}/invites", json={"email": "y@example.com", "role": "member"})
    ).status_code == 403


async def test_cannot_remove_last_owner(app, db):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    me = (await owner.get("/api/v1/auth/me")).json()["user"]["id"]
    resp = await owner.delete(f"/api/v1/orgs/{org}/members/{me}")
    assert resp.status_code == 409
    assert resp.json() == {"detail": "org must keep at least one owner"}


async def test_removed_member_loses_access_immediately(app, db):
    from box_elephant.tenancy.models import Org

    owner, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    member_id = (await member.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await owner.delete(f"/api/v1/orgs/{org.id}/members/{member_id}")).status_code == 204
    assert (await member.get("/api/v1/auth/me")).status_code == 401


async def test_signup_disabled_by_default(client):
    resp = await client.post(
        "/api/v1/auth/signup",
        json={"email": "a@example.com", "password": "password123", "org_name": "Acme"},
    )
    assert resp.status_code == 403


async def test_signup_when_enabled_creates_isolated_org(app, db, client, monkeypatch):
    from box_elephant.settings import get_settings

    monkeypatch.setenv("BE_ALLOW_SIGNUP", "true")
    get_settings.cache_clear()
    try:
        await project_client(app, db, email="first@example.com")
        body = {"email": "a@example.com", "password": "password123", "org_name": "Acme"}
        assert (await client.post("/api/v1/auth/signup", json=body)).status_code == 201
        me = (await client.get("/api/v1/auth/me")).json()
        assert [o["name"] for o in me["orgs"]] == ["Acme"]
        assert me["orgs"][0]["role"] == "owner"
        client.cookies.clear()
        assert (await client.post("/api/v1/auth/signup", json=body)).status_code == 409
    finally:
        monkeypatch.delenv("BE_ALLOW_SIGNUP")
        get_settings.cache_clear()
