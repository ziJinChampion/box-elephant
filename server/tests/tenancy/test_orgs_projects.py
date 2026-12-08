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
    assert bad.json() == {"detail": "invalid credentials"}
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


async def _accept(client, token, password="password123"):
    return await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": password}
    )


async def test_accept_invite_password_guessing_is_throttled(app, db, client):
    owner, _ = await project_client(app, db)
    await project_client(app, db, email="victim@example.com")
    token = await _invite(owner, await _org_id(owner), "victim@example.com")
    for _ in range(10):
        resp = await _accept(client, token, "wrong-password")
        assert resp.status_code == 401
        assert resp.json() == {"detail": "invalid credentials"}
    assert (await _accept(client, token, "wrong-password")).status_code == 429
    assert (await _accept(client, token)).status_code == 429


async def test_accept_invite_and_login_share_the_throttle(app, db, client):
    owner, _ = await project_client(app, db)
    await project_client(app, db, email="victim@example.com")
    token = await _invite(owner, await _org_id(owner), "victim@example.com")
    bad = {"email": "victim@example.com", "password": "wrong-password"}
    for _ in range(5):
        assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 401
    for _ in range(5):
        assert (await _accept(client, token, "wrong-password")).status_code == 401
    assert (await _accept(client, token, "wrong-password")).status_code == 429
    assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 429


async def test_removed_member_cannot_rejoin_with_pending_invite(app, db, client):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    first = await _invite(owner, org, "m@example.com")
    second = await _invite(owner, org, "m@example.com")
    assert (await _accept(client, first)).status_code == 200
    member_id = (await client.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await owner.delete(f"/api/v1/orgs/{org}/members/{member_id}")).status_code == 204
    resp = await _accept(client, second)
    assert resp.status_code == 404
    assert resp.json() == {"detail": "invite not found"}


async def test_removing_an_owner_revokes_all_pending_invites(app, db, client):
    from box_elephant.tenancy.models import Org

    a, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    b, _ = await project_client(app, db, role="owner", org=org)
    token = await _invite(b, str(org.id), "fresh@example.com")
    b_id = (await b.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await a.delete(f"/api/v1/orgs/{org.id}/members/{b_id}")).status_code == 204
    assert (await _accept(client, token)).status_code == 404


async def test_accept_invite_when_already_member_is_idempotent(app, db, client):
    from sqlalchemy import func, select

    from box_elephant.tenancy.models import Membership

    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    first = await _invite(owner, org, "twice@example.com")
    second = await _invite(owner, org, "twice@example.com")
    assert (await _accept(client, first)).status_code == 200
    assert (await _accept(client, second)).status_code == 200
    count = (
        await db.execute(
            select(func.count()).select_from(Membership).where(Membership.org_id == org)
        )
    ).scalar_one()
    assert count == 2  # owner + the invitee, no duplicate


async def test_remove_unknown_or_foreign_member_is_404(app, db):
    import uuid

    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    org_a = await _org_id(a)
    b_id = (await b.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await a.delete(f"/api/v1/orgs/{org_a}/members/{uuid.uuid4()}")).status_code == 404
    assert (await a.delete(f"/api/v1/orgs/{org_a}/members/{b_id}")).status_code == 404


async def test_remove_one_of_two_owners_is_204(app, db):
    from box_elephant.tenancy.models import Org

    a, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    b, _ = await project_client(app, db, role="owner", org=org)
    b_id = (await b.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await a.delete(f"/api/v1/orgs/{org.id}/members/{b_id}")).status_code == 204


async def test_concurrent_mutual_owner_removal_keeps_one_owner(app, db):
    import asyncio

    from sqlalchemy import func, select

    from box_elephant.tenancy.models import Membership, Org

    a, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    b, _ = await project_client(app, db, role="owner", org=org)
    org_id = org.id
    a_id = (await a.get("/api/v1/auth/me")).json()["user"]["id"]
    b_id = (await b.get("/api/v1/auth/me")).json()["user"]["id"]
    ra, rb = await asyncio.gather(
        a.delete(f"/api/v1/orgs/{org_id}/members/{b_id}"),
        b.delete(f"/api/v1/orgs/{org_id}/members/{a_id}"),
    )
    codes = sorted([ra.status_code, rb.status_code])
    assert codes[0] in (204, 401, 404) and codes[1] in (204, 401, 404, 409), codes
    assert 500 not in codes
    db.expire_all()
    owners = (
        await db.execute(
            select(func.count())
            .select_from(Membership)
            .where(Membership.org_id == org_id, Membership.role == "owner")
        )
    ).scalar_one()
    assert owners >= 1


async def test_signup_disabled_body(client):
    resp = await client.post(
        "/api/v1/auth/signup",
        json={"email": "a@example.com", "password": "password123", "org_name": "Acme"},
    )
    assert resp.status_code == 403
    assert resp.json() == {"detail": "signup is disabled"}


async def test_invite_url_and_expiry(app, db):
    from datetime import UTC, datetime, timedelta

    from box_elephant.settings import get_settings

    owner, _ = await project_client(app, db)
    resp = await owner.post(
        f"/api/v1/orgs/{await _org_id(owner)}/invites",
        json={"email": "z@example.com", "role": "member"},
    )
    body = resp.json()
    assert body["invite_url"].startswith(get_settings().base_url + "/accept-invite?token=")
    expires = datetime.fromisoformat(body["expires_at"])
    assert abs(expires - (datetime.now(UTC) + timedelta(days=7))) < timedelta(minutes=1)


async def test_removed_owner_api_keys_stop_working(app, db):
    from box_elephant.tenancy.models import Org
    from tests.factories import api_key_client

    a, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    b, _ = await project_client(app, db, role="owner", org=org)
    key_a = await api_key_client(app, a)
    key_b = await api_key_client(app, b)
    # API keys reach the route and are refused there (owner-only), not at authentication.
    assert (await key_b.get("/api/v1/api-keys")).status_code == 403
    b_id = (await b.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await a.delete(f"/api/v1/orgs/{org.id}/members/{b_id}")).status_code == 204
    assert (await key_b.get("/api/v1/api-keys")).status_code == 401
    assert (await key_a.get("/api/v1/api-keys")).status_code == 403


async def test_removing_member_keeps_their_keys_in_other_orgs(app, db):
    import uuid

    from box_elephant.tenancy.models import Membership, Org, Project
    from tests.factories import _new_client, api_key_client

    u_in_x, project_x = await project_client(app, db)
    org_x = await db.get(Org, project_x.org_id)
    other_owner, _ = await project_client(app, db, role="owner", org=org_x)
    u_id = (await u_in_x.get("/api/v1/auth/me")).json()["user"]["id"]

    org_y = Org(name="Y")
    db.add(org_y)
    await db.flush()
    project_y = Project(org_id=org_y.id, name="Default")
    db.add_all([project_y, Membership(org_id=org_y.id, user_id=uuid.UUID(u_id), role="owner")])
    await db.commit()
    u_in_y = _new_client(app)
    u_in_y.cookies = u_in_x.cookies
    u_in_y.headers["X-Project-Id"] = str(project_y.id)

    key_x = await api_key_client(app, u_in_x)
    key_y = await api_key_client(app, u_in_y)
    assert (await other_owner.delete(f"/api/v1/orgs/{org_x.id}/members/{u_id}")).status_code == 204
    assert (await key_x.get("/api/v1/api-keys")).status_code == 401
    assert (await key_y.get("/api/v1/api-keys")).status_code == 403
