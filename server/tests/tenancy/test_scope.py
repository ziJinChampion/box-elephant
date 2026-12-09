import uuid

import pytest

from tests.factories import project_client

URL = "/api/v1/api-keys"


async def test_cookie_without_project_header_is_400(app, db):
    c, _ = await project_client(app, db)
    del c.headers["X-Project-Id"]
    resp = await c.get(URL)
    assert resp.status_code == 400
    assert resp.json() == {"detail": "X-Project-Id header required"}


@pytest.mark.parametrize("kind", ["garbage", "nonexistent", "other_org"])
async def test_bad_project_header_is_uniform_404(app, db, kind):
    c, _ = await project_client(app, db)
    _, other_project = await project_client(app, db)
    value = {
        "garbage": "not-a-uuid",
        "nonexistent": str(uuid.uuid4()),
        "other_org": str(other_project.id),
    }[kind]
    resp = await c.get(URL, headers={"X-Project-Id": value})
    assert resp.status_code == 404
    assert resp.json() == {"detail": "project not found"}


async def test_no_credentials_is_401(client):
    assert (await client.get(URL)).status_code == 401


@pytest.mark.parametrize(
    "header", ["Bearer", "Bearer be_doesnotexist", "Basic abc", "be_nobearer", "Bearer  "]
)
async def test_malformed_or_unknown_api_key_is_401(client, header):
    resp = await client.get(URL, headers={"Authorization": header})
    assert resp.status_code == 401


async def test_expired_session_is_401(app, db):
    from sqlalchemy import func, update

    from box_elephant.tenancy.models import Session

    c, _ = await project_client(app, db)
    await db.execute(
        update(Session).values(expires_at=func.now() - func.make_interval(0, 0, 0, 0, 1))
    )
    await db.commit()
    assert (await c.get(URL)).status_code == 401


async def test_member_role_cannot_use_owner_route(app, db):
    owner, project = await project_client(app, db)
    from box_elephant.tenancy.models import Org

    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    member.headers["X-Project-Id"] = str(project.id)
    assert (await member.get(URL)).status_code == 403


def test_scoped_rejects_unscoped_model():
    from box_elephant.tenancy.models import User
    from box_elephant.tenancy.scope import Principal, Scope, scoped

    scope = Scope(uuid.uuid4(), uuid.uuid4(), "owner", Principal(uuid.uuid4(), None))
    with pytest.raises(TypeError):
        scoped(User, scope)


async def test_api_key_scope_is_confined_to_its_own_project(app, db):
    from typing import Annotated

    from fastapi import Depends

    from box_elephant.tenancy.scope import Scope, project_scope
    from tests.factories import api_key_client

    @app.get("/api/v1/_test/scope")
    async def echo_scope(scope: Annotated[Scope, Depends(project_scope)]) -> dict[str, object]:
        return {
            "project_id": str(scope.project_id),
            "org_id": str(scope.org_id),
            "role": scope.role,
            "via_api_key": scope.principal.api_key_id is not None,
            "via_user": scope.principal.user_id is not None,
        }

    owner_a, project_a = await project_client(app, db)
    _, project_b = await project_client(app, db)
    key_client = await api_key_client(app, owner_a)
    resp = await key_client.get(
        "/api/v1/_test/scope",
        headers={
            "X-Project-Id": str(project_b.id),
            "Cookie": f"be_session={owner_a.cookies['be_session']}",
        },
    )
    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "project_id": str(project_a.id),
        "org_id": str(project_a.org_id),
        "role": "member",
        "via_api_key": True,
        "via_user": False,
    }


async def test_scoped_selects_only_own_project(app, db):
    from box_elephant.tenancy.models import ApiKey
    from box_elephant.tenancy.scope import Principal, Scope, scoped
    from tests.factories import api_key_client

    owner_a, project_a = await project_client(app, db)
    owner_b, project_b = await project_client(app, db)
    await api_key_client(app, owner_a)
    await api_key_client(app, owner_b)
    scope_a = Scope(project_a.id, project_a.org_id, "owner", Principal(uuid.uuid4(), None))
    rows = (await db.execute(scoped(ApiKey, scope_a))).scalars().all()
    assert len(rows) == 1
    assert rows[0].project_id == project_a.id


async def test_api_key_touch_survives_request_failure_without_committing_request_session(
    app, db, monkeypatch
):
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import AsyncSession

    from box_elephant.tenancy.models import ApiKey
    from tests.factories import api_key_client

    owner, _ = await project_client(app, db)
    key_client = await api_key_client(app, owner)
    commits, executes = [], []
    real_commit, real_execute = AsyncSession.commit, AsyncSession.execute

    async def spy_commit(self, *a, **k):
        commits.append(1)
        return await real_commit(self, *a, **k)

    async def spy_execute(self, *a, **k):
        executes.append(1)
        return await real_execute(self, *a, **k)

    with monkeypatch.context() as m:
        m.setattr(AsyncSession, "commit", spy_commit)
        m.setattr(AsyncSession, "execute", spy_execute)
        # API keys cannot manage API keys -> 403 from the dependency, before any handler runs.
        assert (await key_client.get(URL)).status_code == 403
    assert commits == [], "request session must not be committed on the API-key path"
    assert executes == [], "API-key path must not use the request session"
    db.expire_all()
    last_used = (await db.execute(select(ApiKey.last_used_at))).scalar_one()
    assert last_used is not None


async def test_x_api_key_header(app, db, client):
    from tests.factories import api_key_client

    owner, _ = await project_client(app, db)
    key = (await api_key_client(app, owner)).headers["Authorization"].removeprefix("Bearer ")
    models = "/api/v1/models"
    assert (await client.get(models, headers={"X-Api-Key": key})).status_code == 200
    assert (await client.get(models, headers={"X-Api-Key": "be_bad"})).status_code == 401
    both = {"Authorization": "Bearer be_bad", "X-Api-Key": key}
    assert (await client.get(models, headers=both)).status_code == 401
