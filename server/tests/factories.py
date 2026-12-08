import uuid

import httpx
from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.tenancy import service
from box_elephant.tenancy.models import Membership, Org, Project, User
from box_elephant.tenancy.scope import Role
from box_elephant.tenancy.security import hash_password, normalize_email


async def make_user(
    db: AsyncSession, email: str = "user@example.com", password: str = "password123"
) -> User:
    user = User(email=normalize_email(email), password_hash=hash_password(password))
    db.add(user)
    await db.commit()
    return user


async def make_org(db: AsyncSession, owner: User, name: str = "Org") -> tuple[Org, Project]:
    org, project = await service.create_org_with_owner(db, owner, name)
    await db.commit()
    return org, project


async def login(client: httpx.AsyncClient, email: str, password: str = "password123") -> None:
    resp = await client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert resp.status_code == 200, resp.text


# Every client handed out below is closed by the autouse `_cleanup` fixture in conftest.
OPEN_CLIENTS: list[httpx.AsyncClient] = []


def _new_client(app: FastAPI) -> httpx.AsyncClient:
    c = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    OPEN_CLIENTS.append(c)
    return c


async def project_client(
    app: FastAPI,
    db: AsyncSession,
    *,
    role: Role = "owner",
    email: str | None = None,
    org: Org | None = None,
    project: Project | None = None,
) -> tuple[httpx.AsyncClient, Project]:
    """New user with `role` in `org` (a fresh org if omitted), sending `X-Project-Id` of
    `project` (the org's first project if omitted). `project` must belong to `org`."""
    if project is not None:
        org = org or await db.get(Org, project.org_id)
        assert org is not None and project.org_id == org.id, "project must belong to org"
    user = await make_user(db, email or f"{uuid.uuid4().hex}@example.com")
    if org is None:
        org = Org(name=f"org-{uuid.uuid4().hex[:8]}")
        db.add(org)
        await db.flush()
        project = Project(org_id=org.id, name="Default")
        db.add(project)
    elif project is None:
        project = (
            await db.execute(
                select(Project)
                .where(Project.org_id == org.id)
                .order_by(Project.created_at, Project.id)
                .limit(1)
            )
        ).scalar_one()
    db.add(Membership(org_id=org.id, user_id=user.id, role=role))
    await db.commit()

    client = _new_client(app)
    await login(client, user.email)
    client.headers["X-Project-Id"] = str(project.id)
    return client, project


async def api_key_client(app: FastAPI, owner_client: httpx.AsyncClient) -> httpx.AsyncClient:
    resp = await owner_client.post("/api/v1/api-keys", json={"name": "test"})
    assert resp.status_code == 201, resp.text
    client = _new_client(app)
    client.headers["Authorization"] = f"Bearer {resp.json()['key']}"
    return client
