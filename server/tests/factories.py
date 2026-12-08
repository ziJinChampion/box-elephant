import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.tenancy import service
from box_elephant.tenancy.models import Org, Project, User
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
