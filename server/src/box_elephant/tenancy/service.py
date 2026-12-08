import secrets
from datetime import UTC, datetime, timedelta

from sqlalchemy import exists, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.tenancy.models import Membership, Org, Project, Session, User
from box_elephant.tenancy.security import (
    SESSION_PREFIX,
    hash_password,
    new_token,
    normalize_email,
    verify_password,
)

SETUP_LOCK_ID = 727002
_DUMMY_HASH = hash_password(secrets.token_urlsafe(16))


class SetupAlreadyDone(Exception):
    pass


async def create_org_with_owner(db: AsyncSession, user: User, org_name: str) -> tuple[Org, Project]:
    org = Org(name=org_name)
    db.add(org)
    await db.flush()
    project = Project(org_id=org.id, name="Default")
    db.add_all([project, Membership(org_id=org.id, user_id=user.id, role="owner")])
    await db.flush()
    return org, project


async def run_setup(db: AsyncSession, email: str, password: str) -> tuple[User, Org, Project]:
    password_hash = hash_password(password)
    # Serialises concurrent setups; released when the request transaction commits/rolls back.
    await db.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": SETUP_LOCK_ID})
    if (await db.execute(select(exists().select_from(User)))).scalar_one():
        raise SetupAlreadyDone
    user = User(email=normalize_email(email), password_hash=password_hash)
    db.add(user)
    await db.flush()
    org, project = await create_org_with_owner(db, user, "Default")
    return user, org, project


async def create_session(db: AsyncSession, user: User, ttl_hours: int) -> str:
    plain, token_hash = new_token(SESSION_PREFIX)
    db.add(
        Session(
            user_id=user.id,
            token_hash=token_hash,
            expires_at=datetime.now(UTC) + timedelta(hours=ttl_hours),
        )
    )
    await db.flush()
    return plain


async def authenticate(db: AsyncSession, email: str, password: str) -> User | None:
    user = (
        await db.execute(select(User).where(User.email == normalize_email(email)))
    ).scalar_one_or_none()
    if user is None:
        verify_password(password, _DUMMY_HASH)  # equalise timing with the real-user path
        return None
    return user if verify_password(password, user.password_hash) else None
