import secrets
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, exists, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.tenancy.models import ApiKey, Invite, Membership, Org, Project, Session, User
from box_elephant.tenancy.security import (
    API_KEY_PREFIX,
    INVITE_PREFIX,
    SESSION_PREFIX,
    hash_password,
    hash_password_async,
    hash_token,
    new_token,
    normalize_email,
    verify_password_async,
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
    already = select(exists().select_from(User))
    if (await db.execute(already)).scalar_one():  # cheap refusal before the costly hash
        raise SetupAlreadyDone
    password_hash = await hash_password_async(password)
    # Serialises concurrent setups; released when the request transaction commits/rolls back.
    await db.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": SETUP_LOCK_ID})
    if (await db.execute(already)).scalar_one():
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
        await verify_password_async(
            password, _DUMMY_HASH
        )  # equalise timing with the real-user path
        return None
    return user if await verify_password_async(password, user.password_hash) else None


async def list_api_keys(db: AsyncSession, project_id: uuid.UUID) -> list[ApiKey]:
    return list(
        (
            await db.execute(
                select(ApiKey).where(ApiKey.project_id == project_id).order_by(ApiKey.created_at)
            )
        ).scalars()
    )


async def create_api_key(
    db: AsyncSession, org_id: uuid.UUID, project_id: uuid.UUID, name: str, created_by: uuid.UUID
) -> tuple[ApiKey, str]:
    # Lock the creator's membership: remove_member deletes this row, so a concurrent removal
    # either waits for this key (and then deletes it) or wins and this finds no row.
    member = await db.execute(
        select(Membership.id)
        .where(Membership.org_id == org_id, Membership.user_id == created_by)
        .with_for_update(read=True)
    )
    if member.scalar_one_or_none() is None:
        raise NotFound
    plain, key_hash = new_token(API_KEY_PREFIX)
    key = ApiKey(
        project_id=project_id,
        name=name,
        prefix=plain[:8],
        key_hash=key_hash,
        created_by=created_by,
    )
    db.add(key)
    await db.flush()
    return key, plain


async def delete_api_key(db: AsyncSession, project_id: uuid.UUID, key_id: uuid.UUID) -> bool:
    deleted = await db.execute(
        delete(ApiKey)
        .where(ApiKey.id == key_id, ApiKey.project_id == project_id)
        .returning(ApiKey.id)
    )
    return deleted.scalar_one_or_none() is not None


INVITE_TTL = timedelta(days=7)


class Conflict(Exception):
    pass


class NotFound(Exception):
    pass


class LastOwner(Exception):
    pass


class BadCredentials(Exception):
    pass


async def list_projects(db: AsyncSession, org_id: uuid.UUID) -> list[Project]:
    return list(
        (
            await db.execute(
                select(Project).where(Project.org_id == org_id).order_by(Project.created_at)
            )
        ).scalars()
    )


async def create_project(db: AsyncSession, org_id: uuid.UUID, name: str) -> Project:
    project = Project(org_id=org_id, name=name)
    db.add(project)
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict from None
    return project


async def delete_project(db: AsyncSession, org_id: uuid.UUID, project_id: uuid.UUID) -> bool:
    deleted = await db.execute(
        delete(Project)
        .where(Project.id == project_id, Project.org_id == org_id)
        .returning(Project.id)
    )
    return deleted.scalar_one_or_none() is not None


async def list_members(db: AsyncSession, org_id: uuid.UUID) -> list[tuple[User, str]]:
    rows = await db.execute(
        select(User, Membership.role)
        .join(Membership, Membership.user_id == User.id)
        .where(Membership.org_id == org_id)
        .order_by(Membership.created_at)
    )
    return [(u, r) for u, r in rows.all()]


async def remove_member(db: AsyncSession, org_id: uuid.UUID, user_id: uuid.UUID) -> None:
    # Lock all owner rows so concurrent removals serialise on the owner count.
    owners = list(
        (
            await db.execute(
                select(Membership.user_id)
                .where(Membership.org_id == org_id, Membership.role == "owner")
                .order_by(Membership.id)
                .with_for_update()
            )
        ).scalars()
    )
    target = (
        await db.execute(
            select(Membership)
            .where(Membership.org_id == org_id, Membership.user_id == user_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if target is None:
        raise NotFound
    if target.role == "owner" and len(owners) <= 1:
        raise LastOwner
    await db.delete(target)
    pending = delete(Invite).where(Invite.org_id == org_id, Invite.accepted_at.is_(None))
    if target.role == "owner":
        # ponytail: deliberately blunt, invites do not record who created them; upgrade path is
        # a created_by column plus list/revoke endpoints.
        await db.execute(pending)
    else:
        email = (await db.execute(select(User.email).where(User.id == user_id))).scalar_one()
        await db.execute(pending.where(Invite.email == email))
    await db.execute(delete(Session).where(Session.user_id == user_id))
    await db.execute(
        delete(ApiKey).where(
            ApiKey.created_by == user_id,
            ApiKey.project_id.in_(select(Project.id).where(Project.org_id == org_id)),
        )
    )


async def create_invite(
    db: AsyncSession, org_id: uuid.UUID, email: str, role: str
) -> tuple[str, datetime]:
    is_member = (
        await db.execute(
            select(
                exists()
                .where(Membership.user_id == User.id, Membership.org_id == org_id)
                .where(User.email == email)
            )
        )
    ).scalar_one()
    if is_member:
        raise Conflict
    plain, token_hash = new_token(INVITE_PREFIX)
    expires_at = datetime.now(UTC) + INVITE_TTL
    db.add(
        Invite(org_id=org_id, email=email, role=role, token_hash=token_hash, expires_at=expires_at)
    )
    await db.flush()
    return plain, expires_at


async def accept_invite(
    db: AsyncSession,
    token: str,
    password: str,
    throttle: Callable[[str], Awaitable[None]],
) -> tuple[User, uuid.UUID]:
    invite = (
        await db.execute(
            select(Invite)
            .where(
                Invite.token_hash == hash_token(token),
                Invite.accepted_at.is_(None),
                Invite.expires_at > func.now(),
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if invite is None:
        raise NotFound
    user = (await db.execute(select(User).where(User.email == invite.email))).scalar_one_or_none()
    if user is None:
        user = User(email=invite.email, password_hash=await hash_password_async(password))
        db.add(user)
        try:
            await db.flush()
        except IntegrityError:
            raise Conflict from None
    else:
        await throttle(invite.email)  # only the existing-account path checks a password
        if not await verify_password_async(password, user.password_hash):
            raise BadCredentials
    already = (
        await db.execute(
            select(
                exists().where(Membership.org_id == invite.org_id, Membership.user_id == user.id)
            )
        )
    ).scalar_one()
    if not already:
        db.add(Membership(org_id=invite.org_id, user_id=user.id, role=invite.role))
    invite.accepted_at = datetime.now(UTC)
    await db.flush()
    return user, invite.org_id


async def signup(
    db: AsyncSession, email: str, password: str, org_name: str
) -> tuple[User, Org, Project]:
    password_hash = await hash_password_async(password)
    user = User(email=normalize_email(email), password_hash=password_hash)
    db.add(user)
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict from None
    org, project = await create_org_with_owner(db, user, org_name)
    return user, org, project
