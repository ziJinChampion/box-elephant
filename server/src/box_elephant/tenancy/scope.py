import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, cast

from fastapi import Depends, HTTPException, Request
from sqlalchemy import Select, func, or_, select, update

from box_elephant.db import ProjectScoped, SessionDep, get_engine
from box_elephant.tenancy.models import ApiKey, Membership, Project, Session, User
from box_elephant.tenancy.security import API_KEY_PREFIX, hash_token

SESSION_COOKIE = "be_session"
PROJECT_HEADER = "X-Project-Id"

Role = Literal["owner", "member"]


@dataclass(frozen=True)
class Principal:
    user_id: uuid.UUID | None  # cookie 会话
    api_key_id: uuid.UUID | None  # API key；两者恰有一个非空


@dataclass(frozen=True)
class Scope:
    project_id: uuid.UUID
    org_id: uuid.UUID
    role: Role
    principal: Principal


@dataclass(frozen=True)
class OrgAccess:
    org_id: uuid.UUID
    role: Role
    user_id: uuid.UUID


async def current_user(request: Request, db: SessionDep) -> User:
    token = request.cookies.get(SESSION_COOKIE)
    if token:
        user = (
            await db.execute(
                select(User)
                .join(Session, Session.user_id == User.id)
                .where(
                    Session.token_hash == hash_token(token), Session.expires_at > datetime.now(UTC)
                )
            )
        ).scalar_one_or_none()
        if user is not None:
            return user
    raise HTTPException(status_code=401, detail="not authenticated")


async def _api_key_scope(authorization: str) -> Scope:
    scheme, _, token = authorization.partition(" ")
    if scheme != "Bearer" or not token.startswith(API_KEY_PREFIX):
        raise HTTPException(status_code=401, detail="invalid API key")
    # One short-lived connection for lookup and touch; the request session is not used, so a
    # request never holds two pool connections. The touch commits here, so it survives a
    # failing request and its row lock is released at once.
    async with get_engine().begin() as conn:
        row = (
            await conn.execute(
                select(ApiKey.id, ApiKey.project_id, Project.org_id)
                .join(Project, Project.id == ApiKey.project_id)
                .where(ApiKey.key_hash == hash_token(token))
            )
        ).one_or_none()
        if row is None:
            raise HTTPException(status_code=401, detail="invalid API key")
        key_id, project_id, org_id = row
        await conn.execute(
            update(ApiKey)
            .where(
                ApiKey.id == key_id,
                or_(
                    ApiKey.last_used_at.is_(None),
                    ApiKey.last_used_at < func.now() - func.make_interval(0, 0, 0, 0, 0, 1),
                ),
            )
            .values(last_used_at=func.now())
        )
    return Scope(project_id, org_id, "member", Principal(None, key_id))


async def project_scope(request: Request, db: SessionDep) -> Scope:
    authorization = request.headers.get("Authorization")
    if authorization is None and (x_api_key := request.headers.get("X-Api-Key")) is not None:
        authorization = f"Bearer {x_api_key}"
    if authorization is not None:
        return await _api_key_scope(authorization)

    user = await current_user(request, db)
    raw = request.headers.get(PROJECT_HEADER)
    if raw is None:
        raise HTTPException(status_code=400, detail=f"{PROJECT_HEADER} header required")
    not_found = HTTPException(status_code=404, detail="project not found")
    try:
        project_id = uuid.UUID(raw)
    except ValueError:
        raise not_found from None
    row = (
        await db.execute(
            select(Project.org_id, Membership.role)
            .join(Membership, Membership.org_id == Project.org_id)
            .where(Project.id == project_id, Membership.user_id == user.id)
        )
    ).one_or_none()
    if row is None:
        raise not_found
    org_id, role = row
    return Scope(project_id, org_id, cast(Role, role), Principal(user.id, None))


async def require_owner(scope: Annotated[Scope, Depends(project_scope)]) -> Scope:
    if scope.role != "owner":
        raise HTTPException(status_code=403, detail="owner role required")
    return scope


async def org_member(
    org_id: uuid.UUID, user: Annotated[User, Depends(current_user)], db: SessionDep
) -> OrgAccess:
    role = (
        await db.execute(
            select(Membership.role).where(
                Membership.org_id == org_id, Membership.user_id == user.id
            )
        )
    ).scalar_one_or_none()
    if role is None:
        raise HTTPException(status_code=404, detail="org not found")
    return OrgAccess(org_id, cast(Role, role), user.id)


async def org_owner(access: Annotated[OrgAccess, Depends(org_member)]) -> OrgAccess:
    if access.role != "owner":
        raise HTTPException(status_code=403, detail="owner role required")
    return access


def scoped[T](model: type[T], scope: Scope) -> Select[T]:
    if not issubclass(model, ProjectScoped):
        raise TypeError(f"{model.__name__} is not ProjectScoped")
    return select(model).where(model.project_id == scope.project_id)


AUTH_DEPENDENCIES: frozenset[Callable[..., Any]] = frozenset(
    {current_user, project_scope, require_owner, org_member, org_owner}
)
