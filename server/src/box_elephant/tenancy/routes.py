import logging
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import delete, exists, select

from box_elephant.db import SessionDep
from box_elephant.redis import get_redis
from box_elephant.settings import get_settings
from box_elephant.tenancy import service
from box_elephant.tenancy.models import Membership, Org, Project, Session, User
from box_elephant.tenancy.schemas import (
    AcceptInvite,
    ApiKeyCreate,
    ApiKeyCreated,
    ApiKeyOut,
    Credentials,
    InviteCreate,
    InviteCreated,
    MemberOut,
    ProjectCreate,
    ProjectOut,
    Signup,
)
from box_elephant.tenancy.scope import (
    SESSION_COOKIE,
    OrgAccess,
    Scope,
    current_user,
    org_member,
    org_owner,
    require_owner,
)
from box_elephant.tenancy.security import hash_token

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1")

MAX_LOGIN_FAILURES = 10
LOGIN_FAIL_WINDOW_SECONDS = 900


def _set_cookie(response: Response, token: str) -> None:
    settings = get_settings()
    response.set_cookie(
        SESSION_COOKIE,
        token,
        max_age=settings.session_ttl_hours * 3600,
        path="/",
        httponly=True,
        samesite="lax",
        secure=settings.base_url.startswith("https://"),
    )


def _throttle_key(email: str, request: Request) -> str:
    ip = request.client.host if request.client else "unknown"
    return f"login_fail:{email}:{ip}"


async def _reserve_attempt(key: str) -> None:
    """Count one password attempt; 429 once over the limit. Fails open if Redis is down."""
    try:
        # Reserve the attempt atomically before verifying; TTL is set with the first attempt.
        async with get_redis().pipeline(transaction=True) as pipe:
            pipe.set(key, 0, ex=LOGIN_FAIL_WINDOW_SECONDS, nx=True)
            pipe.incr(key)
            attempts = int((await pipe.execute())[1])
    except Exception:
        log.warning("login throttle unavailable (redis failed)", exc_info=True)
        return
    if attempts > MAX_LOGIN_FAILURES:
        raise HTTPException(status_code=429, detail="too many attempts")


async def _clear_attempts(key: str) -> None:
    try:
        await get_redis().delete(key)
    except Exception:
        log.warning("login throttle unavailable (redis failed)", exc_info=True)


@router.get("/setup")
async def setup_status(db: SessionDep) -> dict[str, bool]:
    has_users = (await db.execute(select(exists().select_from(User)))).scalar_one()
    return {"needs_setup": not has_users}


@router.post("/setup", status_code=201)
async def setup(body: Credentials, db: SessionDep, response: Response) -> dict[str, str]:
    try:
        user, org, project = await service.run_setup(db, body.email, body.password)
    except service.SetupAlreadyDone:
        raise HTTPException(status_code=409, detail="already set up") from None
    token = await service.create_session(db, user, get_settings().session_ttl_hours)
    _set_cookie(response, token)
    return {"user_id": str(user.id), "org_id": str(org.id), "project_id": str(project.id)}


@router.post("/auth/login")
async def login(
    body: Credentials, request: Request, db: SessionDep, response: Response
) -> dict[str, str]:
    key = _throttle_key(body.email, request)
    await _reserve_attempt(key)

    user = await service.authenticate(db, body.email, body.password)
    if user is None:
        raise HTTPException(status_code=401, detail="invalid credentials")
    await _clear_attempts(key)

    token = await service.create_session(db, user, get_settings().session_ttl_hours)
    _set_cookie(response, token)
    return {"user_id": str(user.id)}


@router.post("/auth/logout", status_code=204)
async def logout(
    request: Request,
    db: SessionDep,
    _user: Annotated[User, Depends(current_user)],
) -> Response:
    await db.execute(
        delete(Session).where(Session.token_hash == hash_token(request.cookies[SESSION_COOKIE]))
    )
    response = Response(status_code=204)
    response.delete_cookie(SESSION_COOKIE, path="/")
    return response


@router.get("/auth/me")
async def me(db: SessionDep, user: Annotated[User, Depends(current_user)]) -> dict[str, object]:
    rows = (
        await db.execute(
            select(Org, Membership.role)
            .join(Membership, Membership.org_id == Org.id)
            .where(Membership.user_id == user.id)
            .order_by(Org.created_at)
        )
    ).all()
    orgs = []
    for org, role in rows:
        projects = (
            (
                await db.execute(
                    select(Project).where(Project.org_id == org.id).order_by(Project.created_at)
                )
            )
            .scalars()
            .all()
        )
        orgs.append(
            {
                "id": str(org.id),
                "name": org.name,
                "role": role,
                "projects": [{"id": str(p.id), "name": p.name} for p in projects],
            }
        )
    return {"user": {"id": str(user.id), "email": user.email}, "orgs": orgs}


async def _key_manager(scope: Annotated[Scope, Depends(require_owner)]) -> Scope:
    if scope.principal.user_id is None:
        raise HTTPException(status_code=403, detail="API keys cannot manage API keys")
    return scope


KeyManager = Annotated[Scope, Depends(_key_manager)]


@router.get("/api-keys")
async def list_api_keys(db: SessionDep, scope: KeyManager) -> list[ApiKeyOut]:
    keys = await service.list_api_keys(db, scope.project_id)
    return [
        ApiKeyOut(
            id=k.id,
            name=k.name,
            prefix=k.prefix,
            last_used_at=k.last_used_at,
            created_at=k.created_at,
        )
        for k in keys
    ]


@router.post("/api-keys", status_code=201)
async def create_api_key(body: ApiKeyCreate, db: SessionDep, scope: KeyManager) -> ApiKeyCreated:
    user_id = scope.principal.user_id
    assert user_id is not None  # _key_manager rejects API-key principals
    try:
        key, plain = await service.create_api_key(
            db, scope.org_id, scope.project_id, body.name, user_id
        )
    except service.NotFound:
        raise HTTPException(status_code=404, detail="project not found") from None
    return ApiKeyCreated(id=key.id, name=key.name, prefix=key.prefix, key=plain)


@router.delete("/api-keys/{key_id}", status_code=204)
async def delete_api_key(key_id: uuid.UUID, db: SessionDep, scope: KeyManager) -> Response:
    if not await service.delete_api_key(db, scope.project_id, key_id):
        raise HTTPException(status_code=404, detail="api key not found")
    return Response(status_code=204)


OrgMember = Annotated[OrgAccess, Depends(org_member)]
OrgOwner = Annotated[OrgAccess, Depends(org_owner)]


@router.get("/orgs/{org_id}/projects")
async def list_projects(db: SessionDep, access: OrgMember) -> list[ProjectOut]:
    projects = await service.list_projects(db, access.org_id)
    return [ProjectOut(id=p.id, name=p.name) for p in projects]


@router.post("/orgs/{org_id}/projects", status_code=201)
async def create_project(body: ProjectCreate, db: SessionDep, access: OrgOwner) -> ProjectOut:
    try:
        project = await service.create_project(db, access.org_id, body.name)
    except service.Conflict:
        raise HTTPException(status_code=409, detail="project name already exists") from None
    return ProjectOut(id=project.id, name=project.name)


@router.delete("/orgs/{org_id}/projects/{project_id}", status_code=204)
async def delete_project(project_id: uuid.UUID, db: SessionDep, access: OrgOwner) -> Response:
    if not await service.delete_project(db, access.org_id, project_id):
        raise HTTPException(status_code=404, detail="project not found")
    return Response(status_code=204)


@router.get("/orgs/{org_id}/members")
async def list_members(db: SessionDep, access: OrgMember) -> list[MemberOut]:
    return [
        MemberOut(user_id=u.id, email=u.email, role=r)
        for u, r in await service.list_members(db, access.org_id)
    ]


@router.delete("/orgs/{org_id}/members/{user_id}", status_code=204)
async def remove_member(user_id: uuid.UUID, db: SessionDep, access: OrgOwner) -> Response:
    try:
        await service.remove_member(db, access.org_id, user_id)
    except service.NotFound:
        raise HTTPException(status_code=404, detail="member not found") from None
    except service.LastOwner:
        raise HTTPException(status_code=409, detail="org must keep at least one owner") from None
    return Response(status_code=204)


@router.post("/orgs/{org_id}/invites", status_code=201)
async def create_invite(body: InviteCreate, db: SessionDep, access: OrgOwner) -> InviteCreated:
    try:
        plain, expires_at = await service.create_invite(db, access.org_id, body.email, body.role)
    except service.Conflict:
        raise HTTPException(status_code=409, detail="already a member") from None
    url = f"{get_settings().base_url}/accept-invite?token={plain}"
    return InviteCreated(invite_url=url, expires_at=expires_at)


@router.post("/auth/accept-invite")
async def accept_invite(
    body: AcceptInvite, request: Request, db: SessionDep, response: Response
) -> dict[str, str]:
    key = ""

    async def throttle(email: str) -> None:
        nonlocal key
        key = _throttle_key(email, request)
        await _reserve_attempt(key)

    try:
        user, org_id = await service.accept_invite(db, body.token, body.password, throttle)
    except service.NotFound:
        raise HTTPException(status_code=404, detail="invite not found") from None
    except service.BadCredentials:
        raise HTTPException(status_code=401, detail="invalid credentials") from None
    except service.Conflict:
        raise HTTPException(status_code=409, detail="account already exists") from None
    if key:
        await _clear_attempts(key)
    token = await service.create_session(db, user, get_settings().session_ttl_hours)
    _set_cookie(response, token)
    return {"user_id": str(user.id), "org_id": str(org_id)}


@router.post("/auth/signup", status_code=201)
async def signup(body: Signup, db: SessionDep, response: Response) -> dict[str, str]:
    if not get_settings().allow_signup:
        raise HTTPException(status_code=403, detail="signup is disabled")
    try:
        user, org, project = await service.signup(db, body.email, body.password, body.org_name)
    except service.Conflict:
        raise HTTPException(status_code=409, detail="email already registered") from None
    token = await service.create_session(db, user, get_settings().session_ttl_hours)
    _set_cookie(response, token)
    return {"user_id": str(user.id), "org_id": str(org.id), "project_id": str(project.id)}
