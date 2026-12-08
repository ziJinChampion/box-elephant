import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy import delete, exists, select

from box_elephant.db import SessionDep
from box_elephant.redis import get_redis
from box_elephant.settings import get_settings
from box_elephant.tenancy import service
from box_elephant.tenancy.models import Membership, Org, Project, Session, User
from box_elephant.tenancy.schemas import Credentials
from box_elephant.tenancy.scope import SESSION_COOKIE, current_user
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
    ip = request.client.host if request.client else "unknown"
    key = f"login_fail:{body.email}:{ip}"
    redis = get_redis()
    try:
        # Reserve the attempt atomically before verifying; TTL is set with the first attempt.
        async with redis.pipeline(transaction=True) as pipe:
            pipe.set(key, 0, ex=LOGIN_FAIL_WINDOW_SECONDS, nx=True)
            pipe.incr(key)
            attempts = int((await pipe.execute())[1])
    except Exception:
        log.warning("login throttle unavailable (redis failed)", exc_info=True)
        attempts = 0
    if attempts > MAX_LOGIN_FAILURES:
        raise HTTPException(status_code=429, detail="too many attempts")

    user = await service.authenticate(db, body.email, body.password)
    if user is None:
        raise HTTPException(status_code=401, detail="invalid credentials")
    try:
        await redis.delete(key)
    except Exception:
        log.warning("login throttle unavailable (redis failed)", exc_info=True)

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
