from datetime import UTC, datetime

from fastapi import HTTPException, Request
from sqlalchemy import select

from box_elephant.db import SessionDep
from box_elephant.tenancy.models import Session, User
from box_elephant.tenancy.security import hash_token

SESSION_COOKIE = "be_session"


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
