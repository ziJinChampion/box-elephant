from collections.abc import AsyncIterator

import httpx
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.db import SessionDep, get_engine


@pytest_asyncio.fixture(loop_scope="session")
async def session_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with get_engine().begin() as conn:
        await conn.execute(text("CREATE TABLE t_session (id int PRIMARY KEY)"))

    @app.post("/_t/insert/{n}")
    async def insert(n: int, session: SessionDep) -> dict[str, int]:
        await session.execute(text("INSERT INTO t_session VALUES (:n)"), {"n": n})
        return {"n": n}

    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
    async with get_engine().begin() as conn:
        await conn.execute(text("DROP TABLE t_session"))


async def test_commit_visible_from_other_session(session_client: httpx.AsyncClient) -> None:
    resp = await session_client.post("/_t/insert/1")
    assert resp.status_code == 200
    async with AsyncSession(get_engine()) as other:
        rows = (await other.execute(text("SELECT id FROM t_session"))).all()
    assert [r[0] for r in rows] == [1]


async def test_commit_failure_returns_500(session_client: httpx.AsyncClient) -> None:
    async with get_engine().begin() as conn:
        # deferred constraint fails only at COMMIT, like an FK/serialization failure
        await conn.execute(text("CREATE TABLE t_ref (id int PRIMARY KEY)"))
        await conn.execute(
            text(
                "ALTER TABLE t_session ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES t_ref(id)"
                " DEFERRABLE INITIALLY DEFERRED"
            )
        )
    try:
        resp = await session_client.post("/_t/insert/5")
        assert resp.status_code == 500
    finally:
        async with get_engine().begin() as conn:
            await conn.execute(text("DROP TABLE t_session CASCADE"))
            await conn.execute(text("DROP TABLE t_ref"))
            await conn.execute(text("CREATE TABLE t_session (id int PRIMARY KEY)"))
