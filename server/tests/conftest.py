import asyncio
import contextlib
import importlib
import os
import socket
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
import uvicorn
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.redis import RedisContainer

from box_elephant.app import create_app
from box_elephant.db import get_engine, get_sessionmaker
from box_elephant.redis import get_blocking_redis, get_redis
from box_elephant.runtime.checkpoint import close_checkpointer, setup_checkpointer
from box_elephant.runtime.models import Run
from box_elephant.runtime.worker import Worker
from box_elephant.settings import get_settings
from tests.factories import OPEN_CLIENTS

pytest_plugins = ["tests.mcp_fixture", "tests.llm_fixture"]


def pytest_configure(config: pytest.Config) -> None:
    # Isolation cases register themselves on import; load every tests/**/isolation_*.py.
    root = Path(__file__).parent
    for path in sorted(root.rglob("isolation_*.py")):
        importlib.import_module(".".join(path.relative_to(root.parent).with_suffix("").parts))


ALEMBIC_INI = Path(__file__).resolve().parents[1] / "alembic.ini"


def _clear_caches() -> None:
    get_settings.cache_clear()
    get_engine.cache_clear()
    get_sessionmaker.cache_clear()
    get_redis.cache_clear()
    get_blocking_redis.cache_clear()


TEST_SECRET_KEY = "test-secret-key-0123456789abcdef-xyz"


@pytest.fixture
def unit_env(monkeypatch: pytest.MonkeyPatch) -> Iterator[pytest.MonkeyPatch]:
    """Settings env without containers; after setenv, call get_settings.cache_clear()."""
    monkeypatch.setenv("BE_DATABASE_URL", "postgresql+asyncpg://unused/unused")
    monkeypatch.setenv("BE_REDIS_URL", "redis://unused/0")
    monkeypatch.setenv("BE_SECRET_KEY", TEST_SECRET_KEY)
    get_settings.cache_clear()
    yield monkeypatch
    monkeypatch.undo()
    get_settings.cache_clear()


@pytest.fixture(scope="session")
def _env() -> Iterator[None]:
    with PostgresContainer("postgres:16", driver="asyncpg") as pg, RedisContainer("redis:7") as r:
        os.environ["BE_DATABASE_URL"] = pg.get_connection_url()
        os.environ["BE_REDIS_URL"] = (
            f"redis://{r.get_container_host_ip()}:{r.get_exposed_port(6379)}/0"
        )
        os.environ["BE_SECRET_KEY"] = TEST_SECRET_KEY
        _clear_caches()
        command.upgrade(Config(str(ALEMBIC_INI)), "head")
        asyncio.run(setup_checkpointer())
        yield
        _clear_caches()


@pytest_asyncio.fixture(loop_scope="session", scope="session")
async def _checkpointer(_env: None) -> AsyncIterator[None]:
    # The pool lives on the session event loop, so it is closed from there too.
    yield
    await close_checkpointer()


@pytest_asyncio.fixture(loop_scope="session")
async def app(_env: None, _checkpointer: None) -> AsyncIterator[FastAPI]:
    yield create_app()


@pytest_asyncio.fixture(loop_scope="session")
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield  # leave pytest's signal handlers alone


@pytest_asyncio.fixture(loop_scope="session")
async def live_app(app: FastAPI) -> AsyncIterator[str]:
    """A real HTTP server on the test's event loop (the DB engine and Redis clients are bound
    to it); httpx's ASGITransport cannot stream a response incrementally."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    config = uvicorn.Config(app, lifespan="off", log_level="warning", timeout_graceful_shutdown=1)
    server = _Server(config)
    task = asyncio.create_task(server.serve(sockets=[sock]))
    async with asyncio.timeout(5):
        while not server.started:
            await asyncio.sleep(0.01)
    yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    server.should_exit = True
    await task
    sock.close()


@pytest_asyncio.fixture(loop_scope="session")
async def db(app: FastAPI) -> AsyncIterator[AsyncSession]:
    async with AsyncSession(get_engine(), expire_on_commit=False) as session:
        yield session


@pytest_asyncio.fixture(loop_scope="session", autouse=True)
async def _cleanup(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    yield
    get_settings.cache_clear()  # settings a test changed through monkeypatch are undone by now
    while OPEN_CLIENTS:
        await OPEN_CLIENTS.pop().aclose()
    if "mcp_server" in request.fixturenames:
        request.getfixturevalue("mcp_server").calls.clear()
    if "_env" not in request.fixturenames and "app" not in request.fixturenames:
        return
    async with get_engine().begin() as conn:
        rows = await conn.execute(
            text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        )
        # Both record applied migrations; emptying them would make the schema look unapplied.
        tables = [t for (t,) in rows if t not in ("alembic_version", "checkpoint_migrations")]
        if tables:
            names = ", ".join(f'"{t}"' for t in tables)
            await conn.execute(text(f"TRUNCATE {names} RESTART IDENTITY CASCADE"))
    await get_redis().flushdb()


@pytest_asyncio.fixture(loop_scope="session")
async def worker(app: FastAPI) -> AsyncIterator[Worker]:
    w = Worker()
    task = asyncio.create_task(w.run())
    yield w
    await w.stop()
    await task


def fast_worker_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BE_POLL_INTERVAL_SECONDS", "0.2")
    monkeypatch.setenv("BE_HEARTBEAT_INTERVAL_SECONDS", "0.2")
    monkeypatch.setenv("BE_HEARTBEAT_TIMEOUT_SECONDS", "1.0")
    monkeypatch.setenv("BE_SWEEP_INTERVAL_SECONDS", "0.2")
    get_settings.cache_clear()


async def wait_for_status(
    db: AsyncSession, run_id: uuid.UUID, *statuses: str, timeout: float = 10.0
) -> Run:
    stmt = select(Run).where(Run.id == run_id).execution_options(populate_existing=True)
    async with asyncio.timeout(timeout):
        while True:
            run = (await db.execute(stmt)).scalar_one()
            if run.status in statuses:
                return run
            await asyncio.sleep(0.02)
