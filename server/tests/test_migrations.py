import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.db import get_engine

SERVER_DIR = Path(__file__).resolve().parents[1]


def test_downgrade_round_trip(app: object) -> None:
    config = Config(str(SERVER_DIR / "alembic.ini"))
    command.downgrade(config, "base")
    command.upgrade(config, "head")
    # alembic check then proves the re-created schema still matches the models.
    test_models_and_migrations_are_in_sync(app)


def test_models_and_migrations_are_in_sync(app: object) -> None:
    # alembic check exits non-zero when models and migrations disagree
    result = subprocess.run(
        ["uv", "run", "alembic", "check"], capture_output=True, text=True, cwd=SERVER_DIR
    )
    assert result.returncode == 0, result.stdout + result.stderr


async def test_expected_tables_exist(db: AsyncSession) -> None:
    rows = await db.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'"))
    assert {r[0] for r in rows} >= {
        "orgs",
        "projects",
        "users",
        "memberships",
        "sessions",
        "invites",
        "api_keys",
    }


async def test_invites_role_check_constraint_exists(db: AsyncSession) -> None:
    rows = await db.execute(
        text("SELECT conname FROM pg_constraint WHERE conrelid = 'invites'::regclass")
    )
    assert "ck_invites_role" in {r[0] for r in rows}


async def test_autogenerate_ignores_checkpoint_tables(db: AsyncSession) -> None:
    rows = await db.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'"))
    assert {r[0] for r in rows} >= {
        "checkpoints",
        "checkpoint_blobs",
        "checkpoint_writes",
        "checkpoint_migrations",
    }
    # Same comparison as alembic check: the checkpoint tables exist yet produce no diff.
    result = subprocess.run(
        ["uv", "run", "alembic", "check"], capture_output=True, text=True, cwd=SERVER_DIR
    )
    assert result.returncode == 0, result.stdout + result.stderr


async def test_migrate_command_on_a_fresh_database(app: object) -> None:
    # The checkpointer creates indexes CONCURRENTLY, which waits for every open transaction,
    # so the connection holding the migration lock must not keep one open.
    name = f"fresh_{uuid.uuid4().hex}"
    url = make_url(os.environ["BE_DATABASE_URL"]).set(database=name)
    async with get_engine().connect() as conn:
        conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
        await conn.execute(text(f'CREATE DATABASE "{name}"'))
        try:
            env = {**os.environ, "BE_DATABASE_URL": url.render_as_string(hide_password=False)}
            cmd = [sys.executable, "-m", "box_elephant.cli", "migrate"]
            result = await asyncio.to_thread(
                subprocess.run, cmd, env=env, capture_output=True, text=True, timeout=60
            )
            assert result.returncode == 0, result.stderr
        finally:
            await conn.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
