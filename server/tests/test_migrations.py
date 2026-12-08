import subprocess
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

SERVER_DIR = Path(__file__).resolve().parents[1]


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
