import argparse
import asyncio
from pathlib import Path

import uvicorn
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from box_elephant.runtime.checkpoint import setup_checkpointer
from box_elephant.settings import get_settings

MIGRATE_LOCK_ID = 727001
ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"


def _upgrade(config: Config) -> None:
    command.upgrade(config, "head")


async def _migrate() -> None:
    # Hold a session-level advisory lock on a separate connection for the whole migration so
    # concurrently starting replicas run migrations one at a time.
    engine = create_async_engine(get_settings().database_url)
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT pg_advisory_lock(:id)"), {"id": MIGRATE_LOCK_ID})
            try:
                config = Config(str(ALEMBIC_INI))
                await asyncio.to_thread(_upgrade, config)
                await setup_checkpointer()
            finally:
                await conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": MIGRATE_LOCK_ID})
    finally:
        await engine.dispose()


def migrate() -> None:
    asyncio.run(_migrate())


def main() -> None:
    parser = argparse.ArgumentParser(prog="box-elephant")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate")
    serve = sub.add_parser("serve")
    serve.add_argument("--host", default="0.0.0.0")
    serve.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.cmd == "migrate":
        migrate()
    else:
        migrate()
        uvicorn.run("box_elephant.app:create_app", factory=True, host=args.host, port=args.port)
