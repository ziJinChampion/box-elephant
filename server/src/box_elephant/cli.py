import argparse
import asyncio
import os
import signal
from pathlib import Path

import uvicorn
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from box_elephant.app import close_resources
from box_elephant.runtime.checkpoint import setup_checkpointer
from box_elephant.runtime.worker import Worker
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
            # No open transaction while holding the lock: the checkpointer's CREATE INDEX
            # CONCURRENTLY waits for every open transaction, this one included.
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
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


async def _run_worker() -> None:
    worker = Worker()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    task = asyncio.create_task(worker.run())
    try:
        await stop.wait()
        await worker.stop()
        await task
    finally:
        await close_resources()


def main() -> None:
    parser = argparse.ArgumentParser(prog="box-elephant")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate")
    serve = sub.add_parser("serve")
    serve.add_argument("--host", default="0.0.0.0")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--role", choices=["all", "api", "worker"])
    args = parser.parse_args()
    if args.cmd == "migrate":
        migrate()
        return
    if args.role:
        os.environ["BE_ROLE"] = args.role
    migrate()
    if get_settings().role == "worker":
        asyncio.run(_run_worker())
    else:
        uvicorn.run("box_elephant.app:create_app", factory=True, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
