import asyncio

from alembic import context
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from box_elephant.agents import models as agent_models  # noqa: F401
from box_elephant.db import Base
from box_elephant.gateway import models as gateway_models  # noqa: F401
from box_elephant.mcp_servers import models as mcp_server_models  # noqa: F401
from box_elephant.runtime import models as runtime_models  # noqa: F401
from box_elephant.settings import get_settings
from box_elephant.skills import models as skill_models  # noqa: F401
from box_elephant.tenancy import models as tenancy_models  # noqa: F401  registers tables

target_metadata = Base.metadata

# Owned by langgraph-checkpoint-postgres (AsyncPostgresSaver.setup), not by these migrations.
CHECKPOINT_TABLES = {
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "checkpoint_migrations",
}


def include_name(name: str | None, type_: str, parent_names: object) -> bool:
    return not (type_ == "table" and name in CHECKPOINT_TABLES)


def _run(connection: Connection) -> None:
    context.configure(
        connection=connection, target_metadata=target_metadata, include_name=include_name
    )
    with context.begin_transaction():
        context.run_migrations()


async def _run_online() -> None:
    engine = create_async_engine(get_settings().database_url)
    async with engine.connect() as connection:
        await connection.run_sync(_run)
    await engine.dispose()


asyncio.run(_run_online())
