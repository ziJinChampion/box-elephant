import asyncio

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool
from sqlalchemy import make_url

from box_elephant.settings import get_settings

_saver: AsyncPostgresSaver | None = None
_lock = asyncio.Lock()


def checkpoint_dsn(database_url: str) -> str:
    """SQLAlchemy URL ("postgresql+asyncpg://…") → libpq URL for psycopg."""
    url = make_url(database_url).set(drivername="postgresql")
    return url.render_as_string(hide_password=False)


async def get_checkpointer() -> AsyncPostgresSaver:
    global _saver
    async with _lock:
        if _saver is None:
            settings = get_settings()
            pool = AsyncConnectionPool[AsyncConnection[DictRow]](
                checkpoint_dsn(settings.database_url),
                min_size=1,
                max_size=settings.checkpoint_pool_size,
                kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
                open=False,
            )
            await pool.open()
            _saver = AsyncPostgresSaver(pool)
    return _saver


async def setup_checkpointer() -> None:
    """Create or migrate the checkpoint tables on a connection of its own."""
    dsn = checkpoint_dsn(get_settings().database_url)
    async with AsyncPostgresSaver.from_conn_string(dsn) as saver:
        await saver.setup()


async def close_checkpointer() -> None:
    global _saver
    async with _lock:
        if _saver is not None:
            pool = _saver.conn
            _saver = None
            if isinstance(pool, AsyncConnectionPool):
                await pool.close()
