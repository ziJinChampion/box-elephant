import asyncio

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool
from sqlalchemy import make_url

from box_elephant.settings import get_settings

_saver: AsyncPostgresSaver | None = None
_lock = asyncio.Lock()


# asyncpg connect options libpq does not know; psycopg rejects unknown URI parameters.
_ASYNCPG_ONLY = {
    "command_timeout",
    "direct_tls",
    "max_cacheable_statement_size",
    "max_cached_statement_lifetime",
    "prepared_statement_cache_size",
    "statement_cache_size",
    "timeout",
}
_SSL_MODES = {"true": "require", "false": "disable"}  # other asyncpg values are libpq modes


def checkpoint_dsn(database_url: str) -> str:
    """SQLAlchemy URL ("postgresql+asyncpg://…") → libpq URL for psycopg."""
    url = make_url(database_url)
    query = {k: v for k, v in url.query.items() if k not in _ASYNCPG_ONLY}
    if "ssl" in query:
        ssl = str(query.pop("ssl"))
        query.setdefault("sslmode", _SSL_MODES.get(ssl.lower(), ssl))
    url = url.set(drivername="postgresql", query=query)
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
