from functools import lru_cache

from redis.asyncio import Redis

from box_elephant.settings import get_settings


@lru_cache
def get_redis() -> Redis:
    return Redis.from_url(get_settings().redis_url, socket_timeout=1, socket_connect_timeout=1)


@lru_cache
def get_blocking_redis() -> Redis:
    """For BLPOP, XREAD BLOCK and Pub/Sub only: the socket timeout must outlast the block."""
    settings = get_settings()
    return Redis.from_url(
        settings.redis_url,
        socket_timeout=settings.poll_interval_seconds + 20,
        socket_connect_timeout=1,
    )
