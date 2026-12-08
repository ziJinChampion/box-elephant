from functools import lru_cache

from redis.asyncio import Redis

from box_elephant.settings import get_settings


@lru_cache
def get_redis() -> Redis:
    return Redis.from_url(get_settings().redis_url, socket_timeout=1, socket_connect_timeout=1)
