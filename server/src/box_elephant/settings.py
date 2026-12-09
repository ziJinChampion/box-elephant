from functools import lru_cache
from typing import Literal

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="BE_", env_file=".env", extra="ignore")

    database_url: str
    redis_url: str
    secret_key: str
    base_url: str = "http://localhost:8000"
    allow_signup: bool = False
    allow_private_network: bool = True
    session_ttl_hours: int = 168
    role: Literal["all", "api", "worker"] = "all"
    worker_concurrency: int = 10
    poll_interval_seconds: float = 5
    heartbeat_interval_seconds: float = 10
    heartbeat_timeout_seconds: float = 60
    sweep_interval_seconds: float = 30
    run_max_attempts: int = 3
    run_timeout_seconds: float = 3600
    stream_ttl_seconds: int = 600
    stream_maxlen: int = 10000
    checkpoint_pool_size: int = 10
    model_timeout_seconds: float = 120
    mcp_tool_timeout_seconds: float = 60

    @field_validator("secret_key")
    @classmethod
    def _secret_key_long_enough(cls, v: str) -> str:
        if len(v) < 32:
            raise ValueError("BE_SECRET_KEY must be at least 32 characters")
        return v

    @model_validator(mode="after")
    def _heartbeat_timeout_exceeds_interval(self) -> "Settings":
        if self.heartbeat_timeout_seconds <= 2 * self.heartbeat_interval_seconds:
            raise ValueError(
                "BE_HEARTBEAT_TIMEOUT_SECONDS must be more than twice BE_HEARTBEAT_INTERVAL_SECONDS"
            )
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings.model_validate({})
