from functools import lru_cache

from pydantic import field_validator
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

    @field_validator("secret_key")
    @classmethod
    def _secret_key_long_enough(cls, v: str) -> str:
        if len(v) < 32:
            raise ValueError("BE_SECRET_KEY must be at least 32 characters")
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings.model_validate({})
