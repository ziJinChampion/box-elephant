"""Provider type -> chat model builder. A new provider type is one entry here plus its CHECK value
on `model_providers.type`."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import anthropic
import httpx
import openai
from langchain_anthropic import ChatAnthropic
from langchain_core.language_models import BaseChatModel
from langchain_openai import ChatOpenAI
from pydantic import SecretStr

from box_elephant.outbound import BlockedDestination, guarded_client
from box_elephant.settings import get_settings

MAX_RESPONSE_BYTES = 32 * 1024 * 1024  # per HTTP response from a tenant endpoint
MODEL_MAX_RETRIES = 2


@dataclass(frozen=True)
class ProviderConfig:
    type: str
    base_url: str | None
    api_key: str | None


ProviderBuilder = Callable[[ProviderConfig, str, dict[str, Any]], BaseChatModel]


class _NoSyncTransport(httpx.BaseTransport):
    # The guard is async-only; a sync call would otherwise use an unguarded default client.
    def handle_request(self, request: httpx.Request) -> httpx.Response:
        raise BlockedDestination


def _secret(api_key: str | None) -> SecretStr:
    # openai/anthropic types always have a key (enforced on create).
    return SecretStr(api_key or "")


def _limits(params: dict[str, Any]) -> dict[str, Any]:
    # Per-request timeout and bounded retries; explicit params still win (tests set max_retries=0).
    return {
        "timeout": get_settings().model_timeout_seconds,
        "max_retries": MODEL_MAX_RETRIES,
        **params,
    }


def _openai(config: ProviderConfig, model: str, params: dict[str, Any]) -> BaseChatModel:
    return ChatOpenAI(
        model=model,
        api_key=_secret(config.api_key),
        **_limits(params),
    )


def _anthropic(config: ProviderConfig, model: str, params: dict[str, Any]) -> BaseChatModel:
    return ChatAnthropic(
        model_name=model,
        api_key=_secret(config.api_key),
        **_limits(params),
    )


def _openai_compatible(config: ProviderConfig, model: str, params: dict[str, Any]) -> BaseChatModel:
    # The only type that calls a tenant URL: fresh guarded client per build (never shared).
    # A placeholder key stops the SDK from falling back to the operator's OPENAI_API_KEY.
    return ChatOpenAI(
        model=model,
        api_key=_secret(config.api_key or "not-needed"),
        base_url=config.base_url,
        http_async_client=guarded_client(max_response_bytes=MAX_RESPONSE_BYTES),
        http_client=httpx.Client(transport=_NoSyncTransport()),
        **_limits(params),
    )


PROVIDER_BUILDERS: dict[str, ProviderBuilder] = {
    "openai": _openai,
    "anthropic": _anthropic,
    "openai_compatible": _openai_compatible,
}

# Rate limits, timeouts (APITimeoutError subclasses APIConnectionError), connection errors, 5xx.
RETRIABLE_ERRORS: tuple[type[Exception], ...] = (
    openai.RateLimitError,
    openai.APIConnectionError,
    openai.InternalServerError,
    anthropic.RateLimitError,
    anthropic.APIConnectionError,
    anthropic.InternalServerError,
)
