from typing import Any

import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.messages import BaseMessage
from langchain_core.outputs import ChatResult

from box_elephant.gateway import providers
from box_elephant.gateway.providers import ProviderBuilder


def fake_model(*replies: str) -> BaseChatModel:
    return FakeListChatModel(responses=list(replies))


class RaisingChatModel(BaseChatModel):
    exc: Exception

    def __init__(self, exc: Exception, **kwargs: Any) -> None:
        super().__init__(exc=exc, **kwargs)

    @property
    def _llm_type(self) -> str:
        return "raising"

    def _generate(self, messages: list[BaseMessage], *args: Any, **kwargs: Any) -> ChatResult:
        raise self.exc


def patch_provider(monkeypatch: pytest.MonkeyPatch, type_: str, builder: ProviderBuilder) -> None:
    monkeypatch.setitem(providers.PROVIDER_BUILDERS, type_, builder)
