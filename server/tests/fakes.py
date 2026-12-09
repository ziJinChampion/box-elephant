import json
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

import pytest
from langchain_core.callbacks import AsyncCallbackManagerForLLMRun
from langchain_core.language_models import BaseChatModel, LanguageModelInput
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, BaseMessage
from langchain_core.messages.ai import UsageMetadata
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from langchain_core.runnables import Runnable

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


class ScriptedChatModel(BaseChatModel):
    """Replies with `fn(history)`, so a replayed history gets the same reply. Streams the text
    one character per chunk, then a final chunk carrying the tool calls."""

    fn: Callable[[list[BaseMessage]], AIMessage]
    bound: list[Any] = []

    @property
    def _llm_type(self) -> str:
        return "scripted"

    def bind_tools(
        self,
        tools: Sequence[dict[str, Any] | type | Callable[..., Any] | Any],
        *,
        tool_choice: str | None = None,
        **kwargs: Any,
    ) -> Runnable[LanguageModelInput, AIMessage]:
        self.bound = list(tools)
        return self

    def _usage(self) -> dict[str, Any]:
        usage = UsageMetadata(input_tokens=3, output_tokens=2, total_tokens=5)
        return {"usage_metadata": usage, "response_metadata": {"model_name": "scripted"}}

    def _generate(self, messages: list[BaseMessage], *args: Any, **kwargs: Any) -> ChatResult:
        reply = self.fn(messages).model_copy(update=self._usage())
        return ChatResult(generations=[ChatGeneration(message=reply)])

    async def _astream(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: AsyncCallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[ChatGenerationChunk]:
        reply = self.fn(messages)
        for ch in reply.text:
            yield ChatGenerationChunk(message=AIMessageChunk(content=ch))
        calls = [
            {"name": c["name"], "args": json.dumps(c["args"]), "id": c["id"], "index": i}
            for i, c in enumerate(reply.tool_calls)
        ]
        last = AIMessageChunk(content="", tool_call_chunks=calls, **self._usage())
        yield ChatGenerationChunk(message=last)


def patch_provider(monkeypatch: pytest.MonkeyPatch, type_: str, builder: ProviderBuilder) -> None:
    monkeypatch.setitem(providers.PROVIDER_BUILDERS, type_, builder)
