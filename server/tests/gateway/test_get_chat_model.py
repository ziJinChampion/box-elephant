import uuid
from typing import Any

import httpx
import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from sqlalchemy import update

from box_elephant.db import get_engine
from box_elephant.errors import Invalid, NotFound
from box_elephant.gateway import service
from box_elephant.gateway.models import ModelProvider
from box_elephant.gateway.providers import PROVIDER_BUILDERS, RETRIABLE_ERRORS, ProviderConfig
from box_elephant.gateway.schemas import SamplingParams
from box_elephant.outbound import BlockedDestination, GuardedTransport
from box_elephant.settings import get_settings
from box_elephant.tenancy.scope import Principal, Scope
from tests.factories import project_client
from tests.fakes import RaisingChatModel, fake_model, patch_provider

SECRET = "sk-very-secret-value"
BASE_URL = "https://llm.example.com/v1"


def _scope(project) -> Scope:
    return Scope(project.id, project.org_id, "owner", Principal(None, None))


def _retriable() -> Exception:
    request = httpx.Request("POST", BASE_URL)
    return RETRIABLE_ERRORS[0](
        "rate limited", response=httpx.Response(429, request=request), body=None
    )


async def _setup(app, db, *models: tuple[str, list[str]]):
    """Create one provider and models given as (name, [fallback names]); model_id == name."""
    c, project = await project_client(app, db)
    resp = await c.post(
        "/api/v1/model-providers",
        json={"name": "p", "type": "openai_compatible", "base_url": BASE_URL, "secret": SECRET},
    )
    pid = resp.json()["id"]
    ids: dict[str, str] = {}
    for name, fallbacks in models:
        resp = await c.post(
            "/api/v1/models",
            json={
                "provider_id": pid,
                "name": name,
                "model_id": name,
                "fallbacks": [ids[f] for f in fallbacks],
            },
        )
        assert resp.status_code == 201, resp.text
        ids[name] = resp.json()["id"]
    return c, project, pid, {k: uuid.UUID(v) for k, v in ids.items()}


def _by_model_id(monkeypatch, models, built=None):
    def builder(config, model_id, params):
        if built is not None:
            built.append(model_id)
        return models[model_id]

    patch_provider(monkeypatch, "openai_compatible", builder)


async def test_returns_working_model(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("a", []))
    _by_model_id(monkeypatch, {"a": fake_model("pong")})
    chat = await service.get_chat_model(db, _scope(project), ids["a"])
    assert (await chat.ainvoke("ping")).content == "pong"


async def test_builder_receives_decrypted_key_base_url_and_params(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("a", []))
    calls = []

    def builder(config, model_id, params):
        calls.append((config, model_id, params))
        return fake_model("x")

    patch_provider(monkeypatch, "openai_compatible", builder)
    await service.get_chat_model(db, _scope(project), ids["a"], SamplingParams(temperature=0.2))
    assert calls == [
        (ProviderConfig("openai_compatible", BASE_URL, SECRET), "a", {"temperature": 0.2})
    ]


async def test_fallback_used_on_retriable_error(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    _by_model_id(monkeypatch, {"a": RaisingChatModel(_retriable()), "b": fake_model("backup")})
    chat = await service.get_chat_model(db, _scope(project), ids["a"])
    assert (await chat.ainvoke("ping")).content == "backup"


async def test_fallback_gets_same_params(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    seen = []

    def builder(config, model_id, params):
        seen.append(params)
        return fake_model("x")

    patch_provider(monkeypatch, "openai_compatible", builder)
    await service.get_chat_model(db, _scope(project), ids["a"], SamplingParams(max_tokens=5))
    assert seen == [{"max_tokens": 5}, {"max_tokens": 5}]


async def test_non_retriable_error_is_not_swallowed(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    _by_model_id(
        monkeypatch, {"a": RaisingChatModel(ValueError("boom")), "b": fake_model("backup")}
    )
    chat = await service.get_chat_model(db, _scope(project), ids["a"])
    with pytest.raises(ValueError, match="boom"):
        await chat.ainvoke("ping")


async def test_fallbacks_are_not_expanded_recursively(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("c", []), ("b", ["c"]), ("a", ["b"]))
    built: list[str] = []
    models = {
        "a": RaisingChatModel(_retriable()),
        "b": RaisingChatModel(_retriable()),
        "c": fake_model("c-was-called"),
    }
    _by_model_id(monkeypatch, models, built)
    chat = await service.get_chat_model(db, _scope(project), ids["a"])
    with pytest.raises(RETRIABLE_ERRORS[0]):
        await chat.ainvoke("ping")
    assert built == ["a", "b"]


async def test_archived_fallback_is_skipped(app, db, monkeypatch):
    c, project, _, ids = await _setup(app, db, ("b", []), ("d", []), ("a", ["b", "d"]))
    # Archive b directly (the API refuses while a references it).
    from box_elephant.gateway.models import Model

    await db.execute(update(Model).where(Model.id == ids["b"]).values(archived_at=Model.created_at))
    await db.commit()
    built: list[str] = []
    models = {"a": RaisingChatModel(_retriable()), "d": fake_model("from-d")}
    _by_model_id(monkeypatch, models, built)
    chat = await service.get_chat_model(db, _scope(project), ids["a"])
    assert (await chat.ainvoke("ping")).content == "from-d"
    assert built == ["a", "d"]


async def test_model_from_other_project_is_not_found(app, db, monkeypatch):
    _, _, _, ids = await _setup(app, db, ("a", []))
    _, other = await project_client(app, db)
    _by_model_id(monkeypatch, {"a": fake_model("x")})
    with pytest.raises(NotFound, match="model not found"):
        await service.get_chat_model(db, _scope(other), ids["a"])
    with pytest.raises(NotFound, match="model not found"):
        await service.get_chat_model(db, _scope(other), uuid.uuid4())


async def test_undecryptable_secret_is_invalid_not_500(app, db, monkeypatch):
    c, project, pid, ids = await _setup(app, db, ("a", []))
    _by_model_id(monkeypatch, {"a": fake_model("x")})
    await db.execute(
        update(ModelProvider).where(ModelProvider.id == pid).values(secret_enc="v1:garbage")
    )
    await db.commit()
    with pytest.raises(Invalid, match="secret cannot be decrypted"):
        await service.get_chat_model(db, _scope(project), ids["a"])
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    assert resp.status_code == 200
    assert resp.json()["ok"] is False and "secret cannot be decrypted" in resp.json()["error"]
    assert (await c.get("/api/v1/model-providers")).status_code == 200
    assert (await c.get("/api/v1/models")).status_code == 200


async def test_test_endpoint_ok(app, db, monkeypatch):
    c, _, _, ids = await _setup(app, db, ("a", []))
    _by_model_id(monkeypatch, {"a": fake_model("pong")})
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True and body["error"] is None
    assert isinstance(body["latency_ms"], int) and body["latency_ms"] >= 0


async def test_test_endpoint_not_found(app, db):
    c, _ = await project_client(app, db)
    assert (await c.post(f"/api/v1/models/{uuid.uuid4()}/test")).status_code == 404


async def test_test_endpoint_redacts_secret_and_truncates(app, db, monkeypatch):
    c, _, _, ids = await _setup(app, db, ("a", []))
    exc = RuntimeError(f"bad key {SECRET} " + "x" * 1000)
    _by_model_id(monkeypatch, {"a": RaisingChatModel(exc)})
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    body = resp.json()
    assert body["ok"] is False and body["latency_ms"] is None
    assert SECRET not in body["error"] and len(body["error"]) <= 300
    assert body["error"].startswith("RuntimeError: bad key ***")


async def test_openai_compatible_builder_uses_guarded_client(unit_env):
    builder = PROVIDER_BUILDERS["openai_compatible"]
    chat = builder(ProviderConfig("openai_compatible", "http://127.0.0.1:9/v1", None), "m", {})
    transport = chat.root_async_client._client._transport
    assert isinstance(transport, GuardedTransport)
    assert transport._max_response_bytes == 32 * 1024 * 1024
    # Each build gets its own client.
    other = builder(ProviderConfig("openai_compatible", "http://127.0.0.1:9/v1", None), "m", {})
    assert other.root_async_client._client is not chat.root_async_client._client


async def test_openai_compatible_requests_go_through_guard(unit_env):
    unit_env.setenv("BE_ALLOW_PRIVATE_NETWORK", "false")
    get_settings.cache_clear()
    builder = PROVIDER_BUILDERS["openai_compatible"]
    config = ProviderConfig("openai_compatible", "http://127.0.0.1:9/v1", None)
    chat = builder(config, "m", {"max_retries": 0})
    with pytest.raises(BlockedDestination):
        await chat.ainvoke("ping")
    # The sync path must not bypass the guard either.
    with pytest.raises(BlockedDestination):
        chat.invoke("ping")


@pytest.mark.parametrize("type_", ["openai", "anthropic"])
def test_hosted_builders_apply_key_model_and_params(unit_env, type_):
    params = {"temperature": 0.2, "top_p": 0.5, "max_tokens": 7}
    chat = PROVIDER_BUILDERS[type_](ProviderConfig(type_, None, SECRET), "m-1", params)
    assert (chat.model_name if type_ == "openai" else chat.model) == "m-1"
    key = chat.openai_api_key if type_ == "openai" else chat.anthropic_api_key
    assert key.get_secret_value() == SECRET
    assert (chat.temperature, chat.top_p, chat.max_tokens) == (0.2, 0.5, 7)


async def test_test_endpoint_closes_built_clients(app, db, monkeypatch):
    c, _, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    real = PROVIDER_BUILDERS["openai_compatible"]
    built = []

    def builder(config, model_id, params):
        # Unreachable local port, no retries: fails fast without leaving the machine.
        local = ProviderConfig(config.type, "http://127.0.0.1:9/v1", config.api_key)
        chat = real(local, model_id, {**params, "max_retries": 0})
        built.append(chat)
        return chat

    patch_provider(monkeypatch, "openai_compatible", builder)
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    assert resp.json()["ok"] is False
    assert len(built) == 2
    assert all(chat.root_async_client._client.is_closed for chat in built)


async def test_close_chat_model_closes_anthropic_client(unit_env):
    def build() -> Any:
        return PROVIDER_BUILDERS["anthropic"](ProviderConfig("anthropic", None, SECRET), "m", {})

    used, untouched = build(), build()
    client = used._async_client  # built on first use, like a real call does
    await service.close_chat_model(used)
    await service.close_chat_model(untouched)
    assert client._client.is_closed
    assert "_async_client" not in vars(untouched)  # closing must not build a client


class _PoolProbe(BaseChatModel):
    """Records how many pooled DB connections are checked out while the model is called."""

    seen: list[int]

    @property
    def _llm_type(self) -> str:
        return "probe"

    def _generate(self, messages: list[BaseMessage], *args: Any, **kwargs: Any) -> ChatResult:
        raise NotImplementedError

    async def _agenerate(
        self, messages: list[BaseMessage], *args: Any, **kwargs: Any
    ) -> ChatResult:
        self.seen.append(get_engine().pool.checkedout())
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="pong"))])


async def test_test_endpoint_holds_no_db_connection_during_call(app, db, monkeypatch):
    c, _, _, ids = await _setup(app, db, ("a", []))
    probe = _PoolProbe(seen=[])
    _by_model_id(monkeypatch, {"a": probe})
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    assert resp.json()["ok"] is True
    assert probe.seen == [0]


@pytest.mark.parametrize("type_", ["openai", "anthropic", "openai_compatible"])
def test_builders_set_timeout_and_retries(unit_env, type_):
    config = ProviderConfig(type_, "http://127.0.0.1:9/v1" if "compat" in type_ else None, SECRET)
    chat = PROVIDER_BUILDERS[type_](config, "m", {})
    timeout = chat.default_request_timeout if type_ == "anthropic" else chat.request_timeout
    assert timeout == get_settings().model_timeout_seconds
    assert chat.max_retries == 2


async def test_secrets_collector(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    _by_model_id(monkeypatch, {"a": fake_model("x"), "b": fake_model("y")})
    secrets: list[str] = []
    await service.get_chat_model(db, _scope(project), ids["a"], secrets=secrets)
    assert secrets == [SECRET, SECRET]


async def test_failed_fallback_build_closes_primary(app, db, monkeypatch):
    _, project, _, ids = await _setup(app, db, ("b", []), ("a", ["b"]))
    closed = []

    class _Client:
        async def close(self):
            closed.append(True)

    class _Holder(BaseChatModel):
        @property
        def _llm_type(self) -> str:
            return "holder"

        @property
        def root_async_client(self):
            return _Client()

        def _generate(self, *args: Any, **kwargs: Any) -> ChatResult:
            raise NotImplementedError

    def builder(config, model_id, params):
        if model_id == "b":
            raise RuntimeError("boom")
        return _Holder()

    patch_provider(monkeypatch, "openai_compatible", builder)
    with pytest.raises(RuntimeError, match="boom"):
        await service.get_chat_model(db, _scope(project), ids["a"])
    assert closed == [True]


async def test_test_endpoint_builder_error_is_ok_false(app, db, monkeypatch):
    c, _, _, ids = await _setup(app, db, ("a", []))

    def builder(config, model_id, params):
        raise RuntimeError(f"boom {SECRET}")

    patch_provider(monkeypatch, "openai_compatible", builder)
    resp = await c.post(f"/api/v1/models/{ids['a']}/test")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is False and SECRET not in body["error"]
