import asyncio
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from langchain_core.language_models import BaseChatModel, LanguageModelInput
from langchain_core.messages import BaseMessage
from langchain_core.runnables import RunnableWithFallbacks
from sqlalchemy import Select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.crypto import SecretDecryptError, decrypt_secret, encrypt_secret, redact
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.gateway.models import Model, ModelProvider
from box_elephant.gateway.providers import PROVIDER_BUILDERS, RETRIABLE_ERRORS, ProviderConfig
from box_elephant.gateway.schemas import (
    ModelCreate,
    ModelUpdate,
    ProviderCreate,
    ProviderUpdate,
    SamplingParams,
    TestResult,
)
from box_elephant.outbound import validate_outbound_url
from box_elephant.tenancy.scope import Scope, scoped

MAX_FALLBACKS = 3
TEST_TIMEOUT = 30.0
ERROR_MAX = 300

# Archiving takes FOR UPDATE on the row; anything that starts referencing a row takes FOR KEY
# SHARE on it. The two conflict (so archive-vs-reference races serialise and the loser re-checks
# against the committed state), while concurrent referencers and ordinary updates do not.
Lock = Literal["archive", "reference"] | None

ChatModel = BaseChatModel | RunnableWithFallbacks[LanguageModelInput, BaseMessage]


async def _flush_unique(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict("name already exists") from None


# --- providers ---


async def list_providers(db: AsyncSession, scope: Scope) -> Sequence[ModelProvider]:
    stmt = scoped(ModelProvider, scope).where(ModelProvider.archived_at.is_(None))
    return (
        (await db.execute(stmt.order_by(ModelProvider.created_at, ModelProvider.id)))
        .scalars()
        .all()
    )


def _locked[T](stmt: Select[T], lock: Lock) -> Select[T]:
    if lock is None:
        return stmt
    return stmt.with_for_update(
        read=lock == "reference", key_share=lock == "reference"
    ).execution_options(populate_existing=True)


async def get_provider(
    db: AsyncSession, scope: Scope, provider_id: uuid.UUID, *, lock: Lock = None
) -> ModelProvider:
    stmt = scoped(ModelProvider, scope).where(
        ModelProvider.id == provider_id, ModelProvider.archived_at.is_(None)
    )
    provider = (await db.execute(_locked(stmt, lock))).scalar_one_or_none()
    if provider is None:
        raise NotFound("provider not found")
    return provider


async def create_provider(db: AsyncSession, scope: Scope, body: ProviderCreate) -> ModelProvider:
    if body.type not in PROVIDER_BUILDERS:
        raise Invalid("unknown provider type")
    base_url = body.base_url
    if body.type == "openai_compatible":
        if base_url is None:
            raise Invalid("base_url is required for this provider type")
        base_url = validate_outbound_url(base_url)
    else:
        if base_url is not None:
            raise Invalid("base_url is not allowed for this provider type")
        if body.secret is None:
            raise Invalid("secret is required for this provider type")
    provider = ModelProvider(
        project_id=scope.project_id,
        name=body.name,
        type=body.type,
        base_url=base_url,
        secret_enc=encrypt_secret(body.secret) if body.secret is not None else None,
    )
    db.add(provider)
    await _flush_unique(db)
    return provider


async def update_provider(
    db: AsyncSession, scope: Scope, provider_id: uuid.UUID, body: ProviderUpdate
) -> ModelProvider:
    provider = await get_provider(db, scope, provider_id)
    if body.name is not None:
        provider.name = body.name
    if body.secret is not None:
        provider.secret_enc = encrypt_secret(body.secret)
    await _flush_unique(db)
    return provider


async def archive_provider(db: AsyncSession, scope: Scope, provider_id: uuid.UUID) -> None:
    provider = await get_provider(db, scope, provider_id, lock="archive")
    in_use = (
        await db.execute(
            scoped(Model, scope)
            .where(Model.provider_id == provider.id, Model.archived_at.is_(None))
            .limit(1)
        )
    ).first()
    if in_use is not None:
        raise Conflict("provider has models")
    provider.archived_at = datetime.now(UTC)
    provider.secret_enc = None
    await db.flush()


# --- models ---


async def list_models(db: AsyncSession, scope: Scope) -> Sequence[Model]:
    stmt = scoped(Model, scope).where(Model.archived_at.is_(None))
    return (await db.execute(stmt.order_by(Model.created_at, Model.id))).scalars().all()


async def get_model(
    db: AsyncSession, scope: Scope, model_id: uuid.UUID, *, lock: Lock = None
) -> Model:
    stmt = scoped(Model, scope).where(Model.id == model_id, Model.archived_at.is_(None))
    model = (await db.execute(_locked(stmt, lock))).scalar_one_or_none()
    if model is None:
        raise NotFound("model not found")
    return model


async def _check_fallbacks(
    db: AsyncSession, scope: Scope, fallbacks: list[uuid.UUID], self_id: uuid.UUID | None
) -> list[str]:
    if len(fallbacks) > MAX_FALLBACKS:
        raise Invalid("too many fallbacks")
    if len(set(fallbacks)) != len(fallbacks):
        raise Invalid("duplicate fallback")
    if self_id in fallbacks:
        raise Invalid("model cannot be its own fallback")
    if fallbacks:
        stmt = scoped(Model, scope).where(Model.id.in_(fallbacks), Model.archived_at.is_(None))
        found = (await db.execute(_locked(stmt, "reference"))).scalars().all()
        if len(found) != len(fallbacks):
            raise Invalid("fallback model not found")
    return [str(f) for f in fallbacks]


async def create_model(db: AsyncSession, scope: Scope, body: ModelCreate) -> Model:
    try:
        await get_provider(db, scope, body.provider_id, lock="reference")
    except NotFound:
        raise Invalid("provider not found") from None
    model = Model(
        project_id=scope.project_id,
        provider_id=body.provider_id,
        name=body.name,
        model_id=body.model_id,
        fallbacks=await _check_fallbacks(db, scope, body.fallbacks, None),
    )
    db.add(model)
    await _flush_unique(db)
    return model


async def update_model(
    db: AsyncSession, scope: Scope, model_id: uuid.UUID, body: ModelUpdate
) -> Model:
    model = await get_model(db, scope, model_id)
    # Query before mutating: a dirty name would autoflush inside the SELECT, outside
    # _flush_unique, turning a name conflict into a 500.
    if body.fallbacks is not None:
        model.fallbacks = await _check_fallbacks(db, scope, body.fallbacks, model.id)
    if body.name is not None:
        model.name = body.name
    await _flush_unique(db)
    return model


async def archive_model(db: AsyncSession, scope: Scope, model_id: uuid.UUID) -> None:
    model = await get_model(db, scope, model_id, lock="archive")
    referenced = (
        await db.execute(
            scoped(Model, scope)
            .where(Model.archived_at.is_(None), Model.fallbacks.contains([str(model.id)]))
            .limit(1)
        )
    ).first()
    if referenced is not None:
        raise Conflict("model is used as a fallback")
    model.archived_at = datetime.now(UTC)
    await db.flush()


# --- chat models ---


async def _load_active(
    db: AsyncSession, scope: Scope, ids: Sequence[uuid.UUID]
) -> dict[uuid.UUID, tuple[Model, ModelProvider]]:
    rows = await db.execute(
        scoped(Model, scope)
        .add_columns(ModelProvider)
        .join(ModelProvider, ModelProvider.id == Model.provider_id)
        .where(
            ModelProvider.project_id == scope.project_id,
            Model.id.in_(ids),
            Model.archived_at.is_(None),
            ModelProvider.archived_at.is_(None),
        )
    )
    return {m.id: (m, p) for m, p in rows.all()}


def _build(
    model: Model, provider: ModelProvider, params: dict[str, object], secrets: list[str]
) -> BaseChatModel:
    api_key = None
    if provider.secret_enc is not None:
        try:
            api_key = decrypt_secret(provider.secret_enc)
        except SecretDecryptError:
            raise Invalid("secret cannot be decrypted") from None
        secrets.append(api_key)
    config = ProviderConfig(provider.type, provider.base_url, api_key)
    return PROVIDER_BUILDERS[provider.type](config, model.model_id, params)


async def _chat_model(
    db: AsyncSession,
    scope: Scope,
    model_id: uuid.UUID,
    params: SamplingParams | None,
    secrets: list[str],
) -> ChatModel:
    found = await _load_active(db, scope, [model_id])
    if model_id not in found:
        raise NotFound("model not found")
    kwargs = params.model_dump(exclude_none=True) if params else {}
    model, provider = found[model_id]
    primary = _build(model, provider, kwargs, secrets)
    built: list[BaseChatModel] = []
    try:
        fallback_ids = [uuid.UUID(f) for f in model.fallbacks]
        fallbacks = await _load_active(db, scope, fallback_ids) if fallback_ids else {}
        # Only this model's own fallbacks, in order; archived ones are skipped, never expanded.
        for f in fallback_ids:
            if f in fallbacks:
                built.append(_build(*fallbacks[f], kwargs, secrets))
    except BaseException:
        for m in (primary, *built):
            await _close_one(m)
        raise
    if not built:
        return primary
    return primary.with_fallbacks(built, exceptions_to_handle=RETRIABLE_ERRORS)


async def get_chat_model(
    db: AsyncSession,
    scope: Scope,
    model_id: uuid.UUID,
    params: SamplingParams | None = None,
    *,
    secrets: list[str] | None = None,
) -> ChatModel:
    """`secrets`, when given, receives the plaintext keys decrypted for this build (callers
    use it to redact error messages)."""
    return await _chat_model(db, scope, model_id, params, secrets if secrets is not None else [])


async def _close_one(m: object) -> None:
    # openai: root_async_client. anthropic: the `_async_client` cached_property, read from
    # vars() so a client that was never built is not built just to be closed.
    for client in (getattr(m, "root_async_client", None), vars(m).get("_async_client")):
        if client is not None:
            await client.close()


async def close_chat_model(chat: ChatModel) -> None:
    # Closes the per-build HTTP clients (the guarded one for openai_compatible). Neither
    # langchain-openai nor langchain-anthropic shares async clients between models, so this
    # cannot close someone else's.
    models = [chat.runnable, *chat.fallbacks] if isinstance(chat, RunnableWithFallbacks) else [chat]
    for m in models:
        await _close_one(m)


async def test_model(db: AsyncSession, scope: Scope, model_id: uuid.UUID) -> TestResult:
    await get_model(db, scope, model_id)  # unknown model is a 404, not a failed test
    secrets: list[str] = []
    try:
        chat = await _chat_model(db, scope, model_id, None, secrets)
    except Invalid as exc:  # undecryptable secret, unusable config
        return TestResult(ok=False, latency_ms=None, error=exc.detail)
    except SQLAlchemyError:
        raise
    except Exception as exc:  # builder failure: report it, never a 500
        error = redact(f"{type(exc).__name__}: {exc}", *secrets)[:ERROR_MAX]
        return TestResult(ok=False, latency_ms=None, error=error)
    # Return the pooled DB connection before the outbound call (up to TEST_TIMEOUT), so slow
    # tenant endpoints cannot exhaust the pool.
    await db.commit()
    try:
        async with asyncio.timeout(TEST_TIMEOUT):
            start = time.monotonic()
            await chat.ainvoke("ping")
    except Exception as exc:
        error = redact(f"{type(exc).__name__}: {exc}", *secrets)[:ERROR_MAX]
        return TestResult(ok=False, latency_ms=None, error=error)
    finally:
        await close_chat_model(chat)
    return TestResult(ok=True, latency_ms=int((time.monotonic() - start) * 1000), error=None)
