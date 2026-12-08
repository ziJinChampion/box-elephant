import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Response

from box_elephant.db import SessionDep
from box_elephant.gateway import service
from box_elephant.gateway.models import Model, ModelProvider
from box_elephant.gateway.schemas import (
    ModelCreate,
    ModelOut,
    ModelUpdate,
    ProviderCreate,
    ProviderOut,
    ProviderUpdate,
    TestResult,
)
from box_elephant.tenancy.scope import Scope, project_scope

router = APIRouter(prefix="/api/v1")
ScopeDep = Annotated[Scope, Depends(project_scope)]


def _provider_out(p: ModelProvider) -> ProviderOut:
    return ProviderOut(
        id=p.id,
        name=p.name,
        type=p.type,
        base_url=p.base_url,
        has_secret=p.secret_enc is not None,
        created_at=p.created_at,
    )


def _model_out(m: Model) -> ModelOut:
    return ModelOut.model_validate(m, from_attributes=True)


@router.get("/model-providers")
async def list_providers(db: SessionDep, scope: ScopeDep) -> list[ProviderOut]:
    return [_provider_out(p) for p in await service.list_providers(db, scope)]


@router.post("/model-providers", status_code=201)
async def create_provider(body: ProviderCreate, db: SessionDep, scope: ScopeDep) -> ProviderOut:
    return _provider_out(await service.create_provider(db, scope, body))


@router.patch("/model-providers/{provider_id}")
async def update_provider(
    provider_id: uuid.UUID, body: ProviderUpdate, db: SessionDep, scope: ScopeDep
) -> ProviderOut:
    return _provider_out(await service.update_provider(db, scope, provider_id, body))


@router.delete("/model-providers/{provider_id}", status_code=204)
async def delete_provider(provider_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> Response:
    await service.archive_provider(db, scope, provider_id)
    return Response(status_code=204)


@router.get("/models")
async def list_models(db: SessionDep, scope: ScopeDep) -> list[ModelOut]:
    return [_model_out(m) for m in await service.list_models(db, scope)]


@router.post("/models", status_code=201)
async def create_model(body: ModelCreate, db: SessionDep, scope: ScopeDep) -> ModelOut:
    return _model_out(await service.create_model(db, scope, body))


@router.patch("/models/{model_id}")
async def update_model(
    model_id: uuid.UUID, body: ModelUpdate, db: SessionDep, scope: ScopeDep
) -> ModelOut:
    return _model_out(await service.update_model(db, scope, model_id, body))


@router.delete("/models/{model_id}", status_code=204)
async def delete_model(model_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> Response:
    await service.archive_model(db, scope, model_id)
    return Response(status_code=204)


@router.post("/models/{model_id}/test")
async def test_model(model_id: uuid.UUID, db: SessionDep, scope: ScopeDep) -> TestResult:
    return await service.test_model(db, scope, model_id)
