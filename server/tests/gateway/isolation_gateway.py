from httpx import AsyncClient

from tests.isolation import IsolationCase, register

PROVIDER = {"name": "iso", "type": "openai_compatible", "base_url": "https://llm.example.com/v1"}


async def _create_provider(client: AsyncClient) -> str:
    resp = await client.post("/api/v1/model-providers", json=PROVIDER)
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def _create_model(client: AsyncClient) -> str:
    provider_id = await _create_provider(client)
    resp = await client.post(
        "/api/v1/models", json={"provider_id": provider_id, "name": "iso", "model_id": "m"}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


register(
    IsolationCase(
        name="model_providers",
        table="model_providers",
        create=_create_provider,
        item=lambda id: ("DELETE", f"/api/v1/model-providers/{id}"),
        list_url="/api/v1/model-providers",
    )
)
register(
    IsolationCase(
        name="models",
        table="models",
        create=_create_model,
        item=lambda id: ("DELETE", f"/api/v1/models/{id}"),
        list_url="/api/v1/models",
    )
)
