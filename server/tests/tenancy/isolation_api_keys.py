from httpx import AsyncClient

from tests.isolation import IsolationCase, register


async def _create(client: AsyncClient) -> str:
    resp = await client.post("/api/v1/api-keys", json={"name": "isolation"})
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


register(
    IsolationCase(
        name="api_keys",
        table="api_keys",
        create=_create,
        item=lambda id: ("DELETE", f"/api/v1/api-keys/{id}"),
        list_url="/api/v1/api-keys",
    )
)
