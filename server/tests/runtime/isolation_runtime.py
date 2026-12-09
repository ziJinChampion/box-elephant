from httpx import AsyncClient

from tests.isolation import IsolationCase, register


async def _create(client: AsyncClient) -> str:
    resp = await client.post("/api/lg/threads", json={})
    assert resp.status_code == 200, resp.text
    return str(resp.json()["thread_id"])


register(
    IsolationCase(
        name="threads",
        table="threads",
        create=_create,
        item=lambda id: ("GET", f"/api/lg/threads/{id}"),
        list_url="/api/v1/threads",
    )
)
