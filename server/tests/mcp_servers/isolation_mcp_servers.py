from httpx import AsyncClient

from tests.isolation import IsolationCase, register

# Nothing listens on port 9 (discard): creation records status=error without leaving the host.
SERVER = {"name": "iso", "url": "http://127.0.0.1:9/mcp", "auth_type": "none"}


async def _create(client: AsyncClient) -> str:
    resp = await client.post("/api/v1/mcp-servers", json=SERVER)
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


register(
    IsolationCase(
        name="mcp_servers",
        table="mcp_servers",
        create=_create,
        item=lambda id: ("GET", f"/api/v1/mcp-servers/{id}"),
        list_url="/api/v1/mcp-servers",
    )
)
