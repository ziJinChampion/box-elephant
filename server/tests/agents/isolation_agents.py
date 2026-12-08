from httpx import AsyncClient

from tests.agents.helpers import make_agent, make_model
from tests.isolation import IsolationCase, register


async def _create(client: AsyncClient) -> str:
    model = await make_model(client, "iso-agent")
    return str((await make_agent(client, "iso", {"model": model}))["id"])


register(
    IsolationCase(
        name="agents",
        table="agents",
        create=_create,
        item=lambda id: ("GET", f"/api/v1/agents/{id}"),
        list_url="/api/v1/agents",
    )
)
