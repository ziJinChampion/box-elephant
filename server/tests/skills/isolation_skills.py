from httpx import AsyncClient

from tests.isolation import IsolationCase, register
from tests.skills.helpers import make_skill_zip


async def _create(client: AsyncClient) -> str:
    resp = await client.post(
        "/api/v1/skills", files={"file": ("s.zip", make_skill_zip(), "application/zip")}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


register(
    IsolationCase(
        name="skills",
        table="skills",
        create=_create,
        item=lambda id: ("GET", f"/api/v1/skills/{id}"),
        list_url="/api/v1/skills",
    )
)
