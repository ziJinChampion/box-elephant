from httpx import AsyncClient

from tests.skills.helpers import make_skill_zip

URL = "/api/v1/agents"


async def make_model(c: AsyncClient, name: str = "m") -> str:
    resp = await c.post(
        "/api/v1/model-providers",
        json={"name": name, "type": "openai_compatible", "base_url": "https://h.example.com/v1"},
    )
    assert resp.status_code == 201, resp.text
    resp = await c.post(
        "/api/v1/models", json={"provider_id": resp.json()["id"], "name": name, "model_id": "x"}
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def make_mcp(c: AsyncClient, name: str = "srv") -> str:
    # Nothing listens on port 9: creation records status=error without leaving the host.
    resp = await c.post(
        "/api/v1/mcp-servers",
        json={"name": name, "url": "http://127.0.0.1:9/mcp", "auth_type": "none"},
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def make_skill(c: AsyncClient, name: str = "sk") -> str:
    resp = await c.post(
        "/api/v1/skills",
        files={"file": ("s.zip", make_skill_zip(name=name), "application/zip")},
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


async def bump_skill(c: AsyncClient, skill_id: str, name: str = "sk", body: str = "v2") -> None:
    resp = await c.post(
        f"/api/v1/skills/{skill_id}/versions",
        files={"file": ("s.zip", make_skill_zip(name=name, body=body), "application/zip")},
    )
    assert resp.status_code == 201, resp.text


async def make_agent(c: AsyncClient, name: str, config: dict, **extra) -> dict:
    resp = await c.post(URL, json={"name": name, "config": config, **extra})
    assert resp.status_code == 201, resp.text
    return resp.json()


async def publish(c: AsyncClient, agent_id: str, config: dict, base: int) -> dict:
    resp = await c.post(f"{URL}/{agent_id}/versions", json={"config": config, "base_version": base})
    assert resp.status_code == 201, resp.text
    return resp.json()
