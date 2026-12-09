import asyncio

import pytest
from sqlalchemy import func, select

from box_elephant.agents.models import AgentVersion
from tests.agents.helpers import URL, make_agent, make_model, publish
from tests.factories import api_key_client, project_client


async def _setup(app, db):
    c, project = await project_client(app, db)
    model = await make_model(c)
    return c, project, model


async def _versions(db) -> int:
    return (await db.execute(select(func.count()).select_from(AgentVersion))).scalar_one()


async def test_create_publishes_v1(app, db):
    c, _, model = await _setup(app, db)
    body = await make_agent(c, "bot", {"model": model}, description="helps", note="first")
    assert set(body) == {
        "id",
        "name",
        "description",
        "kind",
        "current_version",
        "created_at",
        "config",
        "outdated_refs",
    }
    assert body["current_version"] == 1 and body["kind"] == "hosted"
    assert body["description"] == "helps"
    assert body["config"]["model"] == model
    assert body["config"]["limits"] == {
        "max_steps": 50,
        "max_tokens_per_run": 200_000,
        "compact_at_tokens": 100_000,
    }
    assert body["outdated_refs"] == []
    assert (await c.get(f"{URL}/{body['id']}")).json() == body
    listed = (await c.get(URL)).json()
    assert [a["id"] for a in listed] == [body["id"]]
    assert "config" not in listed[0]
    v1 = (await c.get(f"{URL}/{body['id']}/versions/1")).json()
    assert set(v1) == {"agent_id", "version", "config", "note", "created_by", "created_at"}
    assert v1["note"] == "first" and v1["config"] == body["config"]


@pytest.mark.parametrize("name", ["My Agent", "a_b", "-a", "a-", "", "a" * 65, "助手"])
async def test_name_rules_reject(app, db, name):
    c, _, model = await _setup(app, db)
    resp = await c.post(URL, json={"name": name, "config": {"model": model}})
    assert resp.status_code == 422, name


@pytest.mark.parametrize(
    "extra",
    [{"description": "a\u0000b"}, {"config_extra": {"system_prompt": "a\u0000b"}}],
    ids=["text-column", "jsonb-column"],
)
async def test_nul_in_input_is_422(app, db, extra):
    c, _, model = await _setup(app, db)
    config = {"model": model, **extra.pop("config_extra", {})}
    resp = await c.post(URL, json={"name": "bot", "config": config, **extra})
    assert resp.status_code == 422, resp.text
    assert resp.json() == {"detail": "invalid characters in input"}
    assert await _versions(db) == 0


async def test_name_rules_accept_conflict_and_reuse(app, db):
    c, _, model = await _setup(app, db)
    first = await make_agent(c, "support-bot", {"model": model})
    await make_agent(c, "a" * 64, {"model": model})
    resp = await c.post(URL, json={"name": "support-bot", "config": {"model": model}})
    assert resp.status_code == 409
    assert resp.json() == {"detail": "name already exists"}
    assert (await c.delete(f"{URL}/{first['id']}")).status_code == 204
    await make_agent(c, "support-bot", {"model": model})


async def test_publish_new_version(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    v = await publish(c, a["id"], {"model": model, "system_prompt": "hi"}, 1)
    assert v["version"] == 2 and v["agent_id"] == a["id"]
    assert v["config"]["system_prompt"] == "hi"
    detail = (await c.get(f"{URL}/{a['id']}")).json()
    assert detail["current_version"] == 2 and detail["config"]["system_prompt"] == "hi"
    versions = (await c.get(f"{URL}/{a['id']}/versions")).json()
    assert [x["version"] for x in versions] == [2, 1]
    assert set(versions[0]) == {"agent_id", "version", "note", "created_by", "created_at"}


async def test_stale_base_version_is_409(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    await publish(c, a["id"], {"model": model}, 1)
    resp = await c.post(
        f"{URL}/{a['id']}/versions", json={"config": {"model": model}, "base_version": 1}
    )
    assert resp.status_code == 409
    assert resp.json() == {"detail": "stale base_version", "current_version": 2}


async def test_concurrent_publish_with_same_base(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    body = {"config": {"model": model}, "base_version": 1}
    r = await asyncio.gather(
        c.post(f"{URL}/{a['id']}/versions", json=body),
        c.post(f"{URL}/{a['id']}/versions", json=body),
    )
    assert sorted(x.status_code for x in r) == [201, 409], [x.text for x in r]
    assert await _versions(db) == 2


async def test_activate_rolls_back_without_new_version(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    await publish(c, a["id"], {"model": model, "system_prompt": "v2"}, 1)
    resp = await c.post(f"{URL}/{a['id']}/versions/1/activate")
    assert resp.status_code == 200, resp.text
    assert resp.json()["current_version"] == 1
    assert "config" not in resp.json()
    detail = (await c.get(f"{URL}/{a['id']}")).json()
    assert detail["current_version"] == 1 and detail["config"]["system_prompt"] == ""
    assert await _versions(db) == 2
    assert (await c.post(f"{URL}/{a['id']}/versions/9/activate")).status_code == 404
    # Publishing after a rollback appends after the highest version, based on the pointer.
    v = await publish(c, a["id"], {"model": model}, 1)
    assert v["version"] == 3


async def test_created_by(app, db):
    c, _, model = await _setup(app, db)
    me = (await c.get("/api/v1/auth/me")).json()
    a = await make_agent(c, "bot", {"model": model})
    v1 = (await c.get(f"{URL}/{a['id']}/versions/1")).json()
    assert v1["created_by"] == me["user"]["id"]
    key = await api_key_client(app, c)
    v2 = await publish(key, a["id"], {"model": model}, 1)
    assert v2["created_by"] is None


async def test_patch_description_only(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    resp = await c.patch(f"{URL}/{a['id']}", json={"description": "new"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["description"] == "new" and "config" not in resp.json()
    assert (await c.patch(f"{URL}/{a['id']}", json={"name": "other"})).status_code == 422
    assert (
        await c.patch(f"{URL}/{a['id']}", json={"description": "x", "name": "o"})
    ).status_code == 422
    assert (await c.patch(f"{URL}/{a['id']}", json={"description": "x" * 1025})).status_code == 422
    assert (await c.get(f"{URL}/{a['id']}")).json()["name"] == "bot"


async def test_delete_archives(app, db):
    c, _, model = await _setup(app, db)
    a = await make_agent(c, "bot", {"model": model})
    assert (await c.delete(f"{URL}/{a['id']}")).status_code == 204
    assert (await c.get(URL)).json() == []
    assert (await c.get(f"{URL}/{a['id']}")).status_code == 404
    assert (await c.get(f"{URL}/{a['id']}/versions")).status_code == 404
    assert (await c.delete(f"{URL}/{a['id']}")).status_code == 404


async def test_child_routes_are_invisible_from_other_project(app, db):
    a, _, model = await _setup(app, db)
    b, _ = await project_client(app, db)
    agent = await make_agent(a, "bot", {"model": model})
    base = f"{URL}/{agent['id']}"
    for path in ("/versions", "/versions/1"):
        assert (await b.get(base + path)).status_code == 404, path
    assert (await b.post(base + "/versions/1/activate")).status_code == 404
    resp = await b.post(base + "/versions", json={"config": {"model": model}, "base_version": 1})
    assert resp.status_code == 404
    assert (await b.patch(base, json={"description": "x"})).status_code == 404
    assert (await b.delete(base)).status_code == 404
