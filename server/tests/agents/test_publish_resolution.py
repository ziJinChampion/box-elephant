import uuid

import pytest
from sqlalchemy import update

from box_elephant.agents import service
from box_elephant.agents.models import Agent
from box_elephant.errors import NotFound
from box_elephant.tenancy.scope import Principal, Scope
from tests.agents.helpers import (
    URL,
    bump_skill,
    make_agent,
    make_mcp,
    make_model,
    make_skill,
    publish,
)
from tests.factories import project_client


def _scope(project) -> Scope:
    return Scope(project.id, project.org_id, "owner", Principal(None, None))


def _sub(agent_id: str, version: int | None = None) -> dict:
    return {
        "agent": agent_id,
        "version": version,
        "description": "delegate",
        "require_approval": False,
    }


async def _post(c, config: dict, name: str = "a"):
    return await c.post(URL, json={"name": name, "config": config})


async def test_skill_and_subagent_versions_are_pinned_at_publish(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    skill = await make_skill(c)
    await bump_skill(c, skill)
    sub = await make_agent(c, "sub", {"model": model})
    await publish(c, sub["id"], {"model": model}, 1)
    a = await make_agent(
        c,
        "main",
        {"model": model, "skills": [{"skill": skill}], "subagents": [_sub(sub["id"])]},
    )
    assert a["config"]["skills"] == [{"skill": skill, "version": 2}]
    assert a["config"]["subagents"] == [_sub(sub["id"], 2)]
    stored = (await c.get(f"{URL}/{a['id']}/versions/1")).json()["config"]
    assert stored["skills"][0]["version"] == 2 and stored["subagents"][0]["version"] == 2


async def test_explicit_versions_are_kept_and_validated(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    skill = await make_skill(c)
    await bump_skill(c, skill)
    sub = await make_agent(c, "sub", {"model": model})
    await publish(c, sub["id"], {"model": model}, 1)
    a = await make_agent(
        c,
        "main",
        {
            "model": model,
            "skills": [{"skill": skill, "version": 1}],
            "subagents": [_sub(sub["id"], 1)],
        },
    )
    assert a["config"]["skills"][0]["version"] == 1
    assert a["config"]["subagents"][0]["version"] == 1
    assert a["outdated_refs"] == [
        {"kind": "skill", "id": skill, "pinned": 1, "current": 2},
        {"kind": "agent", "id": sub["id"], "pinned": 1, "current": 2},
    ]
    resp = await _post(c, {"model": model, "skills": [{"skill": skill, "version": 9}]})
    assert resp.status_code == 422
    assert resp.json() == {"detail": f"skill version not found: {skill}@9"}
    resp = await _post(c, {"model": model, "subagents": [_sub(sub["id"], 9)]})
    assert resp.status_code == 422
    assert resp.json() == {"detail": f"agent version not found: {sub['id']}@9"}


def _config(kind: str, model: str, rid: str) -> dict:
    return {
        "model": {"model": rid},
        "mcp": {"model": model, "mcp_servers": [{"server": rid}]},
        "skill": {"model": model, "skills": [{"skill": rid}]},
        "agent": {"model": model, "subagents": [_sub(rid)]},
    }[kind]


PREFIX = {
    "model": "model not found: ",
    "mcp": "mcp server not found: ",
    "skill": "skill not found: ",
    "agent": "agent not found: ",
}


@pytest.mark.parametrize("kind", list(PREFIX))
async def test_missing_references(app, db, kind):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    rid = str(uuid.uuid4())
    resp = await _post(c, _config(kind, model, rid))
    assert resp.status_code == 422
    assert resp.json() == {"detail": PREFIX[kind] + rid}


async def _make(c, kind: str) -> str:
    if kind == "model":
        return await make_model(c, "other")
    if kind == "mcp":
        return await make_mcp(c)
    if kind == "skill":
        return await make_skill(c)
    return (await make_agent(c, "other", {"model": await make_model(c, "sub-model")}))["id"]


@pytest.mark.parametrize("kind", list(PREFIX))
async def test_references_in_other_project_look_identical_to_missing(app, db, kind):
    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    model = await make_model(a)
    foreign = await _make(b, kind)
    missing = str(uuid.uuid4())
    r1 = await _post(a, _config(kind, model, foreign))
    r2 = await _post(a, _config(kind, model, missing))
    assert r1.status_code == r2.status_code == 422
    assert r1.json()["detail"].replace(foreign, "ID") == r2.json()["detail"].replace(missing, "ID")
    assert set(r1.json()) == set(r2.json())


ARCHIVE_URL = {
    "model": "/api/v1/models",
    "mcp": "/api/v1/mcp-servers",
    "skill": "/api/v1/skills",
    "agent": URL,
}


@pytest.mark.parametrize("kind", list(PREFIX))
async def test_archived_references_are_rejected(app, db, kind):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    rid = await _make(c, kind)
    assert (await c.delete(f"{ARCHIVE_URL[kind]}/{rid}")).status_code == 204
    resp = await _post(c, _config(kind, model, rid))
    assert resp.status_code == 422
    assert resp.json() == {"detail": PREFIX[kind] + rid}


async def test_tool_names_are_not_validated_against_catalog(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    mcp = await make_mcp(c)
    cfg = {"model": model, "mcp_servers": [{"server": mcp, "tools": ["does-not-exist"]}]}
    resp = await _post(c, cfg)
    assert resp.status_code == 201, resp.text
    assert resp.json()["config"]["mcp_servers"] == [
        {"server": mcp, "tools": ["does-not-exist"], "require_approval": []}
    ]


async def test_outdated_refs_after_dependency_moves(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    skill = await make_skill(c)
    sub = await make_agent(c, "sub", {"model": model})
    a = await make_agent(
        c, "main", {"model": model, "skills": [{"skill": skill}], "subagents": [_sub(sub["id"])]}
    )
    assert a["outdated_refs"] == []
    await bump_skill(c, skill)
    assert (await c.get(f"{URL}/{a['id']}")).json()["outdated_refs"] == [
        {"kind": "skill", "id": skill, "pinned": 1, "current": 2}
    ]
    await publish(c, sub["id"], {"model": model}, 1)
    assert (await c.get(f"{URL}/{a['id']}")).json()["outdated_refs"] == [
        {"kind": "skill", "id": skill, "pinned": 1, "current": 2},
        {"kind": "agent", "id": sub["id"], "pinned": 1, "current": 2},
    ]
    # Archived dependencies are skipped: there is nothing newer to move to.
    assert (await c.delete(f"/api/v1/skills/{skill}")).status_code == 204
    assert (await c.delete(f"{URL}/{sub['id']}")).status_code == 204
    assert (await c.get(f"{URL}/{a['id']}")).json()["outdated_refs"] == []


async def test_agent_cannot_mount_itself(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    a = await make_agent(c, "a", {"model": model})
    resp = await c.post(
        f"{URL}/{a['id']}/versions",
        json={"config": {"model": model, "subagents": [_sub(a["id"])]}, "base_version": 1},
    )
    assert resp.status_code == 422
    assert resp.json() == {"detail": "agent cannot mount itself"}
    # B's version 2 mounts A@1; A then mounting B@2 would close the loop.
    b = await make_agent(c, "b", {"model": model})
    await publish(c, b["id"], {"model": model, "subagents": [_sub(a["id"])]}, 1)
    resp = await c.post(
        f"{URL}/{a['id']}/versions",
        json={"config": {"model": model, "subagents": [_sub(b["id"])]}, "base_version": 1},
    )
    assert resp.status_code == 422
    assert resp.json() == {"detail": "agent cannot mount itself"}
    # A pinned version of B that does not mount A is fine.
    await publish(c, a["id"], {"model": model, "subagents": [_sub(b["id"], 1)]}, 1)


async def test_nesting_depth(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    d = await make_agent(c, "d", {"model": model})
    cc = await make_agent(c, "c", {"model": model})
    b = await make_agent(c, "b", {"model": model, "subagents": [_sub(cc["id"])]})
    await make_agent(c, "a", {"model": model, "subagents": [_sub(b["id"])]})  # A -> B -> C
    await publish(c, cc["id"], {"model": model, "subagents": [_sub(d["id"])]}, 1)
    # B still pins C@1, so A -> B@1 is fine; B@2 pinning C@2 (-> D) is fine at its own level.
    b2 = await publish(c, b["id"], {"model": model, "subagents": [_sub(cc["id"])]}, 1)
    assert b2["config"]["subagents"][0]["version"] == 2
    resp = await _post(c, {"model": model, "subagents": [_sub(b["id"])]}, name="a2")
    assert resp.status_code == 422
    assert resp.json() == {"detail": "subagent nesting too deep"}
    await make_agent(c, "a3", {"model": model, "subagents": [_sub(b["id"], 1)]})


async def test_pinned_version_survives_dependency_archive(app, db):
    c, project = await project_client(app, db)
    model = await make_model(c)
    b = await make_agent(c, "b", {"model": model})
    a = await make_agent(c, "a", {"model": model, "subagents": [_sub(b["id"])]})
    assert (await c.delete(f"{URL}/{b['id']}")).status_code == 204
    scope = _scope(project)
    va = await service.load_agent_version(db, scope, uuid.UUID(a["id"]), None)
    assert va.config["subagents"][0] == _sub(b["id"], 1)
    vb = await service.load_agent_version(db, scope, uuid.UUID(b["id"]), 1)
    assert vb.version == 1 and vb.config["model"] == model


async def test_load_agent_version(app, db):
    c, project = await project_client(app, db)
    _, other = await project_client(app, db)
    model = await make_model(c)
    a = await make_agent(c, "a", {"model": model})
    await publish(c, a["id"], {"model": model, "system_prompt": "two"}, 1)
    aid = uuid.UUID(a["id"])
    scope = _scope(project)
    cur = await service.load_agent_version(db, scope, aid, None)
    assert cur.version == 2 and cur.config["system_prompt"] == "two"
    assert (await service.load_agent_version(db, scope, aid, 1)).version == 1
    with pytest.raises(NotFound) as e:
        await service.load_agent_version(db, _scope(other), aid, None)
    assert e.value.detail == "agent not found"
    with pytest.raises(NotFound) as e:
        await service.load_agent_version(db, scope, aid, 9)
    assert e.value.detail == "agent version not found"


async def test_external_agents_cannot_be_mounted(app, db):
    c, _ = await project_client(app, db)
    model = await make_model(c)
    ext = await make_agent(c, "ext", {"model": model})
    await db.execute(update(Agent).where(Agent.id == uuid.UUID(ext["id"])).values(kind="external"))
    await db.commit()
    resp = await _post(c, {"model": model, "subagents": [_sub(ext["id"])]})
    assert resp.status_code == 422
    assert resp.json() == {"detail": f"agent not found: {ext['id']}"}
