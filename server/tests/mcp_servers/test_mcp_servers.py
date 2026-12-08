import re
import socket

import pytest
from pydantic import ValidationError
from sqlalchemy import func, select, text, update

from box_elephant.db import get_engine
from box_elephant.mcp_servers import service
from box_elephant.mcp_servers.client import ToolInfo
from box_elephant.mcp_servers.models import McpServer
from box_elephant.mcp_servers.schemas import ForwardRule, McpServerCreate
from box_elephant.settings import get_settings
from tests.factories import project_client

URL = "/api/v1/mcp-servers"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def _row(db, server_id) -> McpServer:
    db.expire_all()
    return (await db.execute(select(McpServer).where(McpServer.id == server_id))).scalar_one()


async def _count(db) -> int:
    return int((await db.execute(select(func.count()).select_from(McpServer))).scalar_one())


async def _create(c, mcp_server, **extra):
    body = {"name": "srv", "url": mcp_server.url, "auth_type": "none", **extra}
    resp = await c.post(URL, json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_create_fetches_catalog(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    assert body["status"] == "ok", body
    assert {t["name"] for t in body["tools"]} == {"echo", "add"}
    echo = next(t for t in body["tools"] if t["name"] == "echo")
    assert "text" in echo["input_schema"]["properties"]
    assert re.fullmatch(r"[0-9a-f]{64}", body["catalog_hash"])
    assert body["last_error"] is None and body["last_refreshed_at"] is not None
    assert set(body) == {
        "id",
        "name",
        "url",
        "auth_type",
        "header_names",
        "forward_rules",
        "tools",
        "catalog_hash",
        "status",
        "last_error",
        "last_refreshed_at",
        "created_at",
    }
    assert (await c.get(f"{URL}/{body['id']}")).json() == body
    assert [s["id"] for s in (await c.get(URL)).json()] == [body["id"]]


async def test_hash_is_stable_across_refresh(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    first = await c.post(f"{URL}/{body['id']}/refresh")
    second = await c.post(f"{URL}/{body['id']}/refresh", json={})
    assert first.status_code == second.status_code == 200
    assert body["catalog_hash"] == first.json()["catalog_hash"] == second.json()["catalog_hash"]


async def test_static_headers_reach_server_and_are_never_returned(app, db, mcp_server):
    c, _ = await project_client(app, db)
    resp = await c.post(
        URL,
        json={
            "name": "srv",
            "url": mcp_server.url,
            "auth_type": "static_headers",
            "headers": {"X-Api-Key": "s3cret"},
        },
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["status"] == "ok"
    assert mcp_server.last_headers["x-api-key"] == "s3cret"
    assert resp.json()["header_names"] == ["X-Api-Key"]
    assert "s3cret" not in resp.text
    assert "s3cret" not in (await c.get(URL)).text
    row = await _row(db, resp.json()["id"])
    assert row.headers_enc is not None and row.headers_enc.startswith("v1:")


async def test_forward_rules_use_one_off_context(app, db, mcp_server):
    c, _ = await project_client(app, db)
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    body = await _create(
        c,
        mcp_server,
        auth_type="forward",
        forward_rules=rules,
        context={"user_token": "Bearer abc"},
    )
    assert body["status"] == "ok"
    assert mcp_server.last_headers["authorization"] == "Bearer abc"
    assert body["forward_rules"] == [{**rules[0], "required": True}]
    dump = (
        await db.execute(
            text("SELECT row_to_json(m)::text FROM mcp_servers m WHERE id = :id"),
            {"id": body["id"]},
        )
    ).scalar_one()
    assert "Bearer abc" not in dump


async def test_forward_missing_required_context_is_422(app, db, mcp_server):
    c, _ = await project_client(app, db)
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    body = {"name": "srv", "url": mcp_server.url, "auth_type": "forward", "forward_rules": rules}
    resp = await c.post(URL, json=body)
    assert resp.status_code == 422
    assert resp.json() == {"detail": "missing context key: user_token"}
    assert await _count(db) == 0


async def test_unreachable_server_is_created_with_error_status(app, db):
    c, _ = await project_client(app, db)
    url = f"http://127.0.0.1:{_free_port()}/mcp"
    resp = await c.post(URL, json={"name": "srv", "url": url, "auth_type": "none"})
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["status"] == "error" and body["last_error"]
    assert "TaskGroup" not in body["last_error"]
    assert body["tools"] == [] and body["catalog_hash"] is None


async def test_refresh_failure_keeps_previous_catalog(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    mcp_server.stop()
    try:
        resp = await c.post(f"{URL}/{body['id']}/refresh")
    finally:
        mcp_server.start()
    assert resp.status_code == 200
    failed = resp.json()
    assert failed["status"] == "error" and failed["last_error"]
    assert failed["tools"] == body["tools"]
    assert failed["catalog_hash"] == body["catalog_hash"]
    recovered = (await c.post(f"{URL}/{body['id']}/refresh")).json()
    assert recovered["status"] == "ok" and recovered["last_error"] is None


async def test_oversized_catalog_is_rejected_and_previous_kept(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    mcp_server.set_tools(501)
    try:
        resp = await c.post(f"{URL}/{body['id']}/refresh")
    finally:
        mcp_server.set_tools(2)
    failed = resp.json()
    assert failed["status"] == "error"
    assert failed["last_error"].startswith("CatalogTooLarge")
    assert {t["name"] for t in failed["tools"]} == {"echo", "add"}


async def test_catalog_with_nul_is_rejected_and_previous_kept(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    assert mcp_server._mcp is not None
    mcp_server._mcp.add_tool(lambda: "", name="nul", description="a\x00b")
    try:
        resp = await c.post(f"{URL}/{body['id']}/refresh")
    finally:
        mcp_server._mcp.remove_tool("nul")
    assert resp.status_code == 200, resp.text
    failed = resp.json()
    assert failed["status"] == "error"
    assert failed["last_error"] == "CatalogInvalid: invalid tool catalog"
    assert {t["name"] for t in failed["tools"]} == {"echo", "add"}


async def test_error_message_with_nul_is_stored(app, db, mcp_server, monkeypatch):
    c, _ = await project_client(app, db)

    async def boom(url, headers):
        raise ConnectionError("bad\x00reply")

    monkeypatch.setattr(service, "fetch_tools", boom)
    resp = await c.post(URL, json={"name": "srv", "url": mcp_server.url, "auth_type": "none"})
    assert resp.status_code == 201, resp.text
    assert resp.json()["last_error"] == "ConnectionError: badreply"


async def test_last_error_redacts_header_values(app, db, mcp_server, monkeypatch):
    c, _ = await project_client(app, db)

    async def boom(url, headers):
        raise ConnectionError(f"failed with key {headers['X-Api-Key']}")

    monkeypatch.setattr(service, "fetch_tools", boom)
    resp = await c.post(
        URL,
        json={
            "name": "srv",
            "url": mcp_server.url,
            "auth_type": "static_headers",
            "headers": {"X-Api-Key": "s3cret"},
        },
    )
    assert resp.status_code == 201, resp.text
    assert resp.json()["status"] == "error"
    assert resp.json()["last_error"].startswith("ConnectionError: failed with key")
    assert "s3cret" not in resp.json()["last_error"]


async def test_blocked_destination_rejects_creation(app, db, mcp_server, monkeypatch):
    c, _ = await project_client(app, db)
    monkeypatch.setenv("BE_ALLOW_PRIVATE_NETWORK", "false")
    get_settings.cache_clear()
    try:
        resp = await c.post(URL, json={"name": "srv", "url": mcp_server.url, "auth_type": "none"})
    finally:
        monkeypatch.delenv("BE_ALLOW_PRIVATE_NETWORK")
        get_settings.cache_clear()
    assert resp.status_code == 422
    assert resp.json() == {"detail": "destination not allowed"}
    assert await _count(db) == 0


@pytest.mark.parametrize(
    ("name", "status"),
    [
        ("My_Server", 422),
        ("a__b", 422),
        ("-a", 422),
        ("a-", 422),
        ("", 422),
        ("a" * 65, 422),
        ("服务", 422),
        ("github", 201),
        ("my-server-2", 201),
    ],
)
async def test_name_rules(app, db, name, status):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json={"name": name, "url": "http://127.0.0.1:9/", "auth_type": "none"})
    assert resp.status_code == status, resp.text


async def test_duplicate_name_is_409_and_reusable_after_delete(app, db):
    c, _ = await project_client(app, db)
    body = {"name": "srv", "url": "http://127.0.0.1:9/", "auth_type": "none"}
    first = await c.post(URL, json=body)
    assert first.status_code == 201
    dup = await c.post(URL, json=body)
    assert dup.status_code == 409 and dup.json() == {"detail": "name already exists"}
    assert (await c.delete(f"{URL}/{first.json()['id']}")).status_code == 204
    assert (await c.post(URL, json=body)).status_code == 201


@pytest.mark.parametrize(
    "url", ["https://user:pass@h.example.com/", "file:///etc/passwd", "gopher://h/"]
)
async def test_url_rules(app, db, url):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json={"name": "srv", "url": url, "auth_type": "none"})
    assert resp.status_code == 422, resp.text


@pytest.mark.parametrize("header", ["Host", "content-length", "Mcp-Session-Id", "X Bad"])
async def test_header_rules(app, db, header):
    c, _ = await project_client(app, db)
    body = {
        "name": "srv",
        "url": "http://127.0.0.1:9/",
        "auth_type": "static_headers",
        "headers": {header: "v"},
    }
    resp = await c.post(URL, json=body)
    assert resp.status_code == 422
    assert resp.json() == {"detail": f"header not allowed: {header}"}
    rules = [{"header": header, "context_key": "k"}]
    body = {**body, "auth_type": "forward", "headers": None, "forward_rules": rules}
    resp = await c.post(URL, json={k: v for k, v in body.items() if v is not None})
    assert resp.json() == {"detail": f"header not allowed: {header}"}


@pytest.mark.parametrize("n", [256, 257])
def test_header_name_length_limit(n):
    name = "x" * n
    cases = [
        lambda: McpServerCreate(
            name="srv", url="http://h/", auth_type="static_headers", headers={name: "v"}
        ),
        lambda: ForwardRule(header=name, context_key="k"),
    ]
    for build in cases:
        if n <= 256:
            build()
        else:
            with pytest.raises(ValidationError):
                build()


async def test_header_value_with_crlf_is_422(app, db):
    c, _ = await project_client(app, db)
    body = {
        "name": "srv",
        "url": "http://127.0.0.1:9/",
        "auth_type": "static_headers",
        "headers": {"X-Key": "a\r\nInjected: 1"},
    }
    assert (await c.post(URL, json=body)).status_code == 422
    assert await _count(db) == 0


@pytest.mark.parametrize(
    "extra",
    [
        {"auth_type": "none", "headers": {"X-Key": "v"}},
        {"auth_type": "none", "forward_rules": [{"header": "X-Key", "context_key": "k"}]},
        {"auth_type": "static_headers"},
        {"auth_type": "static_headers", "headers": {}},
        {"auth_type": "static_headers", "headers": {f"X-{i}": "v" for i in range(21)}},
        {"auth_type": "forward"},
        {"auth_type": "forward", "forward_rules": []},
        {"auth_type": "forward", "forward_rules": [{"header": "X-Key", "context_key": "a b"}]},
        {"auth_type": "bogus"},
    ],
)
async def test_auth_type_shape_rules(app, db, extra):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json={"name": "srv", "url": "http://127.0.0.1:9/", **extra})
    assert resp.status_code == 422, resp.text
    assert await _count(db) == 0


async def test_patch_auth_type_clears_old_auth_data(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "k"})
    assert (await _row(db, body["id"])).headers_enc is not None
    resp = await c.patch(f"{URL}/{body['id']}", json={"auth_type": "none"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["auth_type"] == "none" and resp.json()["header_names"] == []
    assert (await _row(db, body["id"])).headers_enc is None
    assert "x-api-key" not in mcp_server.last_headers  # the PATCH refreshed without it


async def test_patch_url_refreshes(app, db, mcp_server):
    c, _ = await project_client(app, db)
    url = f"http://127.0.0.1:{_free_port()}/mcp"
    created = (await c.post(URL, json={"name": "srv", "url": url, "auth_type": "none"})).json()
    assert created["status"] == "error"
    resp = await c.patch(f"{URL}/{created['id']}", json={"url": mcp_server.url})
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"] == "ok" and resp.json()["url"] == mcp_server.url


async def test_name_is_immutable(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server)
    assert (await c.patch(f"{URL}/{body['id']}", json={"name": "other"})).status_code == 422


async def test_delete_archives_and_wipes_headers(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "k"})
    sid = body["id"]
    assert (await c.delete(f"{URL}/{sid}")).status_code == 204
    assert (await c.get(URL)).json() == []
    assert (await c.get(f"{URL}/{sid}")).status_code == 404
    assert (await c.post(f"{URL}/{sid}/refresh")).status_code == 404
    assert (await c.patch(f"{URL}/{sid}", json={"auth_type": "none"})).status_code == 404
    assert (await c.delete(f"{URL}/{sid}")).status_code == 404
    row = await _row(db, sid)
    assert row.archived_at is not None and row.headers_enc is None


async def test_undecryptable_headers(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "k"})
    await db.execute(
        update(McpServer).where(McpServer.id == body["id"]).values(headers_enc="v1:garbage")
    )
    await db.commit()
    resp = await c.get(f"{URL}/{body['id']}")
    assert resp.status_code == 200 and resp.json()["header_names"] == []
    resp = await c.post(f"{URL}/{body['id']}/refresh")
    assert resp.status_code == 422
    assert resp.json() == {"detail": "secret cannot be decrypted"}


async def _row_dump(db, server_id) -> str:
    stmt = text("SELECT row_to_json(m)::text FROM mcp_servers m WHERE id = :id")
    return str((await db.execute(stmt, {"id": server_id})).scalar_one())


async def test_forward_context_value_with_newline_is_422(app, db, mcp_server):
    c, _ = await project_client(app, db)
    rules = [{"header": "Authorization", "context_key": "user_token"}]
    body = await _create(
        c, mcp_server, auth_type="forward", forward_rules=rules, context={"user_token": "ok"}
    )
    resp = await c.post(f"{URL}/{body['id']}/refresh", json={"context": {"user_token": "s3cret\n"}})
    assert resp.status_code == 422
    assert resp.json() == {"detail": "invalid context value: user_token"}
    assert "s3cret" not in (await c.get(URL)).text
    assert "s3cret" not in await _row_dump(db, body["id"])
    create = {"name": "other", "url": mcp_server.url, "auth_type": "forward"}
    resp = await c.post(
        URL, json={**create, "forward_rules": rules, "context": {"user_token": "s3cret\n"}}
    )
    assert resp.status_code == 422 and "s3cret" not in resp.text
    assert await _count(db) == 1


@pytest.mark.parametrize("value", ["s3cret\x00", "s3cret ", "\ts3cret"])
async def test_static_header_value_with_nul_is_422(app, db, value):
    c, _ = await project_client(app, db)
    body = {
        "name": "srv",
        "url": "http://127.0.0.1:9/",
        "auth_type": "static_headers",
        "headers": {"X-Key": value},
    }
    resp = await c.post(URL, json=body)
    assert resp.status_code == 422
    assert resp.json() == {"detail": "header value not allowed: X-Key"}
    assert await _count(db) == 0


async def test_no_db_connection_is_held_during_fetch(app, db, mcp_server, monkeypatch):
    c, _ = await project_client(app, db)
    pool = get_engine().pool
    seen: list[int] = []

    async def fake_fetch(url, headers):
        seen.append(pool.checkedout())
        return [ToolInfo("echo", "", {})]

    monkeypatch.setattr(service, "fetch_tools", fake_fetch)
    body = await _create(c, mcp_server)
    sid = body["id"]
    assert (await c.patch(f"{URL}/{sid}", json={"url": mcp_server.url + "/v2"})).status_code == 200
    resp = await c.post(f"{URL}/{sid}/refresh")
    assert resp.status_code == 200 and resp.json()["status"] == "ok"
    assert resp.json()["url"] == mcp_server.url + "/v2"
    assert seen == [0, 0, 0]


async def test_patch_to_new_origin_requires_reentering_headers(app, db, mcp_server):
    c, _ = await project_client(app, db)
    body = await _create(c, mcp_server, auth_type="static_headers", headers={"X-Api-Key": "k"})
    sid = body["id"]
    other = f"http://127.0.0.1:{_free_port()}/mcp"
    resp = await c.patch(f"{URL}/{sid}", json={"url": other})
    assert resp.status_code == 422
    assert resp.json() == {"detail": "headers must be re-entered when changing the server origin"}
    assert (await _row(db, sid)).url == mcp_server.url
    # Same origin, different path: stored headers stay and are sent.
    resp = await c.patch(f"{URL}/{sid}", json={"url": mcp_server.url + "/"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["header_names"] == ["X-Api-Key"]
    # New origin with the headers re-entered is fine.
    resp = await c.patch(f"{URL}/{sid}", json={"url": other, "headers": {"X-Api-Key": "k2"}})
    assert resp.status_code == 200 and resp.json()["url"] == other


async def test_refresh_of_archived_server_mid_fetch_is_404(app, db, mcp_server, monkeypatch):
    c, _ = await project_client(app, db)
    sid = (await _create(c, mcp_server))["id"]

    async def archive_meanwhile(url, headers):
        await db.execute(
            update(McpServer).where(McpServer.id == sid).values(archived_at=func.now())
        )
        await db.commit()
        return []

    monkeypatch.setattr(service, "fetch_tools", archive_meanwhile)
    assert (await c.post(f"{URL}/{sid}/refresh")).status_code == 404


async def test_header_name_with_trailing_newline_is_422(app, db):
    c, _ = await project_client(app, db)
    body = {
        "name": "srv",
        "url": "http://127.0.0.1:9/",
        "auth_type": "static_headers",
        "headers": {"X-Key\n": "v"},
    }
    assert (await c.post(URL, json=body)).status_code == 422
