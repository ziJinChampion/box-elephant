import asyncio

CREDS = {"email": "ada@example.com", "password": "password123"}


async def test_fresh_instance_needs_setup(client):
    assert (await client.get("/api/v1/setup")).json() == {"needs_setup": True}


async def test_setup_creates_owner_default_org_and_project(client):
    resp = await client.post("/api/v1/setup", json=CREDS)
    assert resp.status_code == 201
    assert "be_session" in resp.cookies
    me = (await client.get("/api/v1/auth/me")).json()
    assert me["user"]["email"] == "ada@example.com"
    assert len(me["orgs"]) == 1
    assert me["orgs"][0]["name"] == "Default"
    assert me["orgs"][0]["role"] == "owner"
    assert [p["name"] for p in me["orgs"][0]["projects"]] == ["Default"]
    assert (await client.get("/api/v1/setup")).json() == {"needs_setup": False}


async def test_setup_twice_is_409(client):
    await client.post("/api/v1/setup", json=CREDS)
    resp = await client.post(
        "/api/v1/setup", json={"email": "b@example.com", "password": "password123"}
    )
    assert resp.status_code == 409


async def test_concurrent_setup_only_one_wins(app):
    from httpx import ASGITransport, AsyncClient

    async def attempt(i: int) -> int:
        async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as c:
            r = await c.post(
                "/api/v1/setup",
                json={"email": f"u{i}@example.com", "password": "password123"},
            )
            return r.status_code

    codes = sorted(await asyncio.gather(*(attempt(i) for i in range(5))))
    assert codes == [201, 409, 409, 409, 409]


async def test_setup_rejects_short_and_overlong_password(client):
    for pw in ("short", "x" * 257):
        resp = await client.post("/api/v1/setup", json={"email": "a@example.com", "password": pw})
        assert resp.status_code == 422


async def test_login_is_case_and_whitespace_insensitive_on_email(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    resp = await client.post(
        "/api/v1/auth/login",
        json={"email": "  Ada@Example.COM ", "password": "password123"},
    )
    assert resp.status_code == 200


async def test_wrong_password_and_unknown_email_give_identical_401(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    wrong = await client.post(
        "/api/v1/auth/login", json={"email": "ada@example.com", "password": "nopenope"}
    )
    unknown = await client.post(
        "/api/v1/auth/login", json={"email": "ghost@example.com", "password": "nopenope"}
    )
    assert wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json() == {"detail": "invalid credentials"}


async def test_login_throttled_after_10_failures(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    bad = {"email": "ada@example.com", "password": "nopenope"}
    for _ in range(10):
        assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 401
    assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 429
    # 限速期间正确密码也被拒
    assert (await client.post("/api/v1/auth/login", json=CREDS)).status_code == 429


async def test_logout_invalidates_session(client):
    await client.post("/api/v1/setup", json=CREDS)
    token = client.cookies["be_session"]
    assert (await client.post("/api/v1/auth/logout")).status_code == 204
    client.cookies.set("be_session", token)
    assert (await client.get("/api/v1/auth/me")).status_code == 401


async def test_me_without_cookie_is_401(client):
    assert (await client.get("/api/v1/auth/me")).status_code == 401


async def test_session_token_is_stored_hashed(client, db):
    from sqlalchemy import select

    from box_elephant.tenancy.models import Session

    await client.post("/api/v1/setup", json=CREDS)
    token = client.cookies["be_session"]
    stored = (await db.execute(select(Session.token_hash))).scalar_one()
    assert stored != token and len(stored) == 64


async def test_concurrent_login_burst_cannot_exceed_limit(app, client):
    from httpx import ASGITransport, AsyncClient

    await client.post("/api/v1/setup", json=CREDS)
    bad = {"email": "ada@example.com", "password": "nopenope"}

    async def attempt() -> int:
        async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as c:
            return (await c.post("/api/v1/auth/login", json=bad)).status_code

    codes = await asyncio.gather(*(attempt() for _ in range(30)))
    assert codes.count(401) == 10
    assert codes.count(429) == 20


async def test_throttle_key_always_has_ttl(client):
    from box_elephant.redis import get_redis

    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    await client.post(
        "/api/v1/auth/login", json={"email": "ada@example.com", "password": "nopenope"}
    )
    redis = get_redis()
    keys = [k async for k in redis.scan_iter("login_fail:*")]
    assert len(keys) == 1
    assert 0 < await redis.ttl(keys[0]) <= 900


async def test_successful_login_resets_throttle(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    bad = {"email": "ada@example.com", "password": "nopenope"}
    for _ in range(9):
        assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 401
    assert (await client.post("/api/v1/auth/login", json=CREDS)).status_code == 200
    client.cookies.clear()
    for _ in range(10):
        assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 401


async def test_setup_after_setup_does_not_hash(client, monkeypatch):
    from box_elephant.tenancy import security

    assert (await client.post("/api/v1/setup", json=CREDS)).status_code == 201

    def boom(*_args: object) -> str:
        raise AssertionError("setup hashed a password after setup was done")

    async def boom_async(*_args: object) -> str:
        boom()
        return ""

    monkeypatch.setattr(security, "hash_password", boom)
    monkeypatch.setattr(security, "hash_password_async", boom_async)
    resp = await client.post(
        "/api/v1/setup", json={"email": "b@example.com", "password": "password123"}
    )
    assert resp.status_code == 409


async def test_login_fails_open_when_redis_is_down(app, client, monkeypatch):
    import time

    from redis.asyncio import Redis

    from box_elephant.tenancy import routes

    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    dead = Redis.from_url("redis://127.0.0.1:1/0", socket_timeout=1, socket_connect_timeout=1)
    monkeypatch.setattr(routes, "get_redis", lambda: dead)
    start = time.monotonic()
    ok = await client.post("/api/v1/auth/login", json=CREDS)
    bad = await client.post("/api/v1/auth/login", json={**CREDS, "password": "wrongpassword"})
    assert (ok.status_code, bad.status_code) == (200, 401)
    assert time.monotonic() - start < 5
    await dead.aclose()
