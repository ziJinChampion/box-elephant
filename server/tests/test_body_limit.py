from tests.factories import project_client

URL = "/api/v1/agents"
BIG = {"name": "bot", "config": {"model": "m", "system_prompt": "x" * (3 * 1024 * 1024)}}


async def _chunks(data: bytes):
    for i in range(0, len(data), 64 * 1024):
        yield data[i : i + 64 * 1024]


async def test_oversized_json_body_is_413(app, db):
    c, _ = await project_client(app, db)
    resp = await c.post(URL, json=BIG)
    assert resp.status_code == 413
    assert resp.json() == {"detail": "request body too large"}


async def test_oversized_chunked_json_body_is_413(app, db):
    c, _ = await project_client(app, db)
    data = c.build_request("POST", URL, json=BIG).read()
    resp = await c.post(URL, content=_chunks(data), headers={"Content-Type": "application/json"})
    assert resp.status_code == 413
    assert resp.json() == {"detail": "request body too large"}


async def test_huge_content_length_on_route_without_body_is_413(app, db):
    c, _ = await project_client(app, db)
    resp = await c.request("GET", URL, content=b"x" * (3 * 1024 * 1024))
    assert resp.status_code == 413
    assert resp.json() == {"detail": "request body too large"}


async def test_oversized_body_after_response_start_is_not_an_error():
    from box_elephant.body_limit import BodyLimitMiddleware

    received = []
    sent = []

    async def inner(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        for _ in range(3):
            received.append(await receive())
        await send({"type": "http.response.body", "body": b""})

    msgs = [{"type": "http.request", "body": b"x" * 60, "more_body": True} for _ in range(3)]

    async def receive():
        return msgs[len(received)]

    async def send(message):
        sent.append(message)

    mw = BodyLimitMiddleware(inner, default=100, routes=[])
    scope = {"type": "http", "method": "POST", "path": "/x", "headers": []}
    await mw(scope, receive, send)
    assert received == msgs
    assert [m["type"] for m in sent] == ["http.response.start", "http.response.body"]
