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
