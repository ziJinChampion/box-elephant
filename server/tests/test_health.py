async def test_healthz_reports_dependencies(client):
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}


async def test_unknown_path_is_404(client):
    resp = await client.get("/api/v1/does-not-exist")
    assert resp.status_code == 404
