async def test_healthz_reports_dependencies(client):
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}


async def test_unknown_path_is_404(client):
    resp = await client.get("/api/v1/does-not-exist")
    assert resp.status_code == 404


def test_short_secret_key_is_rejected():
    import pytest
    from pydantic import ValidationError

    from box_elephant.settings import Settings

    with pytest.raises(ValidationError, match="at least 32 characters"):
        Settings(database_url="x", redis_url="y", secret_key="short")


def test_heartbeat_settings_are_validated():
    import pytest
    from pydantic import ValidationError

    from box_elephant.settings import Settings

    with pytest.raises(ValidationError, match="more than twice"):
        Settings(
            database_url="x",
            redis_url="y",
            secret_key="k" * 32,
            heartbeat_interval_seconds=10,
            heartbeat_timeout_seconds=15,
        )
