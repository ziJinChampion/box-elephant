from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from box_elephant.errors import Conflict, Invalid, NotFound, TooLarge


async def test_app_errors_map_to_status_and_body(app: FastAPI) -> None:
    @app.get("/_test/not-found")
    async def _nf() -> None:
        raise NotFound("x not found")

    @app.get("/_test/conflict")
    async def _cf() -> None:
        raise Conflict("stale", current_version=3)

    @app.get("/_test/invalid")
    async def _iv() -> None:
        raise Invalid("bad")

    @app.get("/_test/too-large")
    async def _tl() -> None:
        raise TooLarge("too big")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        r = await c.get("/_test/not-found")
        assert (r.status_code, r.json()) == (404, {"detail": "x not found"})
        r = await c.get("/_test/conflict")
        assert (r.status_code, r.json()) == (409, {"detail": "stale", "current_version": 3})
        r = await c.get("/_test/invalid")
        assert (r.status_code, r.json()) == (422, {"detail": "bad"})
        r = await c.get("/_test/too-large")
        assert (r.status_code, r.json()) == (413, {"detail": "too big"})
