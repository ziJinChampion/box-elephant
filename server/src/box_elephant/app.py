import re

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text

from box_elephant.agents.routes import router as agents_router
from box_elephant.body_limit import BodyLimitMiddleware
from box_elephant.db import get_engine
from box_elephant.errors import install_error_handlers
from box_elephant.gateway.routes import router as gateway_router
from box_elephant.mcp_servers.routes import router as mcp_servers_router
from box_elephant.redis import get_redis
from box_elephant.runtime.routes import router as runtime_router
from box_elephant.skills.routes import MAX_UPLOAD_BYTES
from box_elephant.skills.routes import router as skills_router
from box_elephant.tenancy.routes import router as tenancy_router

MAX_REQUEST_BYTES = 2 * 1024 * 1024
# Upload routes check Content-Length themselves (413 "skill is too large"); the middleware
# only counts their received bytes.
_UPLOAD_ROUTES = [("POST", re.compile(r"/api/v1/skills(/[^/]+/versions)?"), MAX_UPLOAD_BYTES)]


def create_app() -> FastAPI:
    app = FastAPI(title="Box Elephant")
    app.add_middleware(BodyLimitMiddleware, default=MAX_REQUEST_BYTES, routes=_UPLOAD_ROUTES)

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        result = {"postgres": "ok", "redis": "ok"}
        try:
            async with get_engine().connect() as conn:
                await conn.execute(text("SELECT 1"))
        except Exception:
            result["postgres"] = "error"
        try:
            await get_redis().ping()
        except Exception:
            result["redis"] = "error"
        ok = all(v == "ok" for v in result.values())
        return JSONResponse(
            {"status": "ok" if ok else "degraded", **result}, status_code=200 if ok else 503
        )

    install_error_handlers(app)
    app.include_router(tenancy_router)
    app.include_router(gateway_router)
    app.include_router(mcp_servers_router)
    app.include_router(skills_router)
    app.include_router(agents_router)
    app.include_router(runtime_router)
    return app
