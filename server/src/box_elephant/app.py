import asyncio
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text

from box_elephant.agents.routes import router as agents_router
from box_elephant.body_limit import BodyLimitMiddleware
from box_elephant.db import get_engine
from box_elephant.errors import install_error_handlers
from box_elephant.gateway.routes import router as gateway_router
from box_elephant.mcp_servers.routes import router as mcp_servers_router
from box_elephant.redis import get_blocking_redis, get_redis
from box_elephant.runtime.checkpoint import close_checkpointer
from box_elephant.runtime.routes import router as runtime_router
from box_elephant.runtime.worker import Worker
from box_elephant.settings import get_settings
from box_elephant.skills.routes import MAX_UPLOAD_BYTES
from box_elephant.skills.routes import router as skills_router
from box_elephant.tenancy.routes import router as tenancy_router

MAX_REQUEST_BYTES = 2 * 1024 * 1024
# Upload routes check Content-Length themselves (413 "skill is too large"); the middleware
# only counts their received bytes.
_UPLOAD_ROUTES = [("POST", re.compile(r"/api/v1/skills(/[^/]+/versions)?"), MAX_UPLOAD_BYTES)]


async def close_resources() -> None:
    await close_checkpointer()
    await get_engine().dispose()
    await get_redis().aclose()
    await get_blocking_redis().aclose()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    worker = Worker() if get_settings().role == "all" else None
    task = None if worker is None else asyncio.create_task(worker.run())
    try:
        yield
    finally:
        if worker is not None and task is not None:
            await worker.stop()
            await task
        await close_resources()


def create_app() -> FastAPI:
    app = FastAPI(title="Box Elephant", lifespan=lifespan)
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
