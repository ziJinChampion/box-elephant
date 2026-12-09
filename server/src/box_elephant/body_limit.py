"""Request body size cap as pure ASGI middleware: counts the bytes actually received, so
chunked bodies (no Content-Length) are capped too.

FastAPI's own `max_body_size` is not used: when Content-Length is over the limit it replaces
any response, including a route's own JSON 413, with a plain-text one.
"""

import re

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

DETAIL = "request body too large"


class _BodyTooLarge(HTTPException):
    # An HTTPException so FastAPI's body parsing re-raises it instead of turning it into a 400,
    # and its handler answers with the usual {"detail": ...} shape.
    def __init__(self) -> None:
        super().__init__(status_code=413, detail=DETAIL)


class BodyLimitMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        *,
        default: int,
        routes: list[tuple[str, re.Pattern[str], int]],
    ) -> None:
        """`routes`: (method, full-match path pattern, limit) overrides. Their Content-Length
        is left for the route to check; only the received bytes are counted."""
        self.app = app
        self.default = default
        self.routes = routes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        limit = next(
            (
                n
                for method, path, n in self.routes
                if scope["method"] == method and path.fullmatch(scope["path"])
            ),
            None,
        )
        if limit is None:
            limit = self.default
            declared = dict(scope["headers"]).get(b"content-length", b"")
            if declared.isdigit() and int(declared) > limit:
                await JSONResponse({"detail": DETAIL}, status_code=413)(scope, receive, send)
                return

        received = 0
        started = False

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            if not started and message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    raise _BodyTooLarge
            return message

        async def tracking_send(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, tracking_send)
        except _BodyTooLarge:
            if started:
                raise
            await JSONResponse({"detail": DETAIL}, status_code=413)(scope, receive, send)
