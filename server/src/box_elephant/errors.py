from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DataError

# Postgres: NUL in TEXT (character_not_in_repertoire), \u0000 in JSONB (untranslatable_character).
_BAD_CHARACTER_SQLSTATES = frozenset({"22021", "22P05"})


class AppError(Exception):
    status_code = 500

    def __init__(self, detail: str, **extra: object) -> None:
        super().__init__(detail)
        self.detail = detail
        self.extra = extra


class NotFound(AppError):
    status_code = 404


class Conflict(AppError):
    status_code = 409


class Invalid(AppError):
    status_code = 422


class TooLarge(AppError):
    status_code = 413


def json_has_nul(dumped: str) -> bool:
    """Whether json.dumps output encodes a NUL character (Postgres JSONB rejects \\u0000).

    Dropping escaped backslashes first keeps a literal backslash followed by "u0000" from
    matching.
    """
    return "\\u0000" in dumped.replace("\\\\", "")


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(AppError)
    async def _handle(_: Request, exc: AppError) -> JSONResponse:
        return JSONResponse({"detail": exc.detail, **exc.extra}, status_code=exc.status_code)

    @app.exception_handler(DataError)
    async def _handle_data_error(_: Request, exc: DataError) -> JSONResponse:
        # Caller text reaches the database unchanged; a NUL in any field fails only there.
        if getattr(exc.orig, "sqlstate", None) in _BAD_CHARACTER_SQLSTATES:
            return JSONResponse({"detail": "invalid characters in input"}, status_code=422)
        raise exc
