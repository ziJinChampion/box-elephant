import hashlib
import json
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

import httpx
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from box_elephant.crypto import SecretDecryptError, decrypt_secret, encrypt_secret, redact
from box_elephant.errors import Conflict, Invalid, NotFound
from box_elephant.mcp_servers.client import ToolInfo, fetch_tools
from box_elephant.mcp_servers.models import McpServer
from box_elephant.mcp_servers.schemas import ForwardRule, McpServerCreate, McpServerUpdate
from box_elephant.outbound import BlockedDestination, validate_outbound_url
from box_elephant.tenancy.scope import Scope, scoped

ERROR_MAX = 300
MAX_AUTH_ITEMS = 20
_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
# Field value: visible ASCII, SP and HTAB only. Anything else makes h11 raise an error that
# quotes the value (escaped, so redact() would miss it).
# No SP/HTAB at either end: h11 rejects those too.
_FIELD_VALUE = re.compile(r"(?:[\x21-\x7e](?:[\x20-\x7e\t]*[\x21-\x7e])?)?")
_FORBIDDEN_HEADERS = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "upgrade",
        "te",
        "trailer",
        "proxy-authorization",
        "mcp-session-id",
    }
)


def catalog_hash(tools: list[ToolInfo]) -> str:
    data = [asdict(t) for t in sorted(tools, key=lambda t: t.name)]
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _static_headers(server: McpServer) -> dict[str, str]:
    if server.headers_enc is None:
        return {}
    try:
        headers: dict[str, str] = json.loads(decrypt_secret(server.headers_enc))
    except SecretDecryptError:
        raise Invalid("secret cannot be decrypted") from None
    return headers


def header_names(server: McpServer) -> list[str]:
    try:
        return sorted(_static_headers(server))
    except Invalid:
        return []


def resolve_headers(server: McpServer, context: Mapping[str, str]) -> dict[str, str]:
    if server.auth_type == "static_headers":
        return _static_headers(server)
    if server.auth_type == "forward":
        headers = {}
        for rule in server.forward_rules:
            value = context.get(rule["context_key"])
            if value is not None:
                if not _FIELD_VALUE.fullmatch(value):
                    raise Invalid(f"invalid context value: {rule['context_key']}")
                headers[rule["header"]] = value
            elif rule["required"]:
                raise Invalid(f"missing context key: {rule['context_key']}")
        return headers
    return {}


def _check_header_names(names: list[str]) -> None:
    for name in names:
        if not _TOKEN.fullmatch(name) or name.lower() in _FORBIDDEN_HEADERS:
            raise Invalid(f"header not allowed: {name}")
    if len({n.lower() for n in names}) != len(names):
        raise Invalid("duplicate header name")


def _set_auth(
    server: McpServer,
    auth_type: str,
    headers: dict[str, str] | None,
    rules: list[ForwardRule] | None,
) -> None:
    """Validate and store the complete auth config, replacing any data of the old type."""
    if auth_type != "static_headers" and headers is not None:
        raise Invalid("headers are only allowed for auth_type static_headers")
    if auth_type != "forward" and rules is not None:
        raise Invalid("forward_rules are only allowed for auth_type forward")
    if auth_type == "static_headers":
        if not headers or len(headers) > MAX_AUTH_ITEMS:
            raise Invalid(f"static_headers needs 1 to {MAX_AUTH_ITEMS} headers")
        _check_header_names(list(headers))
        for name, value in headers.items():
            if not _FIELD_VALUE.fullmatch(value):
                raise Invalid(f"header value not allowed: {name}")
    if auth_type == "forward":
        if not rules or len(rules) > MAX_AUTH_ITEMS:
            raise Invalid(f"forward needs 1 to {MAX_AUTH_ITEMS} forward_rules")
        _check_header_names([r.header for r in rules])
    server.auth_type = auth_type
    server.headers_enc = encrypt_secret(json.dumps(headers)) if headers else None
    server.forward_rules = [r.model_dump() for r in rules or []]


@dataclass(frozen=True)
class _Failed:
    exc: Exception
    message: str  # redacted, truncated


async def _fetch_catalog(
    db: AsyncSession, server: McpServer, context: Mapping[str, str] | None
) -> list[ToolInfo] | _Failed:
    """Resolve headers (Invalid propagates), end the session's transaction, then fetch.

    Committing returns the pooled DB connection before the outbound call (up to
    FETCH_TIMEOUT), so slow tenant servers cannot exhaust the pool. Anything the caller
    staged in `db` is committed too; callers re-load rows afterwards.
    """
    headers = resolve_headers(server, context or {})
    await db.commit()
    try:
        return await fetch_tools(server.url, headers)
    except Exception as exc:
        # Also the escaped forms, in case an error quotes a value as repr().
        secrets = [f(v) for v in headers.values() for f in (str, _repr, _bytes_repr)]
        message = redact(f"{type(exc).__name__}: {exc}", *secrets)[:ERROR_MAX]
        return _Failed(exc, message.replace("\x00", ""))  # Postgres TEXT cannot hold NUL


def _repr(value: str) -> str:
    return repr(value)[1:-1]


def _bytes_repr(value: str) -> str:
    return repr(value.encode())[2:-1]


def _record(server: McpServer, result: list[ToolInfo] | _Failed) -> None:
    if isinstance(result, _Failed):
        # Keep the previous catalog and hash.
        server.status = "error"
        server.last_error = result.message
        return
    server.tool_catalog = [asdict(t) for t in result]
    server.catalog_hash = catalog_hash(result)
    server.status = "ok"
    server.last_error = None
    server.last_refreshed_at = datetime.now(UTC)


def _reject_blocked(result: list[ToolInfo] | _Failed) -> None:
    if isinstance(result, _Failed) and isinstance(result.exc, BlockedDestination):
        raise Invalid("destination not allowed")


def _connection_config(server: McpServer) -> tuple[object, ...]:
    return (server.url, server.auth_type, server.headers_enc, server.forward_rules)


def _origin(url: str) -> tuple[str, str, int | None]:
    u = httpx.URL(url)
    return (u.scheme, u.host, u.port)  # httpx normalises default ports to None


async def _flush_unique(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict("name already exists") from None


async def list_servers(db: AsyncSession, scope: Scope) -> Sequence[McpServer]:
    stmt = scoped(McpServer, scope).where(McpServer.archived_at.is_(None))
    return (await db.execute(stmt.order_by(McpServer.created_at, McpServer.id))).scalars().all()


async def get_server(
    db: AsyncSession, scope: Scope, server_id: uuid.UUID, *, lock: bool = False
) -> McpServer:
    stmt = (
        scoped(McpServer, scope)
        .where(McpServer.id == server_id, McpServer.archived_at.is_(None))
        # Re-read even if the row is already in the session (state may predate a fetch).
        .execution_options(populate_existing=True)
    )
    if lock:
        stmt = stmt.with_for_update()
    server = (await db.execute(stmt)).scalar_one_or_none()
    if server is None:
        raise NotFound("mcp server not found")
    return server


async def _name_taken(db: AsyncSession, scope: Scope, name: str) -> bool:
    stmt = scoped(McpServer, scope).where(McpServer.name == name, McpServer.archived_at.is_(None))
    return (await db.execute(stmt.limit(1))).first() is not None


async def create_server(db: AsyncSession, scope: Scope, body: McpServerCreate) -> McpServer:
    if await _name_taken(db, scope, body.name):  # cheap early 409; the index is the backstop
        raise Conflict("name already exists")
    server = McpServer(
        project_id=scope.project_id,
        name=body.name,
        url=validate_outbound_url(body.url),
        status="unknown",
        tool_catalog=[],
    )
    _set_auth(server, body.auth_type, body.headers, body.forward_rules)
    result = await _fetch_catalog(db, server, body.context)
    _reject_blocked(result)  # nothing inserted yet
    _record(server, result)
    db.add(server)
    await _flush_unique(db)
    return server


async def update_server(
    db: AsyncSession, scope: Scope, server_id: uuid.UUID, body: McpServerUpdate
) -> McpServer:
    server = await get_server(db, scope, server_id)
    auth_fields = body.headers, body.forward_rules, body.auth_type
    if body.url is None and all(f is None for f in auth_fields):
        return server
    # Stage the change on a transient copy: nothing is written until the fetch is done.
    staged = McpServer(
        url=server.url,
        auth_type=server.auth_type,
        headers_enc=server.headers_enc,
        forward_rules=list(server.forward_rules),
    )
    if body.url is not None:
        staged.url = validate_outbound_url(body.url)
    if any(f is not None for f in auth_fields):
        # Any auth field replaces the whole auth config for the (possibly new) type.
        _set_auth(staged, body.auth_type or server.auth_type, body.headers, body.forward_rules)
    elif staged.headers_enc is not None and _origin(staged.url) != _origin(server.url):
        # Stored secrets were entered for the old origin; never send them elsewhere unasked.
        raise Invalid("headers must be re-entered when changing the server origin")
    before = _connection_config(server)
    result = await _fetch_catalog(db, staged, body.context)
    _reject_blocked(result)
    server = await get_server(db, scope, server_id, lock=True)
    if _connection_config(server) != before:
        raise Conflict("mcp server was modified concurrently")
    server.url, server.auth_type = staged.url, staged.auth_type
    server.headers_enc, server.forward_rules = staged.headers_enc, staged.forward_rules
    _record(server, result)
    await db.flush()
    return server


async def refresh(
    db: AsyncSession,
    scope: Scope,
    server_id: uuid.UUID,
    context: Mapping[str, str] | None = None,
) -> McpServer:
    """Re-fetch the catalog. Commits `db` before the outbound call (see _fetch_catalog)."""
    server = await get_server(db, scope, server_id)
    before = _connection_config(server)
    result = await _fetch_catalog(db, server, context)
    server = await get_server(db, scope, server_id, lock=True)
    # A fetch made with a since-replaced url/auth would record the wrong catalog: drop it.
    if _connection_config(server) == before:
        _record(server, result)
        await db.flush()
    return server


async def archive_server(db: AsyncSession, scope: Scope, server_id: uuid.UUID) -> None:
    server = await get_server(db, scope, server_id)
    server.archived_at = datetime.now(UTC)
    server.headers_enc = None
    await db.flush()
