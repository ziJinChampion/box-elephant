import hashlib
import json
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime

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
_TOKEN = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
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
                headers[rule["header"]] = value
            elif rule["required"]:
                raise Invalid(f"missing context key: {rule['context_key']}")
        return headers
    return {}


def _check_header_names(names: list[str]) -> None:
    for name in names:
        if not _TOKEN.match(name) or name.lower() in _FORBIDDEN_HEADERS:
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
        if any("\r" in v or "\n" in v for v in headers.values()):
            raise Invalid("header value must not contain CR or LF")
    if auth_type == "forward":
        if not rules or len(rules) > MAX_AUTH_ITEMS:
            raise Invalid(f"forward needs 1 to {MAX_AUTH_ITEMS} forward_rules")
        _check_header_names([r.header for r in rules])
    server.auth_type = auth_type
    server.headers_enc = encrypt_secret(json.dumps(headers)) if headers else None
    server.forward_rules = [r.model_dump() for r in rules or []]


async def _sync_catalog(server: McpServer, context: Mapping[str, str] | None) -> Exception | None:
    """Fetch and record the catalog. Returns the fetch error (recorded, not raised); `Invalid`
    from header resolution is raised."""
    headers = resolve_headers(server, context or {})
    try:
        tools = await fetch_tools(server.url, headers)
    except Exception as exc:
        server.status = "error"
        server.last_error = redact(f"{type(exc).__name__}: {exc}", *headers.values())[:ERROR_MAX]
        return exc
    server.tool_catalog = [asdict(t) for t in tools]
    server.catalog_hash = catalog_hash(tools)
    server.status = "ok"
    server.last_error = None
    server.last_refreshed_at = datetime.now(UTC)
    return None


async def _sync_or_reject_blocked(server: McpServer, context: Mapping[str, str] | None) -> None:
    # A blocked destination fails the whole create/update (rolled back by the session).
    if isinstance(await _sync_catalog(server, context), BlockedDestination):
        raise Invalid("destination not allowed")


async def _flush_unique(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        raise Conflict("name already exists") from None


async def list_servers(db: AsyncSession, scope: Scope) -> Sequence[McpServer]:
    stmt = scoped(McpServer, scope).where(McpServer.archived_at.is_(None))
    return (await db.execute(stmt.order_by(McpServer.created_at, McpServer.id))).scalars().all()


async def get_server(db: AsyncSession, scope: Scope, server_id: uuid.UUID) -> McpServer:
    server = (
        await db.execute(
            scoped(McpServer, scope).where(
                McpServer.id == server_id, McpServer.archived_at.is_(None)
            )
        )
    ).scalar_one_or_none()
    if server is None:
        raise NotFound("mcp server not found")
    return server


async def create_server(db: AsyncSession, scope: Scope, body: McpServerCreate) -> McpServer:
    server = McpServer(
        project_id=scope.project_id,
        name=body.name,
        url=validate_outbound_url(body.url),
        status="unknown",
        tool_catalog=[],
    )
    _set_auth(server, body.auth_type, body.headers, body.forward_rules)
    db.add(server)
    await _flush_unique(db)  # 409 before any network call
    await _sync_or_reject_blocked(server, body.context)
    await db.flush()
    return server


async def update_server(
    db: AsyncSession, scope: Scope, server_id: uuid.UUID, body: McpServerUpdate
) -> McpServer:
    server = await get_server(db, scope, server_id)
    changed = False
    if body.url is not None:
        server.url = validate_outbound_url(body.url)
        changed = True
    if body.auth_type is not None or body.headers is not None or body.forward_rules is not None:
        # Any auth field replaces the whole auth config for the (possibly new) type.
        _set_auth(server, body.auth_type or server.auth_type, body.headers, body.forward_rules)
        changed = True
    if changed:
        await _sync_or_reject_blocked(server, body.context)
    await db.flush()
    return server


async def refresh(
    db: AsyncSession,
    scope: Scope,
    server_id: uuid.UUID,
    context: Mapping[str, str] | None = None,
) -> McpServer:
    server = await get_server(db, scope, server_id)
    await _sync_catalog(server, context)
    await db.flush()
    return server


async def archive_server(db: AsyncSession, scope: Scope, server_id: uuid.UUID) -> None:
    server = await get_server(db, scope, server_id)
    server.archived_at = datetime.now(UTC)
    server.headers_enc = None
    await db.flush()
