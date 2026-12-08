import json

import pytest

from box_elephant.crypto import encrypt_secret
from box_elephant.errors import Invalid
from box_elephant.mcp_servers import client
from box_elephant.mcp_servers.client import ToolInfo
from box_elephant.mcp_servers.models import McpServer
from box_elephant.mcp_servers.service import catalog_hash, resolve_headers
from box_elephant.outbound import BlockedDestination


def test_none_is_empty(unit_env):
    assert resolve_headers(McpServer(auth_type="none", forward_rules=[]), {"x": "y"}) == {}


def test_static_headers_are_decrypted(unit_env):
    headers = {"X-Api-Key": "k", "X-Other": "v"}
    server = McpServer(auth_type="static_headers", headers_enc=encrypt_secret(json.dumps(headers)))
    assert resolve_headers(server, {}) == headers


def test_static_headers_undecryptable(unit_env):
    server = McpServer(auth_type="static_headers", headers_enc="v1:garbage")
    with pytest.raises(Invalid, match="^secret cannot be decrypted$"):
        resolve_headers(server, {})


def _forward(*rules: dict[str, object]) -> McpServer:
    return McpServer(auth_type="forward", forward_rules=list(rules))


def test_forward_required_missing(unit_env):
    server = _forward({"header": "Authorization", "context_key": "token", "required": True})
    with pytest.raises(Invalid, match="^missing context key: token$"):
        resolve_headers(server, {"other": "x"})


def test_forward_optional_missing_and_extra_keys_ignored(unit_env):
    server = _forward(
        {"header": "Authorization", "context_key": "token", "required": True},
        {"header": "X-Tenant", "context_key": "tenant", "required": False},
    )
    assert resolve_headers(server, {"token": "Bearer t", "unused": "x"}) == {
        "Authorization": "Bearer t"
    }
    assert resolve_headers(server, {"token": "a", "tenant": "b"}) == {
        "Authorization": "a",
        "X-Tenant": "b",
    }


def test_catalog_hash_ignores_order():
    a = ToolInfo("a", "", {"type": "object"})
    b = ToolInfo("b", "d", {})
    assert catalog_hash([a, b]) == catalog_hash([b, a])
    assert catalog_hash([a]) != catalog_hash([a, b])
    assert len(catalog_hash([])) == 64


def test_forward_context_value_must_be_a_field_value(unit_env):
    server = _forward({"header": "Authorization", "context_key": "token", "required": True})
    for bad in ["Bearer x\n", "a\rb", "\x00", "café", " lead", "trail ", "tab\t"]:
        with pytest.raises(Invalid, match="^invalid context value: token$"):
            resolve_headers(server, {"token": bad})
    assert resolve_headers(server, {"token": "Bearer a\tb"}) == {"Authorization": "Bearer a\tb"}


async def test_fetch_tools_prefers_blocked_destination_leaf(monkeypatch):
    async def fail(url, headers):
        raise ExceptionGroup(
            "g", [ConnectionError("x"), ExceptionGroup("h", [BlockedDestination()])]
        )

    monkeypatch.setattr(client, "_fetch", fail)
    with pytest.raises(BlockedDestination):
        await client.fetch_tools("http://h/", {})
