import asyncio
import socket
from collections.abc import AsyncIterator

import httpx
import pytest

from box_elephant import outbound
from box_elephant.errors import Invalid
from box_elephant.outbound import (
    BlockedDestination,
    GuardedTransport,
    ResponseTooLarge,
    guarded_client,
    is_public_ip,
    validate_outbound_url,
)
from box_elephant.settings import get_settings


@pytest.mark.parametrize(
    ("ip", "expected"),
    [
        *[
            (ip, False)
            for ip in [
                "127.0.0.1",
                "10.0.0.1",
                "172.16.0.1",
                "192.168.1.1",
                "169.254.169.254",
                "100.64.0.1",
                "0.0.0.0",
                "224.0.0.1",
                "::1",
                "fc00::1",
                "fe80::1",
                "::ffff:127.0.0.1",
                "::ffff:10.0.0.1",
                "64:ff9b::a00:5",
                "64:ff9b::a9fe:a9fe",
                "64:ff9b:1::808:808",
                "::7f00:1",
                "::ffff:0:a9fe:a9fe",
                "::ffff:0:7f00:1",
                "2002:a00:1::",
                "2001:0:4136:e378:8000:63bf:f5ff:fffe",
                "fec0::1",
            ]
        ],
        ("8.8.8.8", True),
        ("1.1.1.1", True),
        ("2606:4700:4700::1111", True),
        ("64:ff9b::808:808", True),
        ("::ffff:0:808:808", True),
    ],
)
def test_is_public_ip(ip: str, expected: bool) -> None:
    assert is_public_ip(ip) is expected


@pytest.mark.parametrize(
    ("url", "detail"),
    [
        ("https://user:pass@example.com/", "url must not contain credentials"),
        ("file:///etc/passwd", "url scheme must be http or https"),
        ("gopher://example.com/", "url scheme must be http or https"),
        ("https:///path", "url must have a host"),
        ("https://example.com/#frag", "url must not contain a fragment"),
    ],
)
def test_validate_outbound_url_rejects(url: str, detail: str) -> None:
    with pytest.raises(Invalid) as exc:
        validate_outbound_url(url)
    assert exc.value.detail == detail


@pytest.mark.parametrize("url", ["https://example.com/v1", "http://example.com:8080/x"])
def test_validate_outbound_url_accepts(url: str) -> None:
    assert validate_outbound_url(url) == url


class Recorder:
    def __init__(self, response: httpx.Response | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self.response = response or httpx.Response(200)
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.response


@pytest.fixture
def guard(unit_env: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    unit_env.setenv("BE_ALLOW_PRIVATE_NETWORK", "false")
    get_settings.cache_clear()
    return unit_env


def fake_resolver(monkeypatch: pytest.MonkeyPatch, addrs: list[str]) -> None:
    async def getaddrinfo(host: str, port: int, **_: object) -> list[tuple[object, ...]]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port)) for a in addrs]

    monkeypatch.setattr(outbound, "_getaddrinfo", getaddrinfo)


def client(rec: Recorder) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=GuardedTransport(lambda: rec.transport))


async def test_guard_off_passes_request_through_unchanged(unit_env: pytest.MonkeyPatch) -> None:
    rec = Recorder()
    async with client(rec) as c:
        await c.get("http://127.0.0.1:9/x")
    assert [str(r.url) for r in rec.requests] == ["http://127.0.0.1:9/x"]
    assert "sni_hostname" not in rec.requests[0].extensions


async def test_guard_on_blocks_private_resolution(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["10.0.0.5"])
    rec = Recorder()
    async with client(rec) as c:
        with pytest.raises(BlockedDestination, match="^destination not allowed$"):
            await c.get("https://internal.example.com/")
    assert rec.requests == []


async def test_guard_on_blocks_mixed_resolution(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["8.8.8.8", "10.0.0.5"])
    rec = Recorder()
    async with client(rec) as c:
        with pytest.raises(BlockedDestination):
            await c.get("https://mixed.example.com/")
    assert rec.requests == []


@pytest.mark.parametrize("url", ["http://169.254.169.254/latest/meta-data", "http://[::1]/"])
async def test_guard_on_blocks_ip_literals_and_metadata(
    guard: pytest.MonkeyPatch, url: str
) -> None:
    rec = Recorder()
    async with client(rec) as c:
        with pytest.raises(BlockedDestination):
            await c.get(url)
    assert rec.requests == []


async def test_guard_on_pins_validated_ip(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["93.184.216.34"])
    rec = Recorder()
    async with client(rec) as c:
        await c.get("https://api.example.com/v1?q=1")
    (req,) = rec.requests
    assert req.url.host == "93.184.216.34"
    assert req.url.path == "/v1" and req.url.query == b"q=1"
    assert req.headers["host"] == "api.example.com"
    assert req.extensions["sni_hostname"] == "api.example.com"


async def test_guard_on_pins_ipv6(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["2606:4700:4700::1111"])
    rec = Recorder()
    async with client(rec) as c:
        await c.get("https://api.example.com/")
    assert str(rec.requests[0].url) == "https://[2606:4700:4700::1111]/"


async def test_guard_on_preserves_non_default_port_in_host_header(
    guard: pytest.MonkeyPatch,
) -> None:
    fake_resolver(guard, ["93.184.216.34"])
    rec = Recorder()
    async with client(rec) as c:
        await c.get("https://api.example.com:8443/v1")
    (req,) = rec.requests
    assert req.headers["host"] == "api.example.com:8443"
    assert req.url.port == 8443


async def test_guard_rejects_non_http_scheme(unit_env: pytest.MonkeyPatch) -> None:
    rec = Recorder()
    with pytest.raises(BlockedDestination):
        await GuardedTransport(lambda: rec.transport).handle_async_request(
            httpx.Request("GET", "ftp://example.com/")
        )
    assert rec.requests == []


async def test_redirects_are_not_followed(unit_env: pytest.MonkeyPatch) -> None:
    rec = Recorder(httpx.Response(302, headers={"location": "http://127.0.0.1/"}))
    unit_env.setattr(
        outbound, "GuardedTransport", lambda **kw: GuardedTransport(lambda: rec.transport, **kw)
    )
    async with guarded_client() as c:
        resp = await c.get("http://example.com/")
    assert resp.status_code == 302
    assert len(rec.requests) == 1


async def test_resolution_failure_is_blocked(guard: pytest.MonkeyPatch) -> None:
    async def fail(*_: object, **__: object) -> None:
        raise socket.gaierror("nope")

    guard.setattr(outbound, "_getaddrinfo", fail)
    rec = Recorder()
    async with client(rec) as c:
        with pytest.raises(BlockedDestination):
            await c.get("https://nowhere.example.com/")
    assert rec.requests == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"transport": httpx.MockTransport(lambda r: httpx.Response(200))},
        {"follow_redirects": True},
        {"proxy": "http://proxy.example.com:3128"},
        {"mounts": {"all://": httpx.AsyncHTTPTransport()}},
        {"trust_env": True},
        {"verify": False},
    ],
)
def test_guarded_client_rejects_routing_kwargs(kwargs: dict[str, object]) -> None:
    with pytest.raises(TypeError):
        guarded_client(**kwargs)


def test_guarded_client_accepts_allowed_kwargs() -> None:
    guarded_client(headers={"x": "1"}, timeout=5.0, base_url="https://example.com")


async def test_guard_on_leaves_caller_request_untouched(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["93.184.216.34"])
    rec = Recorder()
    request = httpx.Request("GET", "https://api.example.com/v1")
    async with client(rec) as c:
        resp = await c.send(request)
    assert str(request.url) == "https://api.example.com/v1"
    assert "sni_hostname" not in request.extensions
    assert resp.request is request
    assert rec.requests[0].url.host == "93.184.216.34"


async def test_guard_on_uses_separate_pool_per_hostname(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["93.184.216.34"])
    created: list[Recorder] = []

    def factory() -> httpx.AsyncBaseTransport:
        created.append(Recorder())
        return created[-1].transport

    async with httpx.AsyncClient(transport=GuardedTransport(factory)) as c:
        await c.get("https://a.example.com/")
        await c.get("https://b.example.com/")
        await c.get("https://a.example.com/again")
    assert [len(r.requests) for r in created] == [2, 1]


async def test_resolution_timeout_is_blocked(guard: pytest.MonkeyPatch) -> None:
    async def slow(*_: object, **__: object) -> None:
        await asyncio.sleep(10)

    guard.setattr(outbound, "_getaddrinfo", slow)
    guard.setattr(outbound, "DNS_TIMEOUT", 0.01)
    with pytest.raises(BlockedDestination):
        await outbound.resolve_checked("slow.example.com", 443)


async def test_guard_on_uses_idna_host_for_sni(guard: pytest.MonkeyPatch) -> None:
    fake_resolver(guard, ["93.184.216.34"])
    rec = Recorder()
    async with client(rec) as c:
        await c.get("https://müller.example/")
    assert rec.requests[0].extensions["sni_hostname"] == "xn--mller-kva.example"


async def _chunks(n: int, size: int) -> AsyncIterator[bytes]:
    for _ in range(n):
        yield b"x" * size


async def test_response_byte_cap_stops_streaming_body(unit_env: pytest.MonkeyPatch) -> None:
    pulled: list[int] = []

    async def body() -> AsyncIterator[bytes]:
        async for chunk in _chunks(100, 1000):
            pulled.append(len(chunk))
            yield chunk

    mock = httpx.MockTransport(lambda r: httpx.Response(200, content=body()))
    unit_env.setattr(
        outbound, "GuardedTransport", lambda **kw: GuardedTransport(lambda: mock, **kw)
    )
    async with guarded_client(max_response_bytes=2500) as c:
        with pytest.raises(ResponseTooLarge):
            await c.get("http://127.0.0.1:9/")
    assert len(pulled) == 3  # stopped at the first chunk over the cap, not the whole body


async def test_response_byte_cap_allows_body_within_limit(unit_env: pytest.MonkeyPatch) -> None:
    mock = httpx.MockTransport(lambda r: httpx.Response(200, content=_chunks(2, 1000)))
    async with httpx.AsyncClient(transport=GuardedTransport(lambda: mock, 2000)) as c:
        assert len((await c.get("http://127.0.0.1:9/")).content) == 2000


async def test_response_byte_cap_forces_identity_encoding(unit_env: pytest.MonkeyPatch) -> None:
    rec = Recorder()
    transport = GuardedTransport(lambda: rec.transport, max_response_bytes=100)
    async with httpx.AsyncClient(transport=transport) as c:
        resp = await c.get("http://127.0.0.1:9/", headers={"Accept-Encoding": "gzip"})
    assert rec.requests[0].headers["accept-encoding"] == "identity"
    assert resp.request.headers["accept-encoding"] == "gzip"  # caller's request untouched


async def test_response_byte_cap_rejects_encoded_body(unit_env: pytest.MonkeyPatch) -> None:
    gzipped = httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=b"x")
    rec = Recorder(gzipped)
    transport = GuardedTransport(lambda: rec.transport, max_response_bytes=100)
    async with httpx.AsyncClient(transport=transport) as c:
        with pytest.raises(ResponseTooLarge):
            await c.get("http://127.0.0.1:9/")
