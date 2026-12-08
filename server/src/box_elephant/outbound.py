"""The only way to call tenant-supplied URLs: syntax checks plus a DNS-pinning SSRF guard."""

import asyncio
import ipaddress
import socket
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx

from box_elephant.errors import Invalid
from box_elephant.settings import get_settings

DNS_TIMEOUT = 5.0

_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
_IPV4_COMPAT = ipaddress.IPv6Network("::/96")
_IPV4_TRANSLATED = ipaddress.IPv6Network("::ffff:0:0:0/96")
# Never public: local-use NAT64 (embedding is operator-defined) and deprecated site-local.
_ALWAYS_PRIVATE = (ipaddress.IPv6Network("64:ff9b:1::/48"), ipaddress.IPv6Network("fec0::/10"))

# Only kwargs that cannot change where or how the request is routed (proxy, mounts,
# trust_env, verify, ... could bypass the guard or TLS checks).
_ALLOWED_CLIENT_KWARGS = frozenset(
    {"headers", "timeout", "base_url", "auth", "params", "cookies", "event_hooks"}
)  # plus max_response_bytes, which guarded_client consumes itself


class BlockedDestination(Exception):
    def __init__(self) -> None:
        super().__init__("destination not allowed")


class ResponseTooLarge(Exception):
    def __init__(self) -> None:
        super().__init__("response too large")


class _CappedStream(httpx.AsyncByteStream):
    # Counts wire bytes; GuardedTransport only uses it on identity-encoded responses, so
    # httpx's content decoding cannot expand the body past the cap.
    def __init__(self, inner: httpx.AsyncByteStream, limit: int) -> None:
        self._inner = inner
        self._limit = limit

    async def __aiter__(self) -> AsyncIterator[bytes]:
        seen = 0
        async for chunk in self._inner:
            seen += len(chunk)
            if seen > self._limit:
                raise ResponseTooLarge
            yield chunk

    async def aclose(self) -> None:
        await self._inner.aclose()


def _is_public_v4(addr: ipaddress.IPv4Address) -> bool:
    return addr.is_global and not addr.is_multicast


def is_public_ip(ip: str) -> bool:
    addr = ipaddress.ip_address(ip)
    if isinstance(addr, ipaddress.IPv4Address):
        return _is_public_v4(addr)
    # IPv6 forms that embed an IPv4 address are judged by the embedded address.
    if addr.ipv4_mapped is not None:
        return _is_public_v4(addr.ipv4_mapped)
    if any(addr in net for net in _ALWAYS_PRIVATE):
        return False
    if addr in _NAT64 or addr in _IPV4_COMPAT or addr in _IPV4_TRANSLATED:
        return _is_public_v4(ipaddress.IPv4Address(int(addr) & 0xFFFFFFFF))
    if addr.sixtofour is not None:
        return _is_public_v4(addr.sixtofour)
    if addr.teredo is not None:
        return all(map(_is_public_v4, addr.teredo))
    return addr.is_global and not addr.is_multicast


def validate_outbound_url(url: str) -> str:
    try:
        parsed = httpx.URL(url)
    except httpx.InvalidURL:
        raise Invalid("url is invalid") from None
    if parsed.scheme not in ("http", "https"):
        raise Invalid("url scheme must be http or https")
    if not parsed.host:
        raise Invalid("url must have a host")
    if parsed.userinfo:
        raise Invalid("url must not contain credentials")
    if parsed.fragment:
        raise Invalid("url must not contain a fragment")
    return str(parsed)


async def _getaddrinfo(host: str, port: int) -> list[Any]:
    return await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)


async def resolve_checked(host: str, port: int) -> list[str]:
    try:
        async with asyncio.timeout(DNS_TIMEOUT):
            infos = await _getaddrinfo(host, port)
    except (OSError, UnicodeError):  # socket.gaierror and TimeoutError are OSErrors
        raise BlockedDestination from None
    addrs = list(dict.fromkeys(str(info[4][0]) for info in infos))
    if not addrs:
        raise BlockedDestination
    if not get_settings().allow_private_network and not all(map(is_public_ip, addrs)):
        raise BlockedDestination
    return addrs


class GuardedTransport(httpx.AsyncBaseTransport):
    """One inner transport (connection pool) per (scheme, host, port).

    httpcore pools by the address it connects to; with IP pinning that is the IP, so two
    hostnames on one IP would otherwise share a TLS connection verified for only one of them.
    """

    def __init__(
        self,
        inner_factory: Callable[[], httpx.AsyncBaseTransport] = httpx.AsyncHTTPTransport,
        max_response_bytes: int | None = None,
    ) -> None:
        self._inner_factory = inner_factory
        self._inners: dict[tuple[str, str, int], httpx.AsyncBaseTransport] = {}
        self._max_response_bytes = max_response_bytes

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self._max_response_bytes is None:
            return await self._handle(request)
        # Compressed bodies are decoded above the transport and could blow past the cap.
        headers = request.headers.copy()
        headers["Accept-Encoding"] = "identity"
        capped = httpx.Request(
            request.method,
            request.url,
            headers=headers,
            stream=request.stream,
            extensions=request.extensions,
        )
        response = await self._handle(capped)
        response.request = request
        if response.headers.get("Content-Encoding", "").strip().lower() not in ("", "identity"):
            await response.aclose()
            raise ResponseTooLarge
        assert isinstance(response.stream, httpx.AsyncByteStream)
        response.stream = _CappedStream(response.stream, self._max_response_bytes)
        return response

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if url.scheme not in ("http", "https"):
            raise BlockedDestination
        host = url.raw_host.decode("ascii")  # IDNA-encoded, as DNS and SNI expect
        port = url.port or (443 if url.scheme == "https" else 80)
        key = (url.scheme, host, port)
        if key not in self._inners:
            self._inners[key] = self._inner_factory()
        inner = self._inners[key]
        if get_settings().allow_private_network:
            return await inner.handle_async_request(request)
        addrs = await resolve_checked(host, port)
        # Connect to the validated IP so a later DNS change cannot redirect us; TLS still
        # verifies the certificate against the original hostname via sni_hostname.
        # A new Request keeps the caller's (and response.request's) URL untouched.
        headers = request.headers.copy()
        headers.setdefault("Host", url.netloc.decode("ascii"))
        pinned = httpx.Request(
            request.method,
            url.copy_with(host=addrs[0]),
            headers=headers,
            stream=request.stream,
            extensions={**request.extensions, "sni_hostname": host},
        )
        response = await inner.handle_async_request(pinned)
        response.request = request
        return response

    async def aclose(self) -> None:
        inners, self._inners = list(self._inners.values()), {}
        for inner in inners:
            await inner.aclose()


def guarded_client(*, max_response_bytes: int | None = None, **kwargs: Any) -> httpx.AsyncClient:
    """`max_response_bytes` caps each response body (ResponseTooLarge once exceeded)."""
    rejected = set(kwargs) - _ALLOWED_CLIENT_KWARGS
    if rejected:
        raise TypeError(f"guarded_client does not accept: {', '.join(sorted(rejected))}")
    kwargs.setdefault("timeout", 30.0)
    transport = GuardedTransport(max_response_bytes=max_response_bytes)
    return httpx.AsyncClient(transport=transport, follow_redirects=False, **kwargs)
