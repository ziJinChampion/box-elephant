"""The only way to call tenant-supplied URLs: syntax checks plus a DNS-pinning SSRF guard."""

import asyncio
import ipaddress
import socket
from typing import Any

import httpx

from box_elephant.errors import Invalid
from box_elephant.settings import get_settings


class BlockedDestination(Exception):
    def __init__(self) -> None:
        super().__init__("destination not allowed")


def is_public_ip(ip: str) -> bool:
    addr = ipaddress.ip_address(ip)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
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
        infos = await _getaddrinfo(host, port)
    except (OSError, UnicodeError):  # socket.gaierror is an OSError
        raise BlockedDestination from None
    addrs = list(dict.fromkeys(str(info[4][0]) for info in infos))
    if not addrs:
        raise BlockedDestination
    if not get_settings().allow_private_network and not all(map(is_public_ip, addrs)):
        raise BlockedDestination
    return addrs


class GuardedTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner: httpx.AsyncBaseTransport | None = None) -> None:
        self._inner = inner or httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if url.scheme not in ("http", "https"):
            raise BlockedDestination
        if not get_settings().allow_private_network:
            host = url.raw_host.decode("ascii")  # IDNA-encoded, as DNS and SNI expect
            addrs = await resolve_checked(host, url.port or (443 if url.scheme == "https" else 80))
            # Connect to the validated IP so a later DNS change cannot redirect us; TLS still
            # verifies the certificate against the original hostname via sni_hostname.
            request.extensions = {**request.extensions, "sni_hostname": host}
            request.headers.setdefault("Host", url.netloc.decode("ascii"))
            request.url = url.copy_with(host=addrs[0])
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def guarded_client(**kwargs: Any) -> httpx.AsyncClient:
    if "transport" in kwargs or "follow_redirects" in kwargs:
        raise TypeError("guarded_client does not allow overriding transport or follow_redirects")
    kwargs.setdefault("timeout", 30.0)
    return httpx.AsyncClient(transport=GuardedTransport(), follow_redirects=False, **kwargs)
