"""An http client for urls someone else chose, kept to the public internet.

A token's metadata url is published on chain by whoever deployed the
contract. This service fetches it from inside the tunnel, and what comes back
-- the document, or the error -- is shown on the token's public page. Without
a check, a url (or a redirect) pointing at an internal service is a way to
read that service from outside.

So the transport refuses a request whose host resolves to anything but a
public address, and does so on every hop, because the client follows
redirects through it. It then checks the address the connection actually
reached, since a name can resolve differently the second time (DNS
rebinding), and caps how much of the body it reads.
"""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Callable, Iterator

import httpx2 as httpx

#: Far above any real metadata document, far below what would hurt.
MAX_BYTES = 2 * 1024 * 1024


class Refused(Exception):
    """A url this client will not fetch."""


def _is_public(ip: str) -> bool:
    address = ipaddress.ip_address(ip.split("%", 1)[0])
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address.is_global and not address.is_multicast


class _CappedStream(httpx.SyncByteStream):
    def __init__(self, inner: httpx.SyncByteStream, max_bytes: int):
        self._inner = inner
        self._max_bytes = max_bytes

    def __iter__(self) -> Iterator[bytes]:
        total = 0
        for chunk in self._inner:
            total += len(chunk)
            if total > self._max_bytes:
                raise Refused(f"response is larger than {self._max_bytes} bytes")
            yield chunk

    def close(self) -> None:
        self._inner.close()


class PublicOnlyTransport(httpx.BaseTransport):
    """Sends a request only to public addresses, and reads a capped body."""

    def __init__(
        self,
        inner: httpx.BaseTransport | None = None,
        resolve: Callable = socket.getaddrinfo,
        max_bytes: int = MAX_BYTES,
    ):
        self._inner = inner or httpx.HTTPTransport()
        self._resolve = resolve
        self._max_bytes = max_bytes

    def _check_host(self, url: httpx.URL) -> None:
        if url.scheme not in ("http", "https") or not url.host:
            raise Refused(f"not an http(s) url: {url}")
        try:
            literal = ipaddress.ip_address(url.host)
        except ValueError:
            literal = None
        if literal is not None:
            if not _is_public(str(literal)):
                raise Refused(f"{url.host} is not a public address")
            return
        port = url.port or (443 if url.scheme == "https" else 80)
        try:
            answers = self._resolve(url.host, port, type=socket.SOCK_STREAM)
        except (socket.gaierror, UnicodeError) as error:
            raise Refused(f"{url.host} does not resolve: {error}") from None
        if not answers or not all(_is_public(answer[4][0]) for answer in answers):
            raise Refused(f"{url.host} is not a public address")

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self._check_host(request.url)
        response = self._inner.handle_request(request)
        stream = response.extensions.get("network_stream")
        peer = stream.get_extra_info("server_addr") if stream is not None else None
        if not peer or not _is_public(str(peer[0])):
            response.close()
            raise Refused(f"{request.url.host} connected to a non-public address")
        assert isinstance(response.stream, httpx.SyncByteStream)
        return httpx.Response(
            status_code=response.status_code,
            headers=response.headers,
            stream=_CappedStream(response.stream, self._max_bytes),
            extensions=response.extensions,
        )

    def close(self) -> None:
        self._inner.close()


def public_client(timeout: float = 10.0) -> httpx.Client:
    """The client ms_metadata fetches metadata urls with.

    Redirects are followed by the client, so each hop passes the transport's
    checks. ipfs.io answers /ipfs/<cid> with a 301 to /ipfs/<cid>/, which is
    why they are followed at all.
    """
    return httpx.Client(transport=PublicOnlyTransport(), follow_redirects=True, timeout=timeout)
