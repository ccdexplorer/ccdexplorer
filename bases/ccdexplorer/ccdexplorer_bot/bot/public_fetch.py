"""Fetching urls someone else chose, kept to the public internet.

A web23 domain's metadata url is published on chain. The bot fetches it to
read the domain name, which then goes out in a notification, so a url (or a
redirect) pointing at an internal service would be a way to make the bot
reach that service.

Names are checked in the session's resolver, which is also what the
connection uses, so the address that was checked is the address that is
reached. aiohttp skips the resolver for a url that is already an ip address,
so the fetch loop checks those itself, and follows redirects by hand so that
every hop gets both checks.
"""

from __future__ import annotations

import ipaddress
import json
import socket
from collections.abc import Callable
from typing import Any

import aiohttp
from yarl import URL

#: Far above any real metadata document, far below what would hurt.
MAX_BYTES = 2 * 1024 * 1024
MAX_REDIRECTS = 5
_REDIRECTS = {301, 302, 303, 307, 308}


class Refused(Exception):
    """A url this fetch will not follow."""


def is_public(ip: str) -> bool:
    address = ipaddress.ip_address(ip.split("%", 1)[0])
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address.is_global and not address.is_multicast


def _literal(host: str) -> str | None:
    try:
        return str(ipaddress.ip_address(host.split("%", 1)[0]))
    except ValueError:
        return None


class PublicOnlyResolver(aiohttp.abc.AbstractResolver):
    """Resolves a name only if every address it has is public."""

    def __init__(
        self,
        inner: aiohttp.abc.AbstractResolver | None = None,
        is_public: Callable[[str], bool] = is_public,
    ):
        self._inner = inner or aiohttp.ThreadedResolver()
        self._is_public = is_public

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET):
        answers = await self._inner.resolve(host, port, family)
        if not answers or not all(self._is_public(answer["host"]) for answer in answers):
            raise Refused(f"{host} is not a public address")
        return answers

    async def close(self) -> None:
        await self._inner.close()


def public_session(total_seconds: float = 10.0) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(resolver=PublicOnlyResolver()),
        timeout=aiohttp.ClientTimeout(total=total_seconds, sock_connect=2, sock_read=5),
    )


async def fetch_public_json(
    session: aiohttp.ClientSession,
    url: str,
    *,
    is_public: Callable[[str], bool] = is_public,
    max_bytes: int = MAX_BYTES,
) -> Any:
    """The JSON document at `url`, or Refused if any hop leaves the public
    internet or the body is larger than `max_bytes`."""
    target = URL(url)
    for _ in range(MAX_REDIRECTS + 1):
        if target.scheme not in ("http", "https") or not target.host:
            raise Refused(f"not an http(s) url: {target}")
        literal = _literal(target.host)
        if literal is not None and not is_public(literal):
            raise Refused(f"{target.host} is not a public address")
        try:
            async with session.get(target, allow_redirects=False) as resp:
                location = resp.headers.get("Location")
                if resp.status in _REDIRECTS and location:
                    target = resp.url.join(URL(location))
                    continue
                resp.raise_for_status()
                body = bytearray()
                async for chunk in resp.content.iter_chunked(64 * 1024):
                    body += chunk
                    if len(body) > max_bytes:
                        raise Refused(f"response is larger than {max_bytes} bytes")
                return json.loads(body)
        except aiohttp.ClientConnectorError as error:
            # aiohttp wraps what the resolver raised; say what it was.
            if isinstance(error.os_error, Refused) or isinstance(error.__cause__, Refused):
                raise Refused(str(error)) from error
            raise
    raise Refused(f"more than {MAX_REDIRECTS} redirects")
