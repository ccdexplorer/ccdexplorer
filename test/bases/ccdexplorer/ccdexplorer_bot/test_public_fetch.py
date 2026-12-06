"""The bot's domain-name lookup only reaches public addresses.

When a web23 domain is minted, the bot asks the wallet proxy for the token's
metadata url and then fetches that url to read the domain name. The url is
whatever the contract published, so without a check it could point the bot
at an internal service -- and the `name` it read would go out in a
notification. The ms_metadata service got the same guard in its own client.

The check sits in the session's resolver, so the address the connection uses
is the address that was checked, and in the fetch loop for urls that are
already an ip address (aiohttp skips the resolver for those). Redirects are
followed by hand so that every hop passes both.
"""

import socket

import aiohttp
import pytest
from aiohttp import web
from ccdexplorer.ccdexplorer_bot.bot import public_fetch
from ccdexplorer.ccdexplorer_bot.bot.public_fetch import (
    PublicOnlyResolver,
    Refused,
    fetch_public_json,
)


def _only_loopback_one(ip: str) -> bool:
    """Treats 127.0.0.1 as public, so a local server can stand in for one."""
    return ip == "127.0.0.1"


class _FixedResolver(aiohttp.abc.AbstractResolver):
    def __init__(self, answers: dict[str, str]):
        self.answers = answers

    async def resolve(self, host, port=0, family=socket.AF_INET):
        return [
            {
                "hostname": host,
                "host": self.answers[host],
                "port": port,
                "family": socket.AF_INET,
                "proto": 0,
                "flags": 0,
            }
        ]

    async def close(self):
        pass


@pytest.fixture
async def server():
    hits = []

    async def doc(request):
        hits.append(request.path)
        return web.json_response({"name": "alice.ccd"})

    async def to_private(request):
        hits.append(request.path)
        raise web.HTTPFound("http://10.0.0.1/doc")

    async def to_private_name(request):
        hits.append(request.path)
        raise web.HTTPFound(f"http://internal.test:{request.url.port}/doc")

    async def to_doc(request):
        hits.append(request.path)
        raise web.HTTPFound("/doc")

    async def big(request):
        hits.append(request.path)
        return web.Response(body=b"[" + b"1," * (2 * 1024 * 1024) + b"1]")

    app = web.Application()
    app.router.add_get("/doc", doc)
    app.router.add_get("/to-private", to_private)
    app.router.add_get("/to-private-name", to_private_name)
    app.router.add_get("/to-doc", to_doc)
    app.router.add_get("/big", big)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    yield type("S", (), {"port": port, "hits": hits})
    await runner.cleanup()


def _session(answers: dict[str, str]) -> aiohttp.ClientSession:
    resolver = PublicOnlyResolver(_FixedResolver(answers), is_public=_only_loopback_one)
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(resolver=resolver, use_dns_cache=False),
        timeout=aiohttp.ClientTimeout(total=5),
    )


async def test_a_public_document_is_read(server):
    async with _session({"public.test": "127.0.0.1"}) as session:
        got = await fetch_public_json(
            session, f"http://public.test:{server.port}/doc", is_public=_only_loopback_one
        )
    assert got == {"name": "alice.ccd"}


async def test_a_redirect_to_a_public_document_is_followed(server):
    async with _session({"public.test": "127.0.0.1"}) as session:
        got = await fetch_public_json(
            session, f"http://public.test:{server.port}/to-doc", is_public=_only_loopback_one
        )
    assert got == {"name": "alice.ccd"}
    assert server.hits == ["/to-doc", "/doc"]


async def test_a_name_that_resolves_to_a_private_address_is_refused(server):
    async with _session({"internal.test": "10.0.0.1"}) as session:
        with pytest.raises(Refused):
            await fetch_public_json(
                session, f"http://internal.test:{server.port}/doc", is_public=_only_loopback_one
            )


async def test_a_private_ip_url_is_refused_without_a_request(server):
    async with _session({}) as session:
        with pytest.raises(Refused):
            await fetch_public_json(
                session, f"http://127.0.0.2:{server.port}/doc", is_public=_only_loopback_one
            )
    assert server.hits == []


async def test_a_redirect_to_a_private_ip_is_refused(server):
    async with _session({"public.test": "127.0.0.1"}) as session:
        with pytest.raises(Refused):
            await fetch_public_json(
                session,
                f"http://public.test:{server.port}/to-private",
                is_public=_only_loopback_one,
            )


async def test_a_redirect_to_a_name_for_a_private_address_is_refused(server):
    answers = {"public.test": "127.0.0.1", "internal.test": "10.0.0.1"}
    async with _session(answers) as session:
        with pytest.raises(Refused):
            await fetch_public_json(
                session,
                f"http://public.test:{server.port}/to-private-name",
                is_public=_only_loopback_one,
            )
    assert server.hits == ["/to-private-name"]


async def test_a_body_over_the_cap_is_refused(server):
    async with _session({"public.test": "127.0.0.1"}) as session:
        with pytest.raises(Refused):
            await fetch_public_json(
                session, f"http://public.test:{server.port}/big", is_public=_only_loopback_one
            )


async def test_a_non_http_url_is_refused():
    async with _session({}) as session:
        with pytest.raises(Refused):
            await fetch_public_json(session, "file:///etc/passwd", is_public=_only_loopback_one)


@pytest.mark.parametrize(
    "ip, public",
    [
        ("10.0.0.1", False),
        ("127.0.0.1", False),
        ("169.254.169.254", False),
        ("100.64.0.1", False),
        ("192.168.1.1", False),
        ("::1", False),
        ("::ffff:10.0.0.1", False),
        ("fe80::1%en0", False),
        ("1.1.1.1", True),
        ("2606:4700:4700::1111", True),
    ],
)
def test_what_counts_as_public(ip, public):
    assert public_fetch.is_public(ip) is public


# --- the caller -------------------------------------------------------------


async def test_a_refused_metadata_url_is_no_domain_name_not_a_failed_block(monkeypatch):
    from ccdexplorer.ccdexplorer_bot.bot.blocks_logic import Mixin

    async def refuse(session, url, **_):
        raise Refused("10.0.0.1 is not a public address")

    monkeypatch.setattr(public_fetch, "fetch_public_json", refuse)

    assert await object.__new__(Mixin).find_web23_domain_name("<9377,0>-70662000") is None


async def test_a_metadata_document_without_a_name_is_no_domain_name(monkeypatch):
    from ccdexplorer.ccdexplorer_bot.bot.blocks_logic import Mixin

    async def answer(session, url, **_):
        if "wallet-proxy" in url:
            return {"metadata": [{"metadataURL": "https://example.org/m.json"}]}
        return {"description": "no name here"}

    monkeypatch.setattr(public_fetch, "fetch_public_json", answer)

    assert await object.__new__(Mixin).find_web23_domain_name("<9377,0>-70662000") is None


async def test_the_domain_name_is_read_from_the_metadata(monkeypatch):
    from ccdexplorer.ccdexplorer_bot.bot.blocks_logic import Mixin

    seen = []

    async def answer(session, url, **_):
        seen.append(url)
        if "wallet-proxy" in url:
            return {"metadata": [{"metadataURL": "https://example.org/m.json"}]}
        return {"name": "alice.ccd"}

    monkeypatch.setattr(public_fetch, "fetch_public_json", answer)

    assert await object.__new__(Mixin).find_web23_domain_name("<9377,0>-70662000") == "alice.ccd"
    assert seen[1] == "https://example.org/m.json"


async def test_a_wallet_proxy_timeout_is_no_domain_name(monkeypatch):
    from ccdexplorer.ccdexplorer_bot.bot.blocks_logic import Mixin

    async def slow(session, url, **_):
        raise TimeoutError

    monkeypatch.setattr(public_fetch, "fetch_public_json", slow)

    assert await object.__new__(Mixin).find_web23_domain_name("<9377,0>-70662000") is None
