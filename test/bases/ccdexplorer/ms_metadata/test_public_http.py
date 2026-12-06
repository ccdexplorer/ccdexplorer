"""A metadata url from chain may only reach the public internet.

Whoever deploys a CIS-2 contract chooses its metadata url, ms_metadata
fetches it from inside the tunnel, and what comes back is shown on the
token's public page. So the client refuses any host that resolves to a
non-public address, re-checks every redirect hop, checks the address it
actually connected to (DNS can answer differently the second time), and
stops reading at a size cap.
"""

import socket

import httpx2 as httpx
import pytest

PUBLIC_IP = "93.184.215.14"


class _Peer:
    def __init__(self, ip):
        self.ip = ip

    def get_extra_info(self, name):
        return (self.ip, 443) if name == "server_addr" else None


def _resolver(table):
    def resolve(host, port, *args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (table[host], port))]

    return resolve


def _mod():
    from ccdexplorer.ms_metadata import public_http

    return public_http


def _client(handler, table, peer_ip=PUBLIC_IP, max_bytes=1024):
    calls = []

    def recording(request):
        calls.append(str(request.url))
        response = handler(request)
        response.extensions["network_stream"] = _Peer(peer_ip)
        return response

    transport = _mod().PublicOnlyTransport(
        inner=httpx.MockTransport(recording),
        resolve=_resolver(table),
        max_bytes=max_bytes,
    )
    return httpx.Client(transport=transport, follow_redirects=True), calls


def _json(request):
    return httpx.Response(200, json={"name": "token"})


def test_a_public_url_is_fetched():
    client, calls = _client(_json, {"meta.example": PUBLIC_IP})

    assert client.get("https://meta.example/1.json").json() == {"name": "token"}
    assert calls == ["https://meta.example/1.json"]


@pytest.mark.parametrize(
    "ip",
    ["10.164.0.100", "127.0.0.1", "172.18.0.5", "169.254.169.254", "100.64.0.1", "0.0.0.0"],
)
def test_a_host_that_resolves_inside_is_refused_before_any_request(ip):
    client, calls = _client(_json, {"meta.example": ip})

    with pytest.raises(_mod().Refused):
        client.get("http://meta.example:3001/graphql")
    assert calls == []


@pytest.mark.parametrize(
    "url", ["http://10.164.0.100:3001/graphql", "http://[::1]/", "http://[::ffff:10.0.0.1]/"]
)
def test_a_literal_internal_address_is_refused(url):
    client, calls = _client(_json, {})

    with pytest.raises(_mod().Refused):
        client.get(url)
    assert calls == []


def test_a_redirect_into_the_tunnel_is_refused():
    def handler(request):
        if request.url.host == "meta.example":
            return httpx.Response(302, headers={"location": "http://dagster.internal:3001/graphql"})
        return httpx.Response(200, json={"data": "internal"})

    client, calls = _client(
        handler, {"meta.example": PUBLIC_IP, "dagster.internal": "10.164.0.100"}
    )

    with pytest.raises(_mod().Refused):
        client.get("https://meta.example/1.json")
    assert calls == ["https://meta.example/1.json"]


def test_a_public_redirect_is_followed():
    def handler(request):
        if request.url.path == "/ipfs/cid":
            return httpx.Response(301, headers={"location": "https://ipfs.io/ipfs/cid/"})
        return _json(request)

    client, calls = _client(handler, {"ipfs.io": PUBLIC_IP})

    assert client.get("https://ipfs.io/ipfs/cid").json() == {"name": "token"}
    assert calls == ["https://ipfs.io/ipfs/cid", "https://ipfs.io/ipfs/cid/"]


def test_a_connection_that_lands_inside_is_refused():
    """DNS said public, the socket says otherwise: rebinding."""
    client, _ = _client(_json, {"meta.example": PUBLIC_IP}, peer_ip="10.164.0.100")

    with pytest.raises(_mod().Refused):
        client.get("https://meta.example/1.json")


def test_an_unknown_peer_is_refused():
    """No address to check means nothing was checked."""

    def handler(request):
        return httpx.Response(200, json={})

    transport = _mod().PublicOnlyTransport(
        inner=httpx.MockTransport(handler), resolve=_resolver({"meta.example": PUBLIC_IP})
    )
    with pytest.raises(_mod().Refused):
        httpx.Client(transport=transport).get("https://meta.example/1.json")


def test_a_body_over_the_cap_is_refused():
    def handler(request):
        return httpx.Response(200, content=b"x" * 5000)

    client, _ = _client(handler, {"meta.example": PUBLIC_IP}, max_bytes=1024)

    with pytest.raises(_mod().Refused):
        client.get("https://meta.example/big")


def test_the_service_client_is_guarded():
    client = _mod().public_client()

    assert isinstance(client._transport, _mod().PublicOnlyTransport)
    assert client.follow_redirects
