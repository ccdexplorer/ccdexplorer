"""Curated notices on tokens, served to the site.

The first one: VNX asked on 2026-12-11 for a notice on VEUR, whose exchange
services were discontinued on 22 May 2026. A PLT's description comes from the
issuer's own metadata, which the explorer displays but does not edit, so a
notice needs its own data.
"""

import pytest


def _route():
    from ccdexplorer.ccdexplorer_api.app.routers.v2 import tokens_v2

    return tokens_v2


VEUR = {
    "_id": "mainnet-VEUR",
    "net": "mainnet",
    "token_id": "VEUR",
    "label": "Discontinued",
    "text": "Exchange services for VEUR provided by VNX Commodities AG were fully discontinued on 22 May 2026.",
    "date": "2026-05-22",
    "source_name": "VNX Commodities AG",
    "source_url": "https://vnx.li/news/changes-in-exchange-activities.html",
}


class _Cursor:
    def __init__(self, docs):
        self.docs = docs

    async def to_list(self, length=None):
        return list(self.docs)


class _Collection:
    def __init__(self, docs):
        self.docs = docs
        self.queries = []

    def find(self, query, projection=None):
        self.queries.append(query)
        return _Cursor([d for d in self.docs if d["net"] == query.get("net")])


class _Motor:
    def __init__(self, docs):
        self.collection = _Collection(docs)
        self.utilities = self

    def __getitem__(self, _name):
        return self.collection


@pytest.fixture(autouse=True)
def _clear_cache():
    _route()._token_notices_cache.clear()
    yield
    _route()._token_notices_cache.clear()


async def test_notices_are_served_for_the_net_asked():
    testnet = dict(VEUR, _id="testnet-X", net="testnet", token_id="X")
    motor = _Motor([VEUR, testnet])

    got = await _route().get_token_notices(request=None, net="mainnet", mongomotor=motor, api_key=None)

    assert [n["token_id"] for n in got] == ["VEUR"]
    assert got[0]["label"] == "Discontinued"
    assert got[0]["source_url"] == VEUR["source_url"]


async def test_the_mongo_id_is_not_part_of_the_answer():
    got = await _route().get_token_notices(
        request=None, net="mainnet", mongomotor=_Motor([VEUR]), api_key=None
    )

    assert "_id" not in got[0]


async def test_a_net_without_notices_gets_an_empty_list():
    got = await _route().get_token_notices(
        request=None, net="devnet", mongomotor=_Motor([VEUR]), api_key=None
    )

    assert got == []


async def test_notices_are_cached_per_net():
    """Every PLT page and the token list ask; the collection changes by hand."""
    motor = _Motor([VEUR])

    for _ in range(5):
        await _route().get_token_notices(request=None, net="mainnet", mongomotor=motor, api_key=None)

    assert len(motor.collection.queries) == 1


async def test_a_malformed_document_is_skipped_not_fatal():
    """One bad hand-written document must not take the token pages down."""
    broken = {"_id": "mainnet-BAD", "net": "mainnet", "token_id": "BAD"}
    got = await _route().get_token_notices(
        request=None, net="mainnet", mongomotor=_Motor([broken, VEUR]), api_key=None
    )

    assert [n["token_id"] for n in got] == ["VEUR"]
