"""/accounts/get-addresses takes a bounded list of indexes and nothing else.

The route put whatever JSON it was sent straight into `{"$in": ...}`: any
number of indexes, or objects, which Mongo reads as operators. It is public
behind an api key, so it now takes a list of at most REQUEST_LIMIT plain
non-negative integers and refuses anything else with a 400.
"""

import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app.routers.v2 import accounts_v2

CAP = 500


class _Request:
    def __init__(self, payload):
        self._body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.app = SimpleNamespace(REQUEST_LIMIT=CAP)

    async def body(self):
        return self._body


@pytest.fixture
def queries(monkeypatch):
    seen = []

    async def await_await(db, collection, pipeline, *args, **kwargs):
        seen.append(pipeline)
        indexes = pipeline[0]["$match"]["account_index"]["$in"]
        return [{"account_index": i, "_id": f"addr{i}"} for i in indexes]

    monkeypatch.setattr(accounts_v2, "await_await", await_await)
    monkeypatch.setattr(accounts_v2, "net_db", lambda mongomotor, net: None)
    return seen


async def _call(payload):
    return await accounts_v2.get_account_addresses(
        _Request(payload), "mainnet", mongomotor=None, api_key="k"
    )


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(list(range(CAP + 1)), id="more-than-the-request-limit"),
        pytest.param([{"$gt": -1}], id="an-operator"),
        pytest.param({"$in": [1]}, id="an-object"),
        pytest.param(["1"], id="a-string"),
        pytest.param([True], id="a-bool"),
        pytest.param([-1], id="negative"),
        pytest.param(b"not json", id="not-json"),
    ],
)
async def test_anything_but_a_short_list_of_indexes_is_refused(queries, payload):
    with pytest.raises(HTTPException) as refused:
        await _call(payload)

    assert refused.value.status_code == 400
    assert queries == []


async def test_a_list_of_indexes_is_resolved(queries):
    assert await _call([3, 5]) == {3: "addr3", 5: "addr5"}


async def test_the_limit_itself_is_allowed(queries):
    assert len(await _call(list(range(CAP)))) == CAP
