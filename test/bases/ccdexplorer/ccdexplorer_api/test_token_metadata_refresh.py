"""The api's side of the token page's "Retry now" button.

The refresh route used to xadd onto a `blocks:metadata:{net}` Redis stream
that nothing reads, so a refresh did nothing at all. It now sends the same
process_block task the recurring job and token accounting send, to the queue
ms_metadata for that net consumes. A refresh per token is allowed once every
five minutes, claimed with SET NX in Redis, so an open button cannot become a
way to keep the worker fetching someone's url. Metadata is only ever fetched
on mainnet, so the route refuses the other nets.
"""

import asyncio
import datetime as dt
from types import SimpleNamespace

import mongomock
import pytest
from fastapi import HTTPException
from redis.exceptions import RedisError

from ccdexplorer.ccdexplorer_api.app import celery_producer
from ccdexplorer.ccdexplorer_api.app.routers.v2 import token_v2
from ccdexplorer.mongodb import Collections

TOKEN = "<9390,0>-01"


class FakeRedis:
    def __init__(self, broken=False):
        self.keys: dict[str, int] = {}
        self.broken = broken

    async def set(self, key, value, nx=False, ex=None):
        if self.broken:
            raise RedisError("connection refused")
        if nx and key in self.keys:
            return None
        self.keys[key] = ex
        return True

    async def ttl(self, key):
        return self.keys.get(key, -2)

    async def delete(self, key):
        self.keys.pop(key, None)


@pytest.fixture
def tokens():
    collection = mongomock.MongoClient().concordium_mainnet.tokens_token_addresses_v2
    collection.insert_one({"_id": TOKEN, "contract": "<9390,0>", "token_id": "01"})
    collection.insert_one({"_id": "<9391,0>-", "contract": "<9391,0>", "token_id": ""})
    return collection


@pytest.fixture
def queued(monkeypatch):
    sent: list[tuple[str, str]] = []

    async def record(token_address: str) -> None:
        sent.append(("mainnet", token_address))

    monkeypatch.setattr(token_v2, "queue_metadata_refresh", record)
    return sent


def _ask(tokens, redis, net="mainnet", index=9390, token_id="01"):
    return token_v2.add_token_address_to_metadata_refresh_queue(
        request=SimpleNamespace(app=SimpleNamespace(r=redis)),
        net=net,
        contract_index=index,
        contract_subindex=0,
        token_id=token_id,
        mongodb=SimpleNamespace(
            **{
                net: {Collections.tokens_token_addresses_v2: tokens}
                for net in ("mainnet", "testnet", "devnet")
            }
        ),
        api_key="k",
    )


async def test_a_refresh_queues_the_token(tokens, queued):
    response = await _ask(tokens, FakeRedis())

    assert response.status_code == 200
    assert queued == [("mainnet", TOKEN)]


async def test_a_fungible_token_is_asked_for_with_an_underscore(tokens, queued):
    await _ask(tokens, FakeRedis(), index=9391, token_id="_")

    assert queued == [("mainnet", "<9391,0>-")]


async def test_a_second_refresh_within_five_minutes_is_refused(tokens, queued):
    redis = FakeRedis()
    await _ask(tokens, redis)

    with pytest.raises(HTTPException) as refused:
        await _ask(tokens, redis)

    assert refused.value.status_code == 429
    assert queued == [("mainnet", TOKEN)]


async def test_the_refusal_says_when_to_come_back(tokens, queued):
    redis = FakeRedis()
    await _ask(tokens, redis)
    before = dt.datetime.now(dt.UTC)

    with pytest.raises(HTTPException) as refused:
        await _ask(tokens, redis)

    retry_after = dt.datetime.fromisoformat(refused.value.detail["retry_after"])
    assert before + dt.timedelta(minutes=4) < retry_after <= before + dt.timedelta(minutes=6)


async def test_the_cooldown_is_per_token(tokens, queued):
    redis = FakeRedis()
    await _ask(tokens, redis)
    await _ask(tokens, redis, index=9391, token_id="_")

    assert set(redis.keys) == {
        f"metadata_refresh:mainnet:{TOKEN}",
        "metadata_refresh:mainnet:<9391,0>-",
    }
    assert all(ex == 300 for ex in redis.keys.values())


async def test_an_unknown_token_is_not_found_and_not_claimed(tokens, queued):
    redis = FakeRedis()
    with pytest.raises(HTTPException) as refused:
        await _ask(tokens, redis, index=1)

    assert refused.value.status_code == 404
    assert redis.keys == {}
    assert queued == []


async def test_no_redis_means_no_refresh(tokens, queued):
    for redis in (None, FakeRedis(broken=True)):
        with pytest.raises(HTTPException) as refused:
            await _ask(tokens, redis)
        assert refused.value.status_code == 503
    assert queued == []


async def test_a_failed_send_gives_the_claim_back(tokens, monkeypatch):
    async def broken(token_address):
        raise ConnectionError("broker down")

    monkeypatch.setattr(token_v2, "queue_metadata_refresh", broken)
    redis = FakeRedis()

    with pytest.raises(HTTPException) as refused:
        await _ask(tokens, redis)

    assert refused.value.status_code == 503
    assert redis.keys == {}


async def test_only_mainnet_fetches_metadata(tokens, queued):
    redis = FakeRedis()
    for net in ("testnet", "devnet", "moon"):
        with pytest.raises(HTTPException) as refused:
            await _ask(tokens, redis, net=net)
        assert refused.value.status_code == 422
    assert redis.keys == {}
    assert queued == []


def test_the_task_goes_to_the_metadata_workers_queue(monkeypatch):
    """Same task, kwargs and queue the recurring job sends and ms_metadata reads."""
    calls = []

    class Producer:
        def send_task(self, name, **kwargs):
            calls.append((name, kwargs))

    monkeypatch.setattr(celery_producer, "celery_producer", lambda: Producer())

    asyncio.run(token_v2.queue_metadata_refresh(TOKEN))

    assert calls == [
        (
            "process_block",
            {
                "kwargs": {"processor": "metadata", "payload": {"token_address": TOKEN}},
                "queue": "mainnet:queue:metadata",
            },
        )
    ]
