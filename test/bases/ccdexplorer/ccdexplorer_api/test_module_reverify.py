"""The api's side of the module page's "Verify again" button.

It claims the attempt in Mongo and puts one verify_module task on the
module worker's queue for that net. The claim is what keeps an open button
from becoming a way to keep ccd-10 building: verified modules are refused,
and so is a second attempt within the hour.
"""

import datetime as dt
from types import SimpleNamespace

import mongomock
import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app import celery_producer
from ccdexplorer.ccdexplorer_api.app.routers.v2 import module_v2
from ccdexplorer.mongodb import Collections

REF = "ab" * 32


class Async:
    def __init__(self, collection):
        self.sync = collection

    async def find_one(self, *args, **kwargs):
        return self.sync.find_one(*args, **kwargs)

    async def find_one_and_update(self, *args, **kwargs):
        return self.sync.find_one_and_update(*args, **kwargs)


@pytest.fixture
def modules():
    return mongomock.MongoClient().concordium_testnet.modules


@pytest.fixture
def queued(monkeypatch):
    sent: list[tuple[str, str]] = []

    async def record(net: str, module_ref: str) -> None:
        sent.append((net, module_ref))

    monkeypatch.setattr(module_v2, "queue_module_verification", record)
    return sent


def _mongo(modules):
    return SimpleNamespace(testnet={Collections.modules: Async(modules)})


async def _ask(modules, net="testnet", ref=REF):
    return await module_v2.request_module_verification(
        request=None, net=net, module_ref=ref, mongomotor=_mongo(modules), api_key="k"
    )


def _failed(ago: dt.timedelta) -> dict:
    return {
        "_id": REF,
        "module_name": "tab_bureau",
        "verification": {
            "verified": False,
            "verification_status": "verified_failed",
            "verification_timestamp": dt.datetime.now(dt.UTC) - ago,
            "explanation": "No embedded build information found.",
        },
    }


@pytest.mark.asyncio
async def test_queues_one_task_for_a_failed_module(modules, queued):
    modules.insert_one(_failed(dt.timedelta(hours=2)))

    answer = await _ask(modules)

    assert queued == [("testnet", REF)]
    assert answer["queued"] is True


@pytest.mark.asyncio
async def test_marks_the_module_queued(modules, queued):
    modules.insert_one(_failed(dt.timedelta(hours=2)))

    await _ask(modules)

    verification = modules.find_one({"_id": REF})["verification"]
    assert verification["verification_status"] == "queued"
    assert verification["verified"] is False
    stamp = verification["verification_timestamp"].replace(tzinfo=dt.UTC)
    assert dt.datetime.now(dt.UTC) - stamp < dt.timedelta(minutes=1)


@pytest.mark.asyncio
async def test_a_second_click_within_the_hour_is_refused(modules, queued):
    modules.insert_one(_failed(dt.timedelta(hours=2)))
    await _ask(modules)

    with pytest.raises(HTTPException) as refused:
        await _ask(modules)

    assert refused.value.status_code == 429
    assert queued == [("testnet", REF)]


@pytest.mark.asyncio
async def test_a_verified_module_is_refused(modules, queued):
    modules.insert_one(
        {"_id": REF, "verification": {"verified": True, "verification_status": "verified_success"}}
    )

    with pytest.raises(HTTPException) as refused:
        await _ask(modules)

    assert refused.value.status_code == 409
    assert queued == []


@pytest.mark.asyncio
async def test_an_unknown_module_is_not_found(modules, queued):
    with pytest.raises(HTTPException) as refused:
        await _ask(modules)

    assert refused.value.status_code == 404
    assert queued == []


@pytest.mark.asyncio
async def test_only_the_three_nets(modules, queued):
    with pytest.raises(HTTPException) as refused:
        await _ask(modules, net="moon")

    assert refused.value.status_code == 422


def test_the_task_goes_to_the_module_workers_queue(monkeypatch):
    """Same task name and queue the ms_modules worker listens on."""
    calls = []

    class Producer:
        def send_task(self, name, **kwargs):
            calls.append((name, kwargs))

    monkeypatch.setattr(celery_producer, "celery_producer", lambda: Producer())
    import asyncio

    asyncio.run(module_v2.queue_module_verification("devnet", REF))

    assert calls == [
        ("verify_module", {"kwargs": {"module_ref": REF}, "queue": "devnet:queue:module_deployed"})
    ]
