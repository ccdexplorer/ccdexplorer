"""One event that cannot be processed no longer costs the rest of its block.

The block was one unit: an exception from parsing a single logged event, or
from reading the impacted addresses out of it, left the whole block
unstored, and a replay failed the same way. The values in an event are
chosen by whoever wrote the contract, so that was a way to take any block's
events, impacted addresses and token-accounting triggers away.

Now an event that fails to parse is stored as it came, unrecognised -- the
service already stores every event it cannot read -- and an event whose
impacted addresses cannot be read loses only its own. Failures of the node
or of Mongo still fail the block, so Celery retries it.

The helpers that read impacted addresses were also handed the block's
running list on every transaction, which made a block of n transactions
cost n**2 / 2 event reads (M11). Each event is now read once.
"""

import datetime as dt
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ccdexplorer.domain.generic import NET
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_AccountTransactionDetails,
    CCD_AccountTransactionEffects,
    CCD_BlockItemSummary,
    CCD_ShortBlockInfo,
    CCD_TransactionType,
)
from ccdexplorer.mongodb import Collections
from ccdexplorer.ms_events_and_impacts.subscriber import Subscriber
from ccdexplorer.ms_events_and_impacts.subscriber import logged_events as module

HEIGHT = 30_000_000


def _tx(events: list[str], index: int = 0) -> CCD_BlockItemSummary:
    return CCD_BlockItemSummary(
        index=index,
        energy_cost=0,
        hash=f"{index:02x}" * 32,
        type=CCD_TransactionType(type="account_transaction", contents="contract_update_issued"),
        block_info=CCD_ShortBlockInfo(
            hash="cd" * 32, height=HEIGHT, slot_time=dt.datetime(2026, 12, 6, tzinfo=dt.UTC)
        ),
        account_transaction=CCD_AccountTransactionDetails(
            cost=0,
            sender="3" * 50,
            outcome="success",
            effects=CCD_AccountTransactionEffects(
                contract_update_issued={
                    "effects": [
                        {
                            "updated": {
                                "contract_version": 1,
                                "address": {"index": 1, "subindex": 0},
                                "instigator": {"account": "3" * 50},
                                "amount": 0,
                                "parameter": "00",
                                "receive_name": "five-stars-transaction.access",
                                "events": events,
                            }
                        }
                    ]
                }
            ),
        ),
    )


def _recognizer(bad: set[str], how=ValueError):
    def recognize_event(self, event, standards, contract_name):
        if event in bad:
            raise how(f"cannot parse {event}")
        return 255, None, None, None

    return recognize_event


@pytest.fixture
def writer(monkeypatch):
    sub = object.__new__(Subscriber)
    sub.grpc_client = None
    sub.devnet = defaultdict(MagicMock)
    sub.net = NET.DEVNET
    sub.cis5_keys_cache = None
    monkeypatch.setattr(Subscriber, "find_cis_standards_support", lambda *a: [])
    return sub


# --- parsing ---------------------------------------------------------------


@pytest.mark.parametrize("how", [ValueError, OverflowError, IndexError, KeyError])
def test_an_event_that_fails_to_parse_is_stored_unrecognised(writer, monkeypatch, how):
    monkeypatch.setattr(module.CIS, "recognize_event", _recognizer({"bad0"}, how))

    got = writer.process_new_logged_events_from_tx(NET.DEVNET, _tx(["aa", "bad0", "bb"]))

    stored = {d["event_info"]["logged_event"]: d for d in got.for_collection}
    assert sorted(stored) == ["aa", "bad0", "bb"]
    assert "recognized_event" not in stored["bad0"]
    assert len(got.for_ia) == 3


def test_an_event_whose_document_cannot_be_formed_is_stored_unrecognised(writer, monkeypatch):
    class Unshapely:
        def model_dump(self):
            raise ValueError("a field no model can hold")

    def recognize_event(self, event, standards, contract_name):
        return (255, Unshapely(), "mint", None) if event == "bad0" else (255, None, None, None)

    monkeypatch.setattr(module.CIS, "recognize_event", recognize_event)

    got = writer.process_new_logged_events_from_tx(NET.DEVNET, _tx(["aa", "bad0"]))

    stored = {d["event_info"]["logged_event"]: d for d in got.for_collection}
    assert sorted(stored) == ["aa", "bad0"]
    assert "recognized_event" not in stored["bad0"]


def test_a_failed_parse_is_reported(writer, monkeypatch):
    reported = []
    monkeypatch.setattr(module.CIS, "recognize_event", _recognizer({"bad0"}))
    monkeypatch.setattr(module.sentry_sdk, "capture_exception", reported.append)

    writer.process_new_logged_events_from_tx(NET.DEVNET, _tx(["aa", "bad0"]))

    assert len(reported) == 1 and isinstance(reported[0], ValueError)


# --- the block ---------------------------------------------------------------


class _Node:
    def __init__(self, txs):
        self.txs = txs

    def get_block_info(self, height, net):
        fields = {"height": height, "hash": "cd" * 32, "slot_time": dt.datetime.now(dt.UTC)}
        return SimpleNamespace(model_dump=lambda: fields)

    def get_block_transaction_events(self, height, net):
        return SimpleNamespace(transaction_summaries=self.txs)


def _impacted_by(events):
    return [
        module.MongoTokensImpactedAddress(
            _id=f"{le.event_info.logged_event}-ia",
            tx_hash=le.tx_info.tx_hash,
            impacted_address="3" * 50,
            impacted_address_canonical="3" * 29,
            event_type="x",
            contract="<1,0>",
            block_height=HEIGHT,
            date="2026-12-06",
        )
        for le in events
    ]


@pytest.fixture
def block(writer, monkeypatch):
    calls = []

    def impacted(self, events):
        calls.append(len(events))
        if any(le.event_info.logged_event.startswith("bad") for le in events):
            raise AttributeError("'NoneType' object has no attribute 'public_key'")
        return _impacted_by(events)

    async def no_redis(self, logged_events):
        pass

    monkeypatch.setattr(module.CIS, "recognize_event", _recognizer(set()))
    monkeypatch.setattr(Subscriber, "get_impacted_addresses_from_logged_events", impacted)
    monkeypatch.setattr(
        Subscriber, "get_cis5_keys_and_contracts_from_logged_events", lambda s, e: []
    )
    monkeypatch.setattr(Subscriber, "get_new_cis5_keys_from_logged_events", lambda s, e, k: {})
    monkeypatch.setattr(Subscriber, "send_logged_events_to_redis", no_redis)
    quiet = SimpleNamespace(capture_exception=lambda e: None)
    monkeypatch.setattr(module, "sentry_sdk", quiet, raising=False)
    return SimpleNamespace(writer=writer, calls=calls)


def _written_ids(writer, collection):
    ids = []
    for call in writer.devnet[collection].bulk_write.call_args_list:
        ids.extend(op._filter["_id"] for op in call.args[0])
    return ids


async def test_an_event_whose_addresses_cannot_be_read_loses_only_its_own(block):
    block.writer.grpc_client = _Node([_tx(["aa", "bad0"], 0), _tx(["bb"], 1)])

    await block.writer.process_new_logged_events_from_block(NET.DEVNET, HEIGHT, "cd" * 32)

    events = _written_ids(block.writer, Collections.tokens_logged_events_v2)
    impacted = _written_ids(block.writer, Collections.impacted_addresses)
    assert len(events) == 3
    assert "aa-ia" in impacted and "bb-ia" in impacted
    assert "bad0-ia" not in impacted


async def test_each_event_is_read_for_addresses_once(block):
    txs = [_tx([f"{i:02x}"], i) for i in range(30)]
    block.writer.grpc_client = _Node(txs)

    await block.writer.process_new_logged_events_from_block(NET.DEVNET, HEIGHT, "cd" * 32)

    assert sum(block.calls) == 30


async def test_a_mongo_failure_reading_addresses_still_fails_the_block(block, monkeypatch):
    from pymongo.errors import AutoReconnect

    def mongo_down(self, events):
        raise AutoReconnect("primary stepped down")

    monkeypatch.setattr(Subscriber, "get_cis5_keys_and_contracts_from_logged_events", mongo_down)
    block.writer.grpc_client = _Node([_tx(["aa"], 0)])

    with pytest.raises(AutoReconnect):
        await block.writer.process_new_logged_events_from_block(NET.DEVNET, HEIGHT, "cd" * 32)


async def test_a_node_failure_still_fails_the_block(block):
    class Down(_Node):
        def get_block_transaction_events(self, height, net):
            raise ConnectionError("node down")

    block.writer.grpc_client = Down([])

    with pytest.raises(ConnectionError):
        await block.writer.process_new_logged_events_from_block(NET.DEVNET, HEIGHT, "cd" * 32)
