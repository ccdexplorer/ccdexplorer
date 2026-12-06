"""Heartbeat's progress pointer only passes blocks that are actually stored.

Three jobs share the work: one fetches finalized blocks after the pointer,
one turns them into queued writes, one flushes the queue to Mongo. The
pointer was written by the middle one, as soon as a batch was queued, and
the flush emptied the queue before writing it and dropped the batch if the
write failed. A Mongo error at the wrong moment, or a restart between the two
jobs, left the pointer past blocks that were never stored.

And a block that raised while being processed -- a node hiccup fetching its
special events, a Mongo blip looking up its payday -- was recorded in a
`block_failure_<height>` helper and passed over at once. Nothing retried it.

Now:
* the pointer is written by the flush, after the write succeeded, and only
  for blocks of the main run (a special-purpose block can be anywhere);
* a failed flush keeps its writes and tries again, alerting once a minute
  at most rather than on every half-second cycle;
* a block that raises holds everything back: it is retried, ahead of the
  blocks after it, until it goes through, and the pointer never passes it.
  The first failure is recorded and sent to the admin chat. A block that
  cannot be stored is something to fix, not something to step over.
"""

import datetime as dt
from types import SimpleNamespace

import mongomock
import pytest
from ccdexplorer.env import HEARTBEAT_PROGRESS_DOCUMENT_ID
from ccdexplorer.grpc_client.CCD_Types import CCD_BlockInfo
from ccdexplorer.heartbeat.heartbeat_sub import Heartbeat, block_loop
from ccdexplorer.heartbeat.heartbeat_sub.utils import Queue
from ccdexplorer.mongodb import Collections

START = 100


def _block(height: int) -> CCD_BlockInfo:
    return CCD_BlockInfo(
        hash=f"{height:064x}",
        height=height,
        last_finalized_block="00" * 32,
        parent_block=f"{height - 1:064x}",
        # Midday, away from the end-of-day lookout's window.
        slot_time=dt.datetime(2026, 12, 6, 12, 0, height % 60, tzinfo=dt.UTC),
        arrive_time=dt.datetime(2026, 12, 6, 12, 0, height % 60, tzinfo=dt.UTC),
        receive_time=dt.datetime(2026, 12, 6, 12, 0, height % 60, tzinfo=dt.UTC),
        era_block_height=height,
        finalized=True,
        genesis_index=0,
        transaction_count=0,
        transactions_energy_cost=0,
        transactions_size=0,
    )


class _Node:
    def __init__(self, tip: int):
        self.tip = tip
        self.special_events_fail: dict[int, int] = {}
        self.special_events_asked: list[int] = []

    def get_finalized_block_at_height(self, height, net):
        return _block(height) if height <= self.tip else None

    def get_block_special_events(self, block_hash, net):
        height = int(block_hash, 16)
        self.special_events_asked.append(height)
        if self.special_events_fail.get(height, 0) > 0:
            self.special_events_fail[height] -= 1
            raise ConnectionError("node hiccup")
        return []


class _Connection:
    def __init__(self):
        self.fail_next = 0
        self.written: list = []

    def bulk_write(self, ops):
        if self.fail_next:
            self.fail_next -= 1
            raise ConnectionError("primary stepped down")
        self.written.extend(ops)
        return SimpleNamespace(upserted_count=len(ops), matched_count=0, modified_count=0)


@pytest.fixture
def hb():
    client = mongomock.MongoClient()
    db = {c: client["concordium_devnet"][c.value] for c in Collections}
    db[Collections.helpers].insert_one({"_id": HEARTBEAT_PROGRESS_DOCUMENT_ID, "height": START})
    alerts: list[str] = []

    beat = Heartbeat(
        grpcclient=_Node(tip=START + 3),  # type: ignore[arg-type]
        tooter=SimpleNamespace(relay=lambda **k: alerts.append(k["body"])),  # type: ignore[arg-type]
        mongodb=SimpleNamespace(  # type: ignore[arg-type]
            utilities={}, mainnet={}, testnet={}, devnet=db, connection=_Connection()
        ),
        motormongo=SimpleNamespace(mainnet={}, testnet={}, devnet={}),  # type: ignore[arg-type]
        net="devnet",
    )
    beat.alerts = alerts
    yield beat
    beat._grpc_executor.shutdown()


def _pointer(beat) -> int:
    return beat.db[Collections.helpers].find_one({"_id": HEARTBEAT_PROGRESS_DOCUMENT_ID})["height"]


def _stored_heights(beat) -> list[int]:
    return [op._doc["height"] for op in beat.mongodb.connection.written if "height" in op._doc]


async def _cycle(beat):
    await beat.get_finalized_blocks()
    await beat.process_blocks()
    await beat.send_to_mongo()


async def test_the_pointer_waits_for_the_flush(hb):
    await hb.get_finalized_blocks()
    await hb.process_blocks()

    assert _pointer(hb) == START

    await hb.send_to_mongo()

    assert _pointer(hb) == START + 3
    assert _stored_heights(hb) == [START + 1, START + 2, START + 3]


async def test_a_failed_flush_keeps_its_writes_and_the_pointer(hb):
    hb.mongodb.connection.fail_next = 1
    await hb.get_finalized_blocks()
    await hb.process_blocks()

    await hb.send_to_mongo()

    assert _pointer(hb) == START
    assert len(hb.queues[Queue.blocks]) == 3

    await hb.send_to_mongo()

    assert _pointer(hb) == START + 3
    assert _stored_heights(hb) == [START + 1, START + 2, START + 3]


async def test_a_failing_flush_alerts_once_not_every_cycle(hb):
    hb.mongodb.connection.fail_next = 10
    await hb.get_finalized_blocks()
    await hb.process_blocks()

    for _ in range(10):
        await hb.send_to_mongo()

    assert len(hb.alerts) == 1


async def test_blocks_waiting_for_the_flush_are_not_fetched_again(hb):
    await hb.get_finalized_blocks()
    await hb.process_blocks()
    hb.grpc_client.tip = START + 5

    await hb.get_finalized_blocks()

    assert [b.height for b in hb.finalized_block_infos_to_process] == [START + 4, START + 5]


async def test_a_failing_block_is_retried_before_the_blocks_after_it(hb, monkeypatch):
    monkeypatch.setattr(block_loop, "BLOCK_RETRY_INTERVAL_SECONDS", 0)
    hb.grpc_client.special_events_fail[START + 2] = 2

    for _ in range(4):
        await _cycle(hb)

    assert _stored_heights(hb)[-2:] == [START + 2, START + 3]
    assert hb.db[Collections.helpers].find_one({"_id": f"block_failure_{START + 2}"}) is None
    assert _pointer(hb) == START + 3


async def test_until_it_succeeds_the_pointer_stays_below_it(hb, monkeypatch):
    monkeypatch.setattr(block_loop, "BLOCK_RETRY_INTERVAL_SECONDS", 0)
    hb.grpc_client.special_events_fail[START + 2] = 1000

    for _ in range(3):
        await _cycle(hb)

    assert _pointer(hb) == START + 1


class _Clock:
    """block_loop's clock, moved on by hand."""

    def __init__(self):
        self.now_ = dt.datetime(2026, 12, 6, 12, tzinfo=dt.UTC)

    def now(self, tz=None):
        return self.now_

    def advance(self, **delta):
        self.now_ += dt.timedelta(**delta)


@pytest.fixture
def clock(monkeypatch):
    fake = _Clock()
    monkeypatch.setattr(
        block_loop,
        "dt",
        SimpleNamespace(datetime=fake, timedelta=dt.timedelta, UTC=dt.UTC, timezone=dt.timezone),
    )
    return fake


async def _stuck_for_a_day(hb, clock):
    """Process and flush every hour for a day, past any retry interval.
    (Fetching stays out of it: its own watchdog restarts heartbeat after two
    minutes without progress, which is a restart, not a pass-over.)"""
    await hb.get_finalized_blocks()
    for _ in range(24):
        await hb.process_blocks()
        await hb.send_to_mongo()
        clock.advance(hours=1)


async def test_a_block_that_keeps_failing_holds_everything_back(hb, clock):
    hb.grpc_client.special_events_fail[START + 2] = 10**6

    await _stuck_for_a_day(hb, clock)

    assert _pointer(hb) == START + 1
    assert max(_stored_heights(hb)) == START + 1
    assert [b.height for b in hb.finalized_block_infos_to_process] == [START + 2, START + 3]
    assert hb.grpc_client.special_events_asked.count(START + 2) == 24


async def test_a_stuck_block_is_recorded_and_alerted_once(hb, clock):
    hb.grpc_client.special_events_fail[START + 2] = 10**6

    await _stuck_for_a_day(hb, clock)

    failure = hb.db[Collections.helpers].find_one({"_id": f"block_failure_{START + 2}"})
    assert failure and "node hiccup" in failure["Exception"]
    stuck = [alert for alert in hb.alerts if f"{START + 2:,.0f}" in alert]
    assert len(stuck) == 1


async def test_once_it_goes_through_the_rest_follow(hb, clock):
    hb.grpc_client.special_events_fail[START + 2] = 5

    await _stuck_for_a_day(hb, clock)

    assert _pointer(hb) == START + 3
    assert _stored_heights(hb)[-2:] == [START + 2, START + 3]
    assert hb.db[Collections.helpers].find_one({"_id": f"block_failure_{START + 2}"}) is None
    assert [a for a in hb.alerts if f"{START + 2:,.0f}" in a][-1].endswith("got past block 102.")


async def test_a_special_purpose_block_never_moves_the_pointer(hb):
    await hb.get_finalized_blocks()
    await hb.process_blocks()
    await hb.send_to_mongo()
    hb.special_purpose_block_infos_to_process.append(_block(START + 500))

    await hb.process_special_purpose_blocks()
    await hb.send_to_mongo()

    assert START + 500 in _stored_heights(hb)
    assert _pointer(hb) == START + 3


async def test_a_failing_block_waits_between_tries(hb):
    hb.grpc_client.special_events_fail[START + 2] = 1
    await _cycle(hb)
    asked = len(hb.grpc_client.special_events_asked)

    await _cycle(hb)

    assert len(hb.grpc_client.special_events_asked) == asked
    assert _pointer(hb) == START + 1  # not tried again yet, so not past it either


async def test_a_restart_while_stuck_does_not_alert_again(hb, clock):
    """The watchdog restarts heartbeat after two minutes without progress; the
    failure record from before the restart is what says it was already sent."""
    hb.grpc_client.special_events_fail[START + 2] = 10**6
    hb.db[Collections.helpers].insert_one(
        {"_id": f"block_failure_{START + 2}", "height": START + 2, "Exception": "earlier"}
    )

    await _stuck_for_a_day(hb, clock)

    assert not [alert for alert in hb.alerts if f"{START + 2:,.0f}" in alert]
    failure = hb.db[Collections.helpers].find_one({"_id": f"block_failure_{START + 2}"})
    assert "node hiccup" in failure["Exception"]
