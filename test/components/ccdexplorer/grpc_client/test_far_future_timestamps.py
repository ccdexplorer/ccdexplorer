"""A timestamp past year 9999 is the latest day we can hold, not a lost block.

A release time in TransferWithSchedule is a u64 of milliseconds the sender
chooses. The converter handed it to datetime.fromtimestamp, which raises for
anything past year 9999 -- and the exception failed the whole block: heartbeat
skipped it, and the bot waited on it for ever. Such a time is now held as
9999-12-31, which every model and every Mongo date can take. Not the very
last microsecond of 9999: showing it in a timezone east of UTC would then
overflow, so a day is left for that.
"""

import datetime as dt

import bson
import pytest

from ccdexplorer.grpc_client.queries._GetBlockTransactionEvents import Mixin
from ccdexplorer.grpc_client.queries._SharedConverters import LATEST_DATETIME
from ccdexplorer.grpc_client.kernel_pb2 import AccountAddress
from ccdexplorer.grpc_client.types_pb2 import (
    AccountTransactionEffects,
    Amount,
    NewRelease,
    Timestamp,
)

UTC = dt.timezone.utc


def _converter():
    return object.__new__(Mixin)


@pytest.mark.parametrize(
    "ms",
    [2**62, 2**64 - 1, 253_402_300_800_000],
    ids=["audit-2^62", "u64-max", "first-ms-of-year-10000"],
)
def test_a_timestamp_past_year_9999_is_held_as_the_latest_day(ms):
    assert _converter().convertType(Timestamp(value=ms)) == LATEST_DATETIME


def test_the_latest_day_is_9999_12_31_utc():
    assert LATEST_DATETIME == dt.datetime(9999, 12, 31, tzinfo=UTC)


def test_the_latest_day_survives_every_timezone_and_mongo():
    east = dt.timezone(dt.timedelta(hours=14))
    west = dt.timezone(dt.timedelta(hours=-12))

    LATEST_DATETIME.astimezone(east)
    LATEST_DATETIME.astimezone(west)
    bson.decode(bson.encode({"t": LATEST_DATETIME}))


def test_an_ordinary_timestamp_is_unchanged():
    ms = 1_765_000_000_123

    assert _converter().convertType(Timestamp(value=ms)) == dt.datetime.fromtimestamp(
        ms / 1_000, tz=UTC
    )


def test_the_last_moment_of_9999_still_converts_exactly():
    ms = 253_402_300_799_000  # 9999-12-31T23:59:59Z

    assert _converter().convertType(Timestamp(value=ms)) == dt.datetime(
        9999, 12, 31, 23, 59, 59, tzinfo=UTC
    )


def test_an_unset_timestamp_is_still_none():
    assert _converter().convertType(Timestamp(value=0)) is None


def test_a_schedule_with_a_far_future_release_converts():
    """The audit's transfer: one release at 2**62 ms, beside an ordinary one."""
    effect = AccountTransactionEffects.TransferredWithSchedule(
        receiver=AccountAddress(value=bytes(32)),
        amount=[
            NewRelease(timestamp=Timestamp(value=1_765_000_000_000), amount=Amount(value=5)),
            NewRelease(timestamp=Timestamp(value=2**62), amount=Amount(value=7)),
        ],
    )

    converted = _converter().convertEffectAccountTransferWithSchedule(effect)

    assert [r.timestamp for r in converted.amount][1] == LATEST_DATETIME
    assert [r.amount for r in converted.amount] == [5, 7]
