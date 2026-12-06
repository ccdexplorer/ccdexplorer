"""A logged event carrying a u64 no longer drops every event of its block.

The CIS parsers read several u64 fields into Python ints: the 5TARS access
timestamp, the CIS-8004 contract index and subindex. formulate_logged_event
stringified only token_amount and ccd_amount, so a value past 2**63 - 1 made
the block's one bulk_write raise OverflowError while encoding -- nothing for
the block was stored, and the replay failed the same way. The 5TARS parser
is chosen by contract name alone, so anyone could do this to any block.

Every document this writer upserts now goes through bson_safe.
"""

import bson
from pydantic import BaseModel

from ccdexplorer.domain.cis import fiveStarsRegisterAccessEvent
from ccdexplorer.ms_events_and_impacts.subscriber import Subscriber

U64_MAX = 2**64 - 1


def _writer():
    return object.__new__(Subscriber)


def _event_doc():
    """Shaped as formulate_logged_event shapes one, with the attacker's timestamp."""
    recognized = fiveStarsRegisterAccessEvent(tag=0, public_key="ab" * 32, timestamp=U64_MAX)
    return {
        "_id": "100-<1,0>-0-0",
        "event_info": {"contract": "<1,0>", "logged_event": "00", "standard": "5TARS"},
        "tx_info": {"date": "2026-12-06", "tx_hash": "aa", "tx_index": 0, "block_height": 100},
        "recognized_event": recognized.model_dump(),
    }


def test_a_u64_timestamp_in_a_logged_event_can_be_stored():
    (operation,) = _writer().create_upsert_from([_event_doc()])

    encoded = bson.decode(bson.encode(operation._doc))

    assert encoded["recognized_event"]["timestamp"] == str(U64_MAX)


def test_the_other_events_of_the_block_are_stored_with_it():
    ordinary = _event_doc() | {"_id": "100-<2,0>-0-0", "recognized_event": {"tag": 255}}

    operations = _writer().create_upsert_from([ordinary, _event_doc()])

    for operation in operations:
        bson.encode(operation._doc)


def test_models_and_cis5_upserts_are_made_safe_too():
    class Impacted(BaseModel):
        id: str
        amount: int

    writer = _writer()
    from_models = writer.create_upsert_from([Impacted(id="a", amount=U64_MAX)])
    with_actions = writer.create_upsert_from(
        [{"_id": "b", "action_type": "replace", "amount": U64_MAX}], use_action_indicator=True
    )
    from_dict = writer.create_upsert_from_dict({"c": {"amount": U64_MAX}})

    for operation in from_models + with_actions + from_dict:
        assert bson.decode(bson.encode(operation._doc))["amount"] == str(U64_MAX)


def test_ordinary_ints_are_still_ints():
    (operation,) = _writer().create_upsert_from([_event_doc()])

    assert operation._doc["tx_info"]["block_height"] == 100
    assert operation._doc["recognized_event"]["tag"] == 0
