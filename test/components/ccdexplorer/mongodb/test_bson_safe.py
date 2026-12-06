"""bson_safe: a document Mongo can store, whatever ints it holds.

BSON has no integer wider than 64 bits, signed. A u64 straight off the chain
-- a timestamp, a contract index -- can be larger, and pymongo then raises
OverflowError while encoding, failing the whole bulk_write it is part of.
"""

import bson
import pytest

from ccdexplorer.mongodb import bson_safe

INT64_MAX = 2**63 - 1
INT64_MIN = -(2**63)


@pytest.mark.parametrize(
    "value",
    [2**64 - 1, INT64_MAX + 1, INT64_MIN - 1, 2**200],
    ids=["u64-max", "just-over", "just-under", "huge"],
)
def test_an_int_bson_cannot_hold_becomes_its_decimal_text(value):
    assert bson_safe({"v": value}) == {"v": str(value)}


@pytest.mark.parametrize("value", [0, 1, -1, INT64_MAX, INT64_MIN, True, False])
def test_an_int_bson_can_hold_is_left_alone(value):
    safe = bson_safe({"v": value})
    assert safe == {"v": value}
    assert type(safe["v"]) is type(value)


def test_it_reaches_into_nested_documents_and_lists():
    doc = {
        "_id": "x",
        "recognized_event": {"tag": 0, "timestamp": 2**64 - 1},
        "list": [1, 2**64, {"deeper": [2**70]}],
        "tuple": (2**64,),
        "text": "keep",
        "none": None,
        "float": 1.5,
    }

    safe = bson_safe(doc)

    assert safe["recognized_event"] == {"tag": 0, "timestamp": str(2**64 - 1)}
    assert safe["list"] == [1, str(2**64), {"deeper": [str(2**70)]}]
    assert safe["tuple"] == [str(2**64)]
    assert (safe["text"], safe["none"], safe["float"]) == ("keep", None, 1.5)
    bson.encode(safe)  # the point of it all


def test_the_original_is_not_changed():
    doc = {"inner": {"v": 2**64}}

    bson_safe(doc)

    assert doc == {"inner": {"v": 2**64}}


def test_the_unsafe_document_really_does_fail_to_encode():
    """Guards the guard: if pymongo ever widened this, the helper is moot."""
    with pytest.raises(OverflowError):
        bson.encode({"v": 2**64 - 1})
