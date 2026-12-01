"""A memo wrapped in CBOR tag 24 reads as its text, not as a Python repr.

Transaction 9d4d19e9...b33f2 carries a memo that cbor2 decodes to
CBORTag(24, b'xFx402r:...'). Tag 24 means "the bytes are another CBOR item";
decoding that item gives the text the sender meant, and the page printed the
repr of the wrapper instead.
"""

import cbor2

from ccdexplorer.ccdexplorer_site.app.utils import decode_memo, memo_for_display

RECEIPT = "x402r:2bc7733d9d6d8029a1f946d600a751bbf45ac96af5b93517f4cc6d41573c9a61"


def _wrapped(text: str) -> str:
    return cbor2.dumps(cbor2.CBORTag(24, cbor2.dumps(text))).hex()


def test_a_tag_24_memo_decodes_to_the_text_inside():
    assert decode_memo(_wrapped(RECEIPT)) == RECEIPT


def test_the_transaction_page_prints_the_text_not_the_wrapper():
    assert memo_for_display(_wrapped(RECEIPT)) == f"Memo: {RECEIPT}"


def test_a_plain_text_memo_is_unchanged():
    assert decode_memo(cbor2.dumps("hello").hex()) == "hello"


def test_tag_24_around_bytes_that_are_not_cbor_is_left_as_it_was():
    # 0xff is a CBOR break with nothing to break: undecodable
    memo = cbor2.dumps(cbor2.CBORTag(24, b"\xff")).hex()

    assert decode_memo(memo) == cbor2.CBORTag(24, b"\xff")


def test_only_one_layer_is_unwrapped():
    inner = cbor2.dumps(cbor2.CBORTag(24, cbor2.dumps("deep")))
    memo = cbor2.dumps(cbor2.CBORTag(24, inner)).hex()

    assert decode_memo(memo) == cbor2.CBORTag(24, cbor2.dumps("deep"))


def test_a_cbor2_without_the_c_extension_still_unwraps(monkeypatch):
    """The pure-python cbor2 has no break_marker, and the site runs on it.

    The guard against a lone 0xff reached for cbor2.break_marker, raised
    AttributeError there, and decode_memo swallowed it and fell back to the
    ASCII tail -- so the live page read "XHxFx402r:..." instead of the text.
    The tests passed because the machine they ran on has the C extension.
    """
    monkeypatch.delattr(cbor2, "break_marker", raising=False)

    assert decode_memo(_wrapped(RECEIPT)) == RECEIPT
