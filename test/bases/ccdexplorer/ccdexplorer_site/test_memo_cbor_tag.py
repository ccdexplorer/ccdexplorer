"""A memo wrapped in CBOR tag 24 reads as its text, not as a Python repr.

Transaction 9d4d19e9...b33f2 carries a memo that cbor2 decodes to
CBORTag(24, b'xFx402r:...'). Tag 24 means "the bytes are another CBOR item";
decoding that item gives the text the sender meant, and the page printed the
repr of the wrapper instead.
"""

import cbor2
import pytest

from ccdexplorer.ccdexplorer_site.app.utils import decode_memo, memo_for_display

RECEIPT = "x402r:2bc7733d9d6d8029a1f946d600a751bbf45ac96af5b93517f4cc6d41573c9a61"


def _wrapped(text: str) -> str:
    return cbor2.dumps(cbor2.CBORTag(24, cbor2.dumps(text))).hex()


def test_a_tag_24_memo_decodes_to_the_text_inside():
    assert decode_memo(_wrapped(RECEIPT)) == RECEIPT


def test_the_transaction_page_prints_the_text_not_the_wrapper():
    shown = memo_for_display(_wrapped(RECEIPT))

    assert "CBORTag" not in shown
    assert shown.endswith(f">x402r</a>:{RECEIPT.removeprefix('x402r:')}")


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


# --- the x402 receipt links to the article that explains it ------------------

ARTICLE = "https://www.concordium.com/article/x402-explained-agentic-payments-identity"
HASH = RECEIPT.removeprefix("x402r:")


def test_an_x402_receipt_links_its_prefix_to_the_explainer():
    shown = memo_for_display(_wrapped(RECEIPT))

    assert shown.startswith(f'Memo: <a href="{ARTICLE}"')
    assert 'rel="noopener' in shown
    # the hash is the sender's reference, shown as text and not linked
    assert shown.endswith(f">x402r</a>:{HASH}")


@pytest.mark.parametrize(
    "memo_text",
    [
        "x402r:" + HASH[:-1],  # a hash one character short
        "x402r:" + HASH + "0",  # one character long
        "x402r:" + HASH.upper(),  # not the lower-case hex the receipts use
        "x402r: " + HASH,
        "see x402r:" + HASH,  # not the whole memo
        "x402:" + HASH,  # another prefix
        "hello",
    ],
)
def test_anything_that_is_not_exactly_a_receipt_is_not_linked(memo_text):
    shown = memo_for_display(_wrapped(memo_text))

    assert "<a " not in shown
    assert shown == f"Memo: {memo_text}"


def test_a_hostile_memo_cannot_bring_its_own_link():
    memo_text = 'x402r:" onmouseover="alert(1)"><a href="javascript:alert(1)">' + HASH
    shown = memo_for_display(_wrapped(memo_text))

    assert "<a " not in shown
    assert "<" not in shown.removeprefix("Memo: ")


def test_the_link_is_not_in_what_the_decoder_returns():
    """decode_memo feeds the csv export, where markup would be corruption."""
    assert decode_memo(_wrapped(RECEIPT)) == RECEIPT
