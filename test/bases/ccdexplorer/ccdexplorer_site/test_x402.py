"""x402 payments, refunds and Trust Index anchors, marked as such.

Fizzl runs an x402 facilitator on mainnet. Its payments carry a receipt in
the memo -- bare (`x402r:<64 hex>`) or, since 2026-12-06, as the `receipt`
field of a small JSON object -- and refunds carry `x402refund:<64 hex>`. Its
daily Trust Index is a RegisterData sent from Fizzl's anchor account: at
first raw bytes starting "FZTI", now a CBOR text string of JSON keyed "FZTI".
From 2026-12-17 a daily delivery anchor follows in the same shape, keyed "FZDL".

The payment and refund badges key on the memo alone, because x402 is a
protocol and other facilitators may use it. Two things are Fizzl's only:
the anchor (anyone can register "FZTI", so only the anchor account counts),
and the link to checkout.fizzl.eu, which knows only the transactions Fizzl
sponsored and 404s on the rest.
"""

from pathlib import Path
from types import SimpleNamespace

import cbor2
import jinja2

from ccdexplorer.ccdexplorer_site.app.utils import (
    create_dict_for_tabulator_display,
    memo_for_display,
    tx_type_translator,
    x402_for_tx,
)
from ccdexplorer.grpc_client.CCD_Types import CCD_BlockItemSummary

TEMPLATES = Path(__file__).parents[4] / "projects" / "ccdexplorer_site" / "templates"

FIZZL_SPONSOR = "4HxSuKYFJw4wZaDFt3buyTTX7kogz3SxWTnXwvBDAHbq9poqQJ"
FIZZL_ANCHOR = "3t4YnWTTYwqLNQHcrYvE5bQWtgkfx8gMNwwm1dRbi61ofFURpp"
BUYING_AGENT = "3h7BKArA3F2ywwqaPTjifcbjNB7KijVyBJpQtLdMTLrqE1yq1G"
SELLER = "45R4vB9JnXDUkYVNBrQE8yyg6o2qH32g7fX5N7i9yWxHxnFP7J"
FIZZL_PAY = "3h5FxEBUs4x14GbB7MJDyQ1An12Lr7d74EkqAGsnUmpkh2vcaG"
SOMEONE_ELSE = "3nPKXVTVakSGVqRedscqXeFeExnXj75oUW7SjoHuNqo7mC2QZi"

HASH = "659532d73e9c841712b3ddd137bb3d08943449c10835de5b701c3294e7641c0b"
RECEIPT = "x402r:160e4324e383d3feacbfba4a70cf118f2232bb1400f303c56970df3c61ba3cc3"
REFUND = "x402refund:24063b16f662ba67a992e4b6476322e0101db7b74a4ce13b576f562a32059feb"
CHECKOUT = f"https://checkout.fizzl.eu/transactions/{HASH}"

# Trust Index anchor 3d1ab689...9760, as it is on chain.
FZTI_DATA = (
    "465a544901013528f79e50c237ee6824fe1ee3ebe97ea27b23a3a9841ce1728056ab42d4226091994b00022021"
)

# Trust Index anchor c199e955...abdb (2026-12-14): since FZTI version 3 the
# payload is a CBOR text string holding JSON, not raw bytes starting "FZTI".
FZTI_V3_DATA = (
    "78b27b22465a5449223a332c22696e646578223a227834303220547275737420496e646578222c22646179223a22"
    "323032362d31322d3134222c227265636f726473223a3132373232352c22726f6f74223a2239336261656532336537"
    "666265663031663834636432376533376133616564613630643330333165383230646436663833376561326166663133"
    "636339633862222c22766572696679223a2266697a7a6c2e65752f636f6e636f726469756d227d"
)


def _anchor_json(**fields) -> str:
    """A RegisterData payload as Fizzl writes one: one CBOR text string of JSON."""
    import json

    return cbor2.dumps(json.dumps(fields, separators=(",", ":"))).hex()


# The daily delivery anchor, live from 2026-12-17, in the same shape.
FZDL_DATA = _anchor_json(
    FZDL=1,
    index="Fizzl deliveries",
    day="2026-12-17",
    records=3,
    root="ab" * 32,
    verify="fizzl.eu/concordium",
)


def _memo(text: str) -> str:
    """A memo as Fizzl writes one: CBOR text inside CBOR tag 24."""
    return cbor2.dumps(cbor2.CBORTag(24, cbor2.dumps(text))).hex()


def _json_memo(**fields) -> str:
    import json

    return _memo(json.dumps(fields))


def _transfer(
    memo: str | None,
    sponsor: str | None = FIZZL_SPONSOR,
    hash_=HASH,
    receiver: str = SELLER,
    slot_time: str | None = None,
):
    effects = {"account_transfer": {"amount": 1000, "receiver": receiver}}
    if memo is not None:
        effects["account_transfer"]["memo"] = memo
    at = {"cost": 0, "sender": BUYING_AGENT, "outcome": "success", "effects": effects}
    if sponsor:
        at["sponsor"] = {"cost": 4782885, "sponsor": sponsor}
    block_info = {"height": 1, "hash": HASH, "slot_time": slot_time} if slot_time else None
    return CCD_BlockItemSummary(
        hash=hash_,
        type={"type": "account_transaction", "contents": "account_transfer"},
        account_transaction=at,
        block_info=block_info,
    )


def _plt_transfer(memo: str, receiver: str = SELLER, slot_time: str | None = None):
    return CCD_BlockItemSummary(
        hash=HASH,
        block_info={"height": 1, "hash": HASH, "slot_time": slot_time} if slot_time else None,
        type={"type": "account_transaction", "contents": "token_update_effect"},
        account_transaction={
            "cost": 0,
            "sender": BUYING_AGENT,
            "outcome": "success",
            "sponsor": {"cost": 1, "sponsor": FIZZL_SPONSOR},
            "effects": {
                "token_update_effect": {
                    "events": [
                        {
                            "token_id": "EURR",
                            "transfer_event": {
                                "from": {"account": BUYING_AGENT},
                                "to": {"account": receiver},
                                "amount": {"value": "100", "decimals": 2},
                                "memo": memo,
                            },
                        }
                    ]
                }
            },
        },
    )


def _register_data(sender: str, data: str = FZTI_DATA):
    return CCD_BlockItemSummary(
        hash=HASH,
        type={"type": "account_transaction", "contents": "data_registered"},
        account_transaction={
            "cost": 3408975,
            "sender": sender,
            "outcome": "success",
            "effects": {"data_registered": data},
        },
    )


# --- what a transaction is ------------------------------------------------


def test_a_bare_receipt_is_an_x402_payment():
    x = x402_for_tx(_transfer(_memo(RECEIPT)))

    assert x.kind == "payment"
    assert x.label == "x402 payment"


def test_a_receipt_inside_a_json_memo_is_an_x402_payment():
    memo = _json_memo(**{"Fizzl Pay": "x402 payment", "fee": "paid by Fizzl", "receipt": RECEIPT})

    assert x402_for_tx(_transfer(memo)).kind == "payment"


def test_a_bare_refund_receipt_is_an_x402_refund():
    x = x402_for_tx(_transfer(_memo(REFUND)))

    assert x.kind == "refund"
    assert x.label == "x402 refund"


def test_a_refund_inside_a_json_memo_is_an_x402_refund():
    memo = _json_memo(
        **{"Refund from Fizzl": "the paid call brought nothing back", "receipt": REFUND}
    )

    assert x402_for_tx(_transfer(memo)).kind == "refund"


def test_a_plt_transfer_with_a_receipt_is_an_x402_payment():
    """Fizzl's agents pay in CCD or in PLTs; a PLT memo sits on the event."""
    assert x402_for_tx(_plt_transfer(_memo(RECEIPT))).kind == "payment"


def test_a_memo_that_only_mentions_x402r_is_not_a_payment():
    """All of it or none of it, as memo_for_display already decides."""
    assert x402_for_tx(_transfer(_memo(f"see {RECEIPT} for details"))) is None


def test_a_json_memo_whose_receipt_is_not_one_is_not_a_payment():
    assert x402_for_tx(_transfer(_json_memo(receipt="x402r:not-hex"))) is None


def test_a_transfer_without_a_memo_is_not_x402():
    assert x402_for_tx(_transfer(None)) is None


def test_an_fzti_registration_from_the_anchor_account_is_the_trust_index():
    x = x402_for_tx(_register_data(FIZZL_ANCHOR))

    assert x.kind == "anchor"
    assert x.label == "x402 Trust Index anchor"


def test_a_json_fzti_registration_from_the_anchor_account_is_the_trust_index():
    """How the Trust Index has been anchored since at least 2026-12-08."""
    x = x402_for_tx(_register_data(FIZZL_ANCHOR, FZTI_V3_DATA))

    assert x.kind == "anchor"


def test_a_json_fzti_registration_from_anyone_else_is_not():
    assert x402_for_tx(_register_data(SOMEONE_ELSE, FZTI_V3_DATA)) is None


def test_an_fzdl_registration_from_the_anchor_account_is_the_delivery_anchor():
    x = x402_for_tx(_register_data(FIZZL_ANCHOR, FZDL_DATA))

    assert x.kind == "delivery"
    assert x.label == "x402 delivery anchor"


def test_an_fzdl_registration_from_anyone_else_is_not():
    assert x402_for_tx(_register_data(SOMEONE_ELSE, FZDL_DATA)) is None


def test_other_json_from_the_anchor_account_is_not_an_anchor():
    assert x402_for_tx(_register_data(FIZZL_ANCHOR, _anchor_json(hello=1))) is None


def test_a_cbor_text_that_is_not_json_is_not_an_anchor():
    assert x402_for_tx(_register_data(FIZZL_ANCHOR, cbor2.dumps("FZTI").hex())) is None


def test_the_delivery_icon_differs_from_the_trust_index_icon():
    trust = x402_for_tx(_register_data(FIZZL_ANCHOR, FZTI_V3_DATA)).icon
    delivery = x402_for_tx(_register_data(FIZZL_ANCHOR, FZDL_DATA)).icon

    assert trust != delivery


def test_an_fzti_registration_from_anyone_else_is_not():
    """Anyone can register four bytes; the badge would be a forgery."""
    assert x402_for_tx(_register_data(SOMEONE_ELSE)) is None


def test_other_data_from_the_anchor_account_is_not_the_trust_index():
    assert x402_for_tx(_register_data(FIZZL_ANCHOR, data="deadbeef")) is None


def test_a_chain_update_is_not_x402():
    tx = CCD_BlockItemSummary(hash=HASH, type={"type": "update", "contents": "update"})

    assert x402_for_tx(tx) is None


# --- the link to Fizzl's checkout -------------------------------------------


def test_a_payment_fizzl_sponsored_links_to_fizzl_checkout():
    assert x402_for_tx(_transfer(_memo(RECEIPT))).checkout_url == CHECKOUT


def test_a_payment_someone_else_sponsored_has_no_link():
    """Fizzl's page knows only what Fizzl sponsored and 404s on the rest."""
    x = x402_for_tx(_transfer(_memo(RECEIPT), sponsor=SOMEONE_ELSE))

    assert x.kind == "payment"
    assert x.checkout_url is None


def test_an_unsponsored_payment_has_no_link():
    x = x402_for_tx(_transfer(_memo(RECEIPT), sponsor=None))

    assert x.kind == "payment"
    assert x.checkout_url is None


# --- the memo line on the transaction page -----------------------------------


def test_a_json_memo_shows_one_field_per_line():
    memo = _json_memo(**{"Fizzl Pay": "x402 payment", "fee": "paid by Fizzl", "receipt": RECEIPT})

    shown = memo_for_display(memo)

    assert "Fizzl Pay: x402 payment<br>" in shown
    assert "fee: paid by Fizzl<br>" in shown
    assert "{" not in shown


def test_a_receipt_inside_a_json_memo_is_marked_up_like_a_bare_one():
    shown = memo_for_display(_json_memo(receipt=RECEIPT))

    assert ">x402r</a>:" in shown


def test_the_receipt_links_to_fizzl_checkout_when_given_the_url():
    shown = memo_for_display(_memo(RECEIPT), checkout_url=CHECKOUT)

    assert f'href="{CHECKOUT}"' in shown
    assert RECEIPT.removeprefix("x402r:") in shown


def test_a_refund_receipt_links_to_fizzl_checkout_when_given_the_url():
    shown = memo_for_display(_json_memo(receipt=REFUND), checkout_url=CHECKOUT)

    assert f'href="{CHECKOUT}"' in shown


def test_without_the_url_the_receipt_is_not_a_checkout_link():
    shown = memo_for_display(_memo(RECEIPT))

    assert "checkout.fizzl.eu" not in shown


def test_json_memo_fields_are_escaped():
    """A memo is the sender's bytes, printed with |safe."""
    shown = memo_for_display(_json_memo(**{"<b>key</b>": "<script>x</script>"}))

    assert "<script>" not in shown
    assert "<b>" not in shown
    assert "&lt;script&gt;" in shown


def test_a_nested_json_memo_is_shown_as_text_as_before():
    shown = memo_for_display(_json_memo(outer={"inner": 1}))

    assert "<br>" not in shown
    assert "inner" in shown


# --- icons in listings --------------------------------------------------------


def test_the_type_icon_carries_an_x402_icon():
    x = x402_for_tx(_transfer(_memo(RECEIPT)))

    icon = tx_type_translator("account_transfer", "icon", None, x)

    assert 'title="x402 payment"' in icon
    assert "bi-receipt" in icon
    assert "bi-arrow-left-right" in icon


def test_the_type_icon_without_x402_is_unchanged():
    assert tx_type_translator("account_transfer", "icon", None, None) == tx_type_translator(
        "account_transfer", "icon"
    )


def test_a_listing_row_says_which_x402_kind_it_is():
    row = create_dict_for_tabulator_display(
        "mainnet",
        _classified(_transfer(_memo(REFUND))),
        "",
    )

    assert row["x402"] == "refund"


def test_a_listing_row_without_x402_says_so():
    row = create_dict_for_tabulator_display(
        "mainnet",
        _classified(_transfer(None)),
        "",
    )

    assert row["x402"] is None


def _classified(tx):
    """What the dressing room hands the row builder: the tx, and its amount."""
    return SimpleNamespace(
        transaction=tx.model_copy(update={"block_info": _block_info()}), amount=1000
    )


def _block_info():
    from ccdexplorer.grpc_client.CCD_Types import CCD_ShortBlockInfo
    import datetime as dt

    return CCD_ShortBlockInfo(
        height=1, hash="ab" * 32, slot_time=dt.datetime(2026, 12, 6, tzinfo=dt.UTC)
    )


# --- the badge on the transaction page ---------------------------------------


def _header(tx):
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(TEMPLATES), autoescape=True)
    env.filters["x402"] = x402_for_tx
    return env.get_template("tx/tx_header.html").render(tx=tx)


def test_the_header_shows_the_x402_badge_next_to_the_type():
    html = _header(_transfer(_memo(RECEIPT)))

    assert "Sponsored Account Transaction" in html
    assert "x402 payment" in html
    assert "badge" in html


def test_the_header_shows_the_trust_index_badge():
    assert "x402 Trust Index anchor" in _header(_register_data(FIZZL_ANCHOR))


def test_the_header_of_an_ordinary_transfer_has_no_badge():
    assert "x402" not in _header(_transfer(None))


def test_a_refund_icon_is_a_different_shape_from_a_payment_icon():
    """bi-receipt-cutoff is bi-receipt with a torn edge, which is invisible at
    listing size: a refund read as a payment until hovered."""
    import re

    def shape(kind):
        tx = _transfer(_memo(RECEIPT if kind == "payment" else REFUND))
        return re.search(r'class="bi (bi-[a-z-]+)"', x402_for_tx(tx).icon).group(1)

    payment, refund = shape("payment"), shape("refund")
    assert not refund.startswith(payment) and not payment.startswith(refund)


# --- the delivery proof, for Fizzl Pay payments from 2026-12-17 08:00 UTC ---

DELIVERY = f"https://checkout.fizzl.eu/delivery/{HASH}"
LIVE = "2026-12-17T08:00:00Z"


def test_a_fizzl_pay_payment_from_the_launch_links_to_its_delivery_proof():
    tx = _transfer(_memo(RECEIPT), receiver=FIZZL_PAY, slot_time=LIVE)

    assert x402_for_tx(tx).checkout_url == DELIVERY


def test_a_fizzl_pay_payment_before_the_launch_keeps_the_checkout_link():
    """Fizzl answers 404 for anything paid before the delivery proof went live."""
    tx = _transfer(_memo(RECEIPT), receiver=FIZZL_PAY, slot_time="2026-12-17T07:59:59Z")

    assert x402_for_tx(tx).checkout_url == CHECKOUT


def test_a_payment_to_another_seller_keeps_the_checkout_link():
    tx = _transfer(_memo(RECEIPT), receiver=SELLER, slot_time="2026-12-20T00:00:00Z")

    assert x402_for_tx(tx).checkout_url == CHECKOUT


def test_a_fizzl_pay_payment_without_a_block_time_keeps_the_checkout_link():
    assert x402_for_tx(_transfer(_memo(RECEIPT), receiver=FIZZL_PAY)).checkout_url == CHECKOUT


def test_a_plt_payment_to_fizzl_pay_links_to_its_delivery_proof():
    tx = _plt_transfer(_memo(RECEIPT), receiver=FIZZL_PAY, slot_time="2026-12-18T00:00:00Z")

    assert x402_for_tx(tx).checkout_url == DELIVERY


def test_a_fizzl_pay_payment_someone_else_sponsored_has_no_link():
    tx = _transfer(_memo(RECEIPT), sponsor=SOMEONE_ELSE, receiver=FIZZL_PAY, slot_time=LIVE)

    assert x402_for_tx(tx).checkout_url is None


def test_the_memo_links_the_receipt_to_the_delivery_proof():
    from ccdexplorer.ccdexplorer_site.app.utils import x402_checkout_url

    tx = _transfer(_memo(RECEIPT), receiver=FIZZL_PAY, slot_time=LIVE)

    assert DELIVERY in memo_for_display(_memo(RECEIPT), x402_checkout_url(tx))
