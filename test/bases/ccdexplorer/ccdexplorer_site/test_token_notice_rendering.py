"""The notice banner on a token page, and the badge in the token list."""

from pathlib import Path
from types import SimpleNamespace

import jinja2

TEMPLATES = Path(__file__).parents[4] / "projects" / "ccdexplorer_site" / "templates"

NOTICE = {
    "net": "mainnet",
    "token_id": "VEUR",
    "label": "Discontinued",
    "text": "Exchange services for VEUR were fully discontinued on 22 May 2026.",
    "date": "2026-05-22",
    "source_name": "VNX Commodities AG",
    "source_url": "https://vnx.li/news/changes-in-exchange-activities.html",
}


def _render(name, **context):
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(TEMPLATES), autoescape=True)
    return env.get_template(name).render(**context)


def test_the_banner_shows_label_text_and_source():
    html = _render("tokens/token_notice.html", token_notice=NOTICE)

    assert "alert-warning" in html
    assert "Discontinued" in html
    assert NOTICE["text"] in html
    assert "VNX Commodities AG" in html
    assert NOTICE["source_url"] in html


def test_the_banner_says_whose_statement_it_is():
    html = _render("tokens/token_notice.html", token_notice=NOTICE)

    assert "Notice from the issuer" in html


def test_no_notice_renders_nothing():
    assert _render("tokens/token_notice.html", token_notice=None).strip() == ""


def test_a_notice_without_a_source_still_renders():
    """vnx.li announced it closes on 16 December 2026; a dead or removed link
    must not take the notice with it."""
    html = _render(
        "tokens/token_notice.html",
        token_notice=dict(NOTICE, source_url=None),
    )

    assert NOTICE["text"] in html
    assert "<a " not in html


def test_the_text_is_escaped():
    html = _render(
        "tokens/token_notice.html",
        token_notice=dict(NOTICE, text="<script>alert(1)</script>"),
    )

    assert "<script>" not in html


def test_the_token_list_badges_a_token_with_a_notice():
    from ccdexplorer.ccdexplorer_site.app.routers.tokens import notices_by_token

    by_token = notices_by_token([NOTICE])

    assert by_token["VEUR"]["label"] == "Discontinued"
    assert notices_by_token(None) == {}


CIS2_NOTICE = dict(
    NOTICE, token_id="EUROe", source_name="Paxos", text="EUROe is being decommissioned."
)


def _render_page(name, keep_include=None, **context):
    """A full page without its base layout and without the includes that need
    the site's filters -- only the notice include is kept."""
    source = (TEMPLATES / name).read_text()
    lines = [
        line
        for line in source.splitlines()
        if not line.lstrip().startswith(("{% extends", "{% from"))
        and ("{% include" not in line or (keep_include and keep_include in line))
    ]
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(TEMPLATES),
        autoescape=True,
        undefined=jinja2.ChainableUndefined,  # the page's other data is not under test
    )
    env.globals["ogp_card_here"] = lambda *args: ""
    page = {"net": "mainnet", "request": SimpleNamespace(url=SimpleNamespace(_url="/"))}
    return env.from_string("\n".join(lines)).render(**page, **context)


def test_the_token_list_badges_a_verified_cis2_token_with_a_notice():
    """EUROe is a CIS-2 tag, not a PLT; its card is in the verified list."""
    html = _render_page(
        "tokens/tokens.html",
        plts={},
        token_notices={"EUROe": CIS2_NOTICE},
        fungible_tokens_verified=[
            {"verified_information": {"_id": "EUROe", "display_name": "EUROe"}},
            {"verified_information": {"_id": "USDC", "display_name": "USDC"}},
        ],
    )

    assert html.count("Discontinued") == 1


def test_a_cis2_token_page_shows_its_notice():
    html = _render_page(
        "tokens/generic/token_address_display.html",
        keep_include="token_notice",
        stored_token_address={"token_id": "", "verified_information": {}},
        token_notice=CIS2_NOTICE,
    )

    assert CIS2_NOTICE["text"] in html
    assert "Notice from the issuer, Paxos" in html
