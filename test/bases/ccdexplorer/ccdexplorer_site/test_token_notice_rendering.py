"""The notice banner on a token page, and the badge in the token list."""

from pathlib import Path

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
