"""The "Retry now" button next to a token's metadata error.

The error popover used to end with "send a POST request to" and a plain link
to the api: clicking it was a GET, so nothing happened, and the api needs a
key anyway. The page now offers the retry itself, and the button is replaced
by what the api said.
"""

from types import SimpleNamespace

import jinja2
import pytest

from ccdexplorer.ccdexplorer_site.app.routers import tokens

TEMPLATE_DIR = "projects/ccdexplorer_site/templates"


# --- what the button turns into -------------------------------------------


def test_queued():
    assert "reload the page" in tokens.metadata_refresh_message(200, {"detail": "Ok"}).lower()


def test_within_five_minutes_says_when():
    message = tokens.metadata_refresh_message(
        429, {"detail": {"retry_after": "2026-12-27T13:05:00+00:00"}}
    )
    assert "13:05 UTC" in message


def test_a_429_without_a_time_still_says_wait():
    assert "later" in tokens.metadata_refresh_message(429, {"detail": "x"})


def test_anything_else_is_a_plain_failure():
    for status, body in ((404, {"detail": "not found"}), (503, None), (-1, "oops")):
        assert "could not" in tokens.metadata_refresh_message(status, body).lower()


@pytest.mark.asyncio
async def test_the_route_posts_to_the_api_and_renders_the_message(monkeypatch):
    posted = []

    async def post(url, httpx_client, json_post_content, headers=None):
        posted.append(url)
        return SimpleNamespace(ok=True, status_code=200, return_value={"detail": "Ok"})

    monkeypatch.setattr(tokens, "post_url_from_api", post)
    rendered = {}

    def template_response(request, name, context):
        rendered.update(name=name, context=context)
        return "response"

    request = SimpleNamespace(
        app=SimpleNamespace(
            api_url="http://api",
            env={},
            templates=SimpleNamespace(TemplateResponse=template_response),
        )
    )

    await tokens.token_metadata_refresh(request, "mainnet", 9390, 0, "_", httpx_client=None)

    assert posted == ["http://api/v2/mainnet/token/9390/0/_/refresh"]
    assert rendered["name"] == "tokens/generic/token_metadata_refresh.html"
    assert rendered["context"]["token_slug"] == "9390/0/_"
    assert "reload the page" in rendered["context"]["refresh_message"].lower()


# --- the page ---------------------------------------------------------------


def _split_into_url_slug(token_address: str) -> str:
    contract, token_id = token_address.split("-")
    index, subindex = contract.strip("<>").split(",")
    return f"{index}/{subindex}/{token_id}"


class _AnyFilter(dict):
    """Every filter the page and its includes use is a pass-through, unless set."""

    def __contains__(self, name):
        return True

    def __missing__(self, name):
        return lambda value, *args, **kwargs: value

    def get(self, name, default=None):
        return self[name]


def _render_token_info(stored_token_address: dict, net: str = "mainnet") -> str:
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(TEMPLATE_DIR), undefined=jinja2.ChainableUndefined
    )
    env.filters = _AnyFilter(env.filters)
    env.filters["split_into_url_slug"] = _split_into_url_slug
    return env.get_template("tokens/generic/token_info.html").render(
        net=net,
        env={},
        md=None,
        stored_token_address={"contract": "<9390,0>", **stored_token_address},
        request=SimpleNamespace(app=None),
    )


FAILED = {
    "attempts": 3,
    "do_not_try_before": "2026-12-28T00:00:00+00:00",
    "last_error": "ConnectError",
}


def test_a_failed_fetch_offers_the_retry():
    html = _render_token_info({"_id": "<9390,0>-01", "failed_attempt": FAILED})
    assert 'hx-post="/mainnet/token/9390/0/01/refresh"' in html


def test_a_fungible_token_uses_an_underscore_for_its_empty_id():
    html = _render_token_info({"_id": "<9391,0>-", "failed_attempt": FAILED})
    assert 'hx-post="/mainnet/token/9391/0/_/refresh"' in html


def test_no_button_off_mainnet_where_metadata_is_never_fetched():
    for net in ("testnet", "devnet"):
        html = _render_token_info({"_id": "<9390,0>-01", "failed_attempt": FAILED}, net=net)
        assert "hx-post" not in html


def test_no_button_without_a_failed_fetch():
    assert "hx-post" not in _render_token_info({"_id": "<9390,0>-01"})


def test_the_popover_no_longer_asks_for_a_hand_made_post():
    html = _render_token_info({"_id": "<9390,0>-01", "failed_attempt": FAILED})
    assert "send a POST request" not in html
    assert "/refresh'>" not in html
