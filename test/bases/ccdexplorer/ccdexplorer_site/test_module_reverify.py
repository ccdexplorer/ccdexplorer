"""The "Verify again" button on a module page.

A module that did not verify (#185: a parsing bug recorded two good modules
as having no build information) could only be retried by opening a GitHub
issue. The page now offers the retry itself; the api decides whether it is
allowed, and the button is replaced by what the api said.
"""

import datetime as dt
from types import SimpleNamespace

import jinja2
import pytest

from ccdexplorer.ccdexplorer_site.app.routers import smart_contracts
from ccdexplorer.domain.mongo import ModuleVerification

TEMPLATE_DIR = "projects/ccdexplorer_site/templates"
REF = "ab" * 32


# --- what the button turns into -------------------------------------------


def test_queued():
    assert "queued" in smart_contracts.reverify_message(200, {"queued": True})


def test_within_the_hour_says_when():
    message = smart_contracts.reverify_message(
        429, {"detail": {"retry_after": "2026-12-27T13:05:00+00:00"}}
    )
    assert "13:05 UTC" in message


def test_already_verified():
    assert "already verified" in smart_contracts.reverify_message(409, {"detail": "x"})


def test_anything_else_is_a_plain_failure():
    for status, body in ((404, {"detail": "Module not found."}), (-1, None), (500, "oops")):
        assert "could not" in smart_contracts.reverify_message(status, body).lower()


@pytest.mark.asyncio
async def test_the_route_posts_to_the_api_and_renders_the_message(monkeypatch):
    posted = []

    async def post(url, httpx_client, json_post_content, headers=None):
        posted.append(url)
        return SimpleNamespace(ok=True, status_code=200, return_value={"queued": True})

    monkeypatch.setattr(smart_contracts, "post_url_from_api", post)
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

    await smart_contracts.module_reverify(request, "testnet", REF, httpx_client=None)

    assert posted == [f"http://api/v2/testnet/module/{REF}/verify"]
    assert rendered["name"] == "smart_contracts/module_reverify.html"
    assert "queued" in rendered["context"]["reverify_message"]


# --- the page ---------------------------------------------------------------


def _render(verification: ModuleVerification | None, may_reverify: bool, on_module_page=True):
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(TEMPLATE_DIR))
    env.filters["safe_url"] = lambda v: v
    context = {"net": "testnet", "module_ref": REF, "env": {}, "may_reverify": may_reverify}
    if on_module_page:
        context["module"] = SimpleNamespace(verification=verification)
    else:
        context["contract"] = SimpleNamespace(module_verification=verification)
    return env.get_template("smart_contracts/smart_module_build_info.html").render(context)


FAILED = ModuleVerification(
    verified=False,
    verification_status="verified_failed",
    explanation="No embedded build information found.",
)


def test_the_button_shows_when_a_retry_is_allowed():
    html = _render(FAILED, may_reverify=True)
    assert f'hx-post="/testnet/module/{REF}/verify"' in html


def test_no_button_when_it_is_not():
    assert "hx-post" not in _render(FAILED, may_reverify=False)


def test_no_button_on_a_contract_page():
    assert "hx-post" not in _render(FAILED, may_reverify=True, on_module_page=False)


def test_a_module_never_attempted_gets_the_button_too():
    html = _render(ModuleVerification(verification_status="not_started"), may_reverify=True)
    assert "hx-post" in html


def test_a_queued_module_says_so_rather_than_unverifiable():
    queued = ModuleVerification(verification_status="queued", explanation="Verification queued.")
    assert "Queued" in _render(queued, may_reverify=False)


def test_the_route_tells_the_page_whether_to_offer_it():
    now = dt.datetime(2026, 12, 27, 12, 0, tzinfo=dt.UTC)
    assert smart_contracts.may_reverify(None, now)
    assert smart_contracts.may_reverify(FAILED, now)
    assert not smart_contracts.may_reverify(
        ModuleVerification(verified=True, verification_status="verified_success"), now
    )
