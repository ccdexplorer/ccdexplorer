"""The alias in an account url must be an alias of that account.

`/{net}/account/{index}/alias/{alias_portion}` (and `?alias_portion=` on the
plain account url) appends the portion to the account's 29-character address
prefix, and the page puts the result into HTML and into JavaScript strings.
Anything accepted there is printed, so only a real alias is accepted: a
checksummed account address whose first 29 bytes are the account's own.
"""

from pathlib import Path
from types import SimpleNamespace

import base58
import pytest

PROJECT = Path(__file__).resolve().parents[4] / "projects" / "ccdexplorer_site"
ALIAS_TEMPLATE = PROJECT / "templates" / "account" / "account_account_alias.html"

KEY = bytes(range(32))
CANONICAL = base58.b58encode_check(b"\x01" + KEY).decode()
ALIAS = base58.b58encode_check(b"\x01" + KEY[:29] + b"\xaa\xbb\xcc").decode()
OTHER_ACCOUNT = base58.b58encode_check(b"\x01" + bytes([200] * 32)).decode()


def _utils():
    """Resolved per call: a full-suite run re-imports the app package."""
    from ccdexplorer.ccdexplorer_site.app import utils

    return utils


def test_the_fixture_alias_shares_the_url_prefix():
    """The url scheme relies on it; the tests below would prove nothing if not."""
    assert ALIAS[:29] == CANONICAL[:29] and ALIAS != CANONICAL


def test_a_real_alias_is_accepted():
    assert _utils().alias_account_id(CANONICAL, ALIAS[29:]) == ALIAS


@pytest.mark.parametrize(
    "portion",
    [
        pytest.param("<img src=x onerror=alert(document.domain)>", id="tag"),
        pytest.param("${alert(document.domain)}", id="template-literal"),
        pytest.param("`;alert(1);`", id="backtick"),
        pytest.param(ALIAS[29:-1], id="truncated"),
        pytest.param(ALIAS[29:] + "1", id="extended"),
        pytest.param(ALIAS[29:-1] + ("2" if ALIAS[-1] != "2" else "3"), id="checksum-off"),
        pytest.param(OTHER_ACCOUNT[29:], id="another-accounts-tail"),
        pytest.param("1" * 5000, id="long"),
    ],
)
def test_anything_else_is_refused(portion):
    assert _utils().alias_account_id(CANONICAL, portion) is None


def test_an_address_that_is_not_an_account_is_refused():
    """A contract-shaped or other-version payload is not an account alias."""
    other_version = base58.b58encode_check(b"\x02" + KEY[:29] + b"\xaa\xbb\xcc").decode()

    assert _utils().alias_account_id(CANONICAL, other_version[29:]) is None


# --- the route -------------------------------------------------------------


class _Templates:
    def __init__(self):
        self.rendered = []

    def TemplateResponse(self, request, name, context, status_code=200, **_):
        self.rendered.append((name, context, status_code))
        return SimpleNamespace(template=name, status_code=status_code)


@pytest.fixture
def account_route(monkeypatch):
    from ccdexplorer.ccdexplorer_site.app.routers import account

    async def info(url, httpx_client):
        return SimpleNamespace(ok=True, return_value={})

    async def nobody(request):
        return None

    monkeypatch.setattr(account, "get_url_from_api", info)
    monkeypatch.setattr(account, "get_user_detailsv2", nobody)
    monkeypatch.setattr(
        account,
        "CCD_AccountInfo",
        lambda **_: SimpleNamespace(address=CANONICAL, index=7, stake=None),
    )
    templates = _Templates()
    request = SimpleNamespace(
        headers={},
        state=SimpleNamespace(),
        app=SimpleNamespace(
            api_url="http://api.invalid",
            addresses_to_indexes={"mainnet": {CANONICAL[:29]: 7}},
            templates=templates,
        ),
    )
    return account.get_account, request, templates


@pytest.mark.parametrize(
    "portion", ["<img src=x onerror=alert(document.domain)>", "${alert(document.domain)}"]
)
async def test_the_page_refuses_a_portion_that_is_not_an_alias(account_route, portion):
    get_account, request, templates = account_route

    response = await get_account(request, "mainnet", 7, portion, {}, None)

    assert response.status_code == 404
    (name, context, _), *_ = templates.rendered
    assert name == "base/error.html"
    assert portion not in str(context)


# --- the template ----------------------------------------------------------


def test_the_template_does_not_mark_the_portion_safe():
    assert "alias_portion|safe" not in ALIAS_TEMPLATE.read_text().replace(" ", "")


def test_the_template_keeps_the_account_id_out_of_backtick_strings():
    """Autoescaping does not stop `${...}` inside a JavaScript template literal."""
    for line in ALIAS_TEMPLATE.read_text().splitlines():
        if "`" in line:
            assert "account_id" not in line, line
