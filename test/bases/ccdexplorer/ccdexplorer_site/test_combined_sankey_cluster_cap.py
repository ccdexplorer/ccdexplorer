"""A cluster flow is at most 50 accounts, and junk input is a message, not a 500.

POST /ajax_combined_sankey/{net} took any number of account indexes and made
two api calls per account, one after another, on the site's single worker.
`{"accounts": "0,1,2,...,150000"}` from anyone was some 300k internal calls
and a graph built in memory. The site now refuses a cluster over 50 before
it asks the api anything; people build a cluster by hand, one account at a
time, so 50 is far more than anyone assembles.
"""

from types import SimpleNamespace

import pytest
from ccdexplorer.ccdexplorer_site.app.routers import account


class _Templates:
    def TemplateResponse(self, request, name, context, **_):
        return SimpleNamespace(template=name, context=context)


class _Api:
    """Records every api call the route makes; resolves indexes to addresses."""

    def __init__(self):
        self.calls: list[str] = []
        self.resolved: list[int] = []

    async def post(self, url, httpx_client, payload):
        self.calls.append(url)
        self.resolved = list(payload)
        return SimpleNamespace(ok=True, return_value={i: f"addr{i:045d}" for i in payload})

    async def get(self, url, httpx_client):
        self.calls.append(url)
        return SimpleNamespace(ok=True, return_value=[] if "transactions" in url else 0)


@pytest.fixture
def api(monkeypatch):
    recorder = _Api()
    monkeypatch.setattr(account, "post_url_from_api", recorder.post)
    monkeypatch.setattr(account, "get_url_from_api", recorder.get)
    # The per-account calls go through gather_from_api, which calls its own
    # module's get_url_from_api -- the module whose globals it was defined in.
    monkeypatch.setitem(account.gather_from_api.__globals__, "get_url_from_api", recorder.get)

    async def no_user(request):
        return None

    monkeypatch.setattr(account, "get_user_detailsv2", no_user)

    class _Sankey:
        def __init__(self, *args, **kwargs):
            pass

        def add_txs_for_cluster(self, *args):
            raise _Rendered

    monkeypatch.setattr(account, "ClusterSanKey", _Sankey)
    return recorder


class _Rendered(Exception):
    """The route got past validation and fetching, to building the graph."""


async def _post(accounts, **extra):
    request = SimpleNamespace(
        app=SimpleNamespace(api_url="http://api", templates=_Templates(), env={})
    )
    params = account.CombinedFlowParams(theme="dark", accounts=accounts, **extra)
    return await account.request_combined_sankey(
        request=request, net="mainnet", post_params=params, tags={}, httpx_client=None
    )


def _cluster(n: int) -> str:
    return ",".join(str(i) for i in range(n))


@pytest.mark.parametrize(
    "accounts",
    [
        pytest.param(_cluster(account.CLUSTER_MAX_ACCOUNTS + 1), id="one-too-many"),
        pytest.param(_cluster(150_000), id="the-audit-scenario"),
        pytest.param(list(range(account.CLUSTER_MAX_ACCOUNTS + 1)), id="as-a-list"),
    ],
)
async def test_a_cluster_over_the_cap_is_refused_before_any_api_call(api, accounts):
    answer = await _post(accounts)

    assert str(account.CLUSTER_MAX_ACCOUNTS) in answer.context["error"]
    assert api.calls == []


@pytest.mark.parametrize(
    "accounts",
    [
        pytest.param("1,abc", id="not-a-number"),
        pytest.param("1,-5", id="negative"),
        pytest.param("9" * 5000, id="too-many-digits-for-int"),
    ],
)
async def test_junk_accounts_are_a_message_not_a_server_error(api, accounts):
    answer = await _post(accounts)

    assert answer.context["error"]
    assert api.calls == []


async def test_a_junk_lower_limit_is_a_message_not_a_server_error(api):
    answer = await _post("1,2", gte="lots")

    assert answer.context["error"]
    assert api.calls == []


async def test_a_full_cluster_is_still_drawn(api):
    with pytest.raises(_Rendered):
        await _post(_cluster(account.CLUSTER_MAX_ACCOUNTS))

    assert len(api.resolved) == account.CLUSTER_MAX_ACCOUNTS


async def test_an_account_added_twice_is_fetched_once(api):
    with pytest.raises(_Rendered):
        await _post("7,7,3,7")

    assert api.resolved == [7, 3]
    flow_calls = [url for url in api.calls if "transactions-for-flow" in url]
    assert len(flow_calls) == 2
