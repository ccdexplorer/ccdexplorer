"""A cluster flow fetches its accounts a few at a time, not one after another.

Each account in a cluster costs one or two api calls, and they were awaited
in a row: a full cluster of 50 was 100 round trips end to end, holding the
site's single worker for all of them. They are independent, so they now go
out together -- but never more than a few at once, because the api has two
workers and every other visitor is queued behind the same ones.
"""

import asyncio
from types import SimpleNamespace

import pytest


def _modules():
    """Resolved per call: a full-suite run re-imports the site app package,
    and a module captured at collection time is then one no monkeypatch
    reaches (see test_parallel_api_calls)."""
    from ccdexplorer.ccdexplorer_site.app import utils
    from ccdexplorer.ccdexplorer_site.app.routers import account

    return utils, account


class _Recorder:
    def __init__(self, hold=0.005):
        self.hold = hold
        self.in_flight = 0
        self.max_in_flight = 0
        self.urls: list[str] = []

    async def __call__(self, url, httpx_client):
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        self.urls.append(url)
        try:
            await asyncio.sleep(self.hold)
        finally:
            self.in_flight -= 1
        if "rewards-for-flow" in url:
            return SimpleNamespace(ok=True, return_value=1)
        if "for-flow" in url:
            address = url.split("/account/")[1].split("/")[0]
            return SimpleNamespace(ok=True, return_value=[address])
        return SimpleNamespace(ok=True, return_value=None)


# --- the helper -------------------------------------------------------------


async def test_a_limit_bounds_how_many_calls_are_in_flight(monkeypatch):
    utils, _ = _modules()
    recorder = _Recorder()
    monkeypatch.setattr(utils, "get_url_from_api", recorder)

    got = await utils.gather_from_api({f"k{i}": f"/u{i}" for i in range(10)}, None, limit=3)

    assert recorder.max_in_flight == 3
    assert sorted(got) == sorted(f"k{i}" for i in range(10))


async def test_without_a_limit_everything_goes_at_once(monkeypatch):
    utils, _ = _modules()
    recorder = _Recorder()
    monkeypatch.setattr(utils, "get_url_from_api", recorder)

    await utils.gather_from_api({f"k{i}": f"/u{i}" for i in range(10)}, None)

    assert recorder.max_in_flight == 10


# --- the cluster flow -------------------------------------------------------


class _Drawn(Exception):
    pass


@pytest.fixture
def route(monkeypatch):
    utils, account = _modules()
    recorder = _Recorder()
    drawn = {}

    async def resolve(url, httpx_client, payload):
        return SimpleNamespace(ok=True, return_value={i: f"a{i:049d}" for i in payload})

    async def no_user(request):
        return None

    class _Sankey:
        def __init__(self, *args, **kwargs):
            pass

        def add_txs_for_cluster(self, txs, rewards):
            drawn.update(txs=txs, rewards=rewards)
            raise _Drawn

        def add_txs_for_cluster_for_token(self, events, decimals, name):
            drawn.update(txs=events)
            raise _Drawn

    monkeypatch.setattr(utils, "get_url_from_api", recorder)
    monkeypatch.setattr(account, "get_url_from_api", recorder)
    monkeypatch.setattr(account, "post_url_from_api", resolve)
    monkeypatch.setattr(account, "get_user_detailsv2", no_user)
    monkeypatch.setattr(account, "ClusterSanKey", _Sankey)
    return SimpleNamespace(account=account, recorder=recorder, drawn=drawn)


async def _post(account, accounts, **extra):
    request = SimpleNamespace(app=SimpleNamespace(api_url="http://api", templates=None, env={}))
    params = account.CombinedFlowParams(theme="dark", accounts=accounts, **extra)
    with pytest.raises(_Drawn):
        await account.request_combined_sankey(
            request=request, net="mainnet", post_params=params, tags={}, httpx_client=None
        )


async def test_a_full_cluster_is_fetched_a_few_at_a_time(route):
    account = route.account
    await _post(account, ",".join(str(i) for i in range(account.CLUSTER_MAX_ACCOUNTS)))

    flow_calls = [u for u in route.recorder.urls if "for-flow" in u]
    assert len(flow_calls) == 2 * account.CLUSTER_MAX_ACCOUNTS
    assert route.recorder.max_in_flight == account.CLUSTER_FETCH_CONCURRENCY
    assert 1 < account.CLUSTER_FETCH_CONCURRENCY <= 8


async def test_the_flows_come_back_in_cluster_order_and_rewards_add_up(route):
    await _post(route.account, "5,2,9")

    assert route.drawn["txs"] == [f"a{i:049d}" for i in (5, 2, 9)]
    assert route.drawn["rewards"] == 3


async def test_a_cis2_token_cluster_is_fetched_in_parallel_too(route, monkeypatch):
    account = route.account
    info = {
        "_id": "X",
        "tag": "X",
        "contracts": ["<1,0>"],
        "token_type": "fungible",
        "decimals": 6,
        "display_name": "X",
    }

    async def get(url, httpx_client):
        if url.endswith("/plt/X/info"):
            return SimpleNamespace(ok=False, return_value=None)
        if url.endswith("/token/X/info"):
            return SimpleNamespace(ok=True, return_value=info)
        return await route.recorder(url, httpx_client)

    monkeypatch.setattr(account, "get_url_from_api", get)
    await _post(account, ",".join(str(i) for i in range(20)), token="X")

    assert route.recorder.max_in_flight == account.CLUSTER_FETCH_CONCURRENCY
    assert route.drawn["txs"] == [f"a{i:049d}" for i in range(20)]
