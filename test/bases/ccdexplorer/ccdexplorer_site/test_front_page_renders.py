"""Every element of the front page renders, on every net, against the real api.

On 2026-12-06 the latest-transactions panel showed "Request error" for four
and a half hours. The api answered /v2/{net}/transactions/last/{count} with a
500 whenever the call carried no skip, which is how the site asks; the site's
cache stayed empty, and the panel rendered its error template -- with a 200,
so nothing that only looked at status codes would have noticed either.

So this runs the site and the api together, in-process, the api on the test
database: the jobs that fill the front page's caches, the page itself, and
then every element the rendered page loads on its own, found by reading the
page rather than from a list here, so an element added later is covered
without anyone remembering to. It fails on an element that renders the error
template or no rows, and on any api call made along the way that did not
answer 200 -- the market-cap table, for one, turns a failed call into zeros.
"""

import re
from pathlib import Path

import httpx2 as httpx
import pytest
import pytest_asyncio
from asgi_lifespan import LifespanManager
from ccdexplorer.ccdexplorer_site.app import factory as site_factory

PROJECT = Path(__file__).resolve().parents[4] / "projects/ccdexplorer_site"
API = "http://testserver"
NETS = ("mainnet", "testnet", "devnet")

# The front page's own jobs, in the order they first run.
CACHE_JOBS = ("repeated_task_get_blocks_and_transactions", "repeated_task_get_home_tables")
# Text only the error template renders: every "could not get it" branch on the
# front page says "Request error ...".
ERROR_TEMPLATE = "Request error"
# What each panel must contain when it rendered rows.
EXPECTED_ROWS = {
    "ajax_last_blocks": "/{net}/block/",
    "ajax_last_transactions": "/{net}/transaction/",
}

_TAG = re.compile(r"<[^>]*\bhx-(?:get|post)=[^>]*>", re.S)
_ATTR = re.compile(r'\b(hx-get|hx-post|hx-trigger)="([^"]*)"')


class _RecordingTransport(httpx.ASGITransport):
    """The api, in-process, keeping every answer it gave the site."""

    def __init__(self, app):
        # An exception in the api reaches the site as a 500, as over the
        # network, so the site's own handling of it is what gets tested.
        super().__init__(app=app, raise_app_exceptions=False)
        self.calls: list[tuple[str, str, int]] = []

    async def handle_async_request(self, request):
        response = await super().handle_async_request(request)
        self.calls.append((request.method, request.url.path, response.status_code))
        return response


def _elements_loaded_by(page: str) -> list[tuple[str, str]]:
    """(method, url) of every htmx element that fetches itself on load or on a
    timer -- what a visitor sees without doing anything. A search box that
    posts as you type is not one of them."""
    found = []
    for tag in _TAG.findall(page):
        attrs = dict(_ATTR.findall(tag))
        trigger = attrs.get("hx-trigger", "")
        if not re.search(r"\b(load|every|revealed|intersect)\b", trigger):
            continue
        if "hx-get" in attrs:
            found.append(("GET", attrs["hx-get"]))
        else:
            found.append(("POST", attrs["hx-post"]))
    return found


@pytest_asyncio.fixture(loop_scope="session")
async def front_page(live_app, monkeypatch):
    """The site, its api calls bound to the in-process api, without the
    scheduler and the chart renderer its lifespan would otherwise start."""
    transport = _RecordingTransport(live_app)
    real_client = httpx.AsyncClient

    def client_to_the_api(*args, **kwargs):
        kwargs["headers"] = {"x-ccdexplorer-key": "test-key"}
        return real_client(*args, transport=transport, **kwargs)

    monkeypatch.setattr(site_factory.scheduler, "start", lambda *a, **k: None)
    monkeypatch.setattr(site_factory.scheduler, "shutdown", lambda *a, **k: None)
    monkeypatch.setattr(site_factory.kaleido, "start_sync_server", lambda *a, **k: None)
    monkeypatch.setattr(site_factory.kaleido, "stop_sync_server", lambda *a, **k: None)
    monkeypatch.setattr(site_factory.httpx, "AsyncClient", client_to_the_api)

    app = site_factory.create_app(
        site_factory.AppSettings(
            static_dir=PROJECT / "static",
            templates_dir=PROJECT / "templates",
            node_modules_dir=PROJECT / "node_modules",
            addresses_dir=PROJECT / "addresses",
            api_url=API,
        )
    )
    async with LifespanManager(app):
        # Only the site's own client goes to the in-process api; anything the
        # api itself opens from here on is a client like any other.
        monkeypatch.setattr(site_factory.httpx, "AsyncClient", real_client)
        jobs = {
            job.func.__name__: job.func
            for job in site_factory.scheduler.get_jobs()
            if job.args and job.args[0] is app
        }
        async with real_client(
            transport=httpx.ASGITransport(app=app), base_url="http://site", follow_redirects=False
        ) as browser:
            yield app, jobs, browser, transport


async def _render_elements(browser, net: str, page: str) -> dict[str, httpx.Response]:
    rendered = {}
    for method, url in _elements_loaded_by(page):
        response = await browser.request(
            method,
            url,
            headers={"HX-Request": "true"},
            data={"theme": "dark"} if method == "POST" else None,
        )
        rendered[url] = response
    return rendered


def _problems(net: str, rendered: dict[str, httpx.Response]) -> list[str]:
    problems = []
    for url, response in rendered.items():
        if response.status_code != 200:
            problems.append(f"{url} answered {response.status_code}")
        elif ERROR_TEMPLATE in response.text:
            problems.append(f"{url} rendered the error template")
        for element, row in EXPECTED_ROWS.items():
            if url.endswith(f"/{element}") and row.format(net=net) not in response.text:
                problems.append(f"{url} rendered no rows")
    return problems


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("net", NETS)
async def test_every_front_page_element_renders(front_page, net):
    app, jobs, browser, api = front_page
    assert set(CACHE_JOBS) <= set(jobs), f"the site no longer has the jobs {CACHE_JOBS}"

    await jobs["repeated_task_get_blocks_and_transactions"](app)
    page = await browser.get(f"/{net}")
    assert page.status_code == 200, f"/{net} answered {page.status_code}"

    loaded = [url for _, url in _elements_loaded_by(page.text)]
    for element in EXPECTED_ROWS:
        assert f"/{net}/{element}" in loaded, f"the front page no longer loads {element}"

    # First from the five-second baseline job, then -- now that someone is on
    # the page -- from the two-second job that takes over while they are.
    problems = _problems(net, await _render_elements(browser, net, page.text))
    await jobs["repeated_task_get_home_tables"](app)
    problems += _problems(net, await _render_elements(browser, net, page.text))

    failed_calls = sorted({f"{m} {p} -> {s}" for m, p, s in api.calls if s != 200})
    assert not problems and not failed_calls, (
        f"front page on {net}: {problems or 'every element rendered'}; "
        f"api calls that failed: {failed_calls or 'none'}"
    )


def test_a_search_box_is_not_a_page_element():
    """The element scan itself: what fetches on load counts, what waits for a
    visitor does not."""
    page = (
        '<div hx-get="/mainnet/ajax_last_blocks" hx-trigger="load, every 2s"></div>'
        '<div hx-post="/mainnet/ajax_market_cap_table"\n hx-trigger="load, every 30s"></div>'
        '<input hx-post="/search" hx-trigger="keyup changed delay:300ms">'
    )

    assert _elements_loaded_by(page) == [
        ("GET", "/mainnet/ajax_last_blocks"),
        ("POST", "/mainnet/ajax_market_cap_table"),
    ]
