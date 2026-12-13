# ruff: noqa: F403, F405, E402, E501, E722, F401
# pyright: reportAttributeAccessIssue=false
import datetime as dt
import warnings
import hashlib
import gc
import uuid
from collections import deque
from collections.abc import Mapping
from typing import Any
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import httpx2 as httpx
import importlib
import kaleido
import urllib3
from cachetools import TTLCache
from ccdexplorer.ccdexplorer_site.app.node_files import NodeModulesFiles
from ccdexplorer.ccdexplorer_site.app.path_guard import guard_path_params
from ccdexplorer.ccdexplorer_site.app.utils import *  # noqa: F403
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_AccountInfo,
    CCD_IpInfo,
)
from fastapi import Depends, FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from httpx2 import Request
from starlette.requests import Request as HTTPRequest
from starlette.datastructures import MutableHeaders
from starlette.middleware.base import BaseHTTPMiddleware

_prometheus_client = importlib.import_module("prometheus_client")
_prometheus_multiprocess = importlib.import_module("prometheus_client.multiprocess")
CONTENT_TYPE_LATEST = _prometheus_client.CONTENT_TYPE_LATEST
CollectorRegistry = _prometheus_client.CollectorRegistry
generate_latest = _prometheus_client.generate_latest
multiprocess = _prometheus_multiprocess

from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel

urllib3.disable_warnings()


import sentry_sdk
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi.routing import APIRoute

from ccdexplorer.ccdexplorer_site.app.routers import (
    account,
    account_pool,
    account_tab_locks,
    account_tab_tokens,
    account_tab_transactions,
    account_tab_validator,
    block,
    home,
    node,
    nodes,
    og,
    projects,
    smart_contract_tab_tokens,
    smart_contracts,
    smart_wallets,
    staking,
    statistics,
    tokens,
    tools,
    transaction,
    usersv2,
    auth,
)
from ccdexplorer.ccdexplorer_site.app.routers.charts import (
    charts_home,
    generated,
    sc_accounts_growth,
    sc_active_addresses,
    sc_holders,
    sc_plt_transfers,
    sc_transactions_count,
    sc_agent_registries,
)
from ccdexplorer.ccdexplorer_site.app.utils import (
    PLOT_THEMES,
    PLOT_WARM_INTERVAL_MINUTES,
    add_account_info_to_cache,
    forcing_plot_render,
    get_url_from_api,
    plot_warm_targets,
)
from ccdexplorer.charts.registry import spec_for_plot
from ccdexplorer.env import (
    ADMIN_CHAT_ID,
    BUILD_TAG,
    LOGIN_SECRET,
    environment,
    scrub_sentry_event,
    sentry_dsn,
    sentry_traces_sample_rate,
)
from fastapi.middleware.gzip import GZipMiddleware

scheduler = AsyncIOScheduler(timezone=dt.UTC)

# how long to keep polling consensus for a net after the last client request
# for it -- comfortably above the 0.5s client poll interval so normal
# request jitter / a backgrounded tab's throttled timers don't cause a
# flicker of "nobody's watching"
CONSENSUS_IDLE_GRACE_SECONDS = 2

# same idea for the chain head: repeated_task_get_chain_head only refreshes
# last_finalized_block for a net while ajax_last_finalized_height has been
# polled for it recently. Above the 1s client poll for the same jitter reason.
CHAIN_HEAD_IDLE_GRACE_SECONDS = 3

# and for the home page's blocks/transactions panels, which poll every 2s
# against caches the 5s baseline job fills. Above that 2s poll for the same
# jitter reason.
HOME_TABLES_IDLE_GRACE_SECONDS = 4


if environment["SITE_URL"] != "http://127.0.0.1:8000":
    sentry_sdk.init(
        dsn=sentry_dsn(environment["SENTRY_DSN"]),
        # A fraction, not every request; and no continuous profiling, which
        # sent a stack profile of the whole process for as long as it ran.
        traces_sample_rate=sentry_traces_sample_rate(),
        # Login codes, reset links and identity tokens travel in url paths
        # here; none of them leave.
        before_send=scrub_sentry_event,
        before_send_transaction=scrub_sentry_event,
    )


async def _aclose(resource) -> None:
    if resource is None:
        return
    close = getattr(resource, "aclose", None)
    if callable(close):
        await close()  # pyright: ignore[reportGeneralTypeIssues]
        return
    close = getattr(resource, "close", None)
    if callable(close):
        res = close()
        if hasattr(res, "__await__"):  # some close() are async
            await res  # pyright: ignore[reportGeneralTypeIssues]
        return


_SESSION_MIDDLEWARE_SKIP_PREFIXES = ("/static/", "/node/", "/addresses/", "/metrics")

# Crawlers are a large share of traffic -- the account page alone is walked by
# Baiduspider -- so tag them and let the query decide whether to count them.
# A user agent that says it is a bot. The list is deliberately literal: the
# previous version matched only on "bot"/"crawl"/"spider", which let
# facebookexternalhit and GoogleOther through -- Sentry's own UA parser
# identified both as crawlers while ours called them browsers.
_BOT_UA_HINTS = (
    "bot",
    "crawl",
    "spider",
    "slurp",
    "scrapy",
    "bingpreview",
    "facebookexternalhit",
    "googleother",
    "google-inspectiontool",
    "headlesschrome",
    "phantomjs",
    "curl",
    "wget",
    "libwww",
    "python-requests",
    "python-urllib",
    "aiohttp",
    "httpx",
    "okhttp",
    "go-http-client",
    "java/",
    "apache-httpclient",
    "monitoring",
    "uptime",
    "pingdom",
    "lighthouse",
)

# Fetch Metadata (Sec-Fetch-*) and Client Hints (Sec-CH-UA) are sent by the
# browser itself, not by whatever wrote the user agent string. Chrome has sent
# them since 76, Firefox since 90, Safari since 16.4. A request claiming to be
# one of those while sending neither is very likely forged -- which is the
# shape of the traffic that inflated the visitor count: thousands of one-shot
# "Chrome" clients, each on a different IP, each fetching a single block page.
_BROWSER_ONLY_HEADERS = ("sec-fetch-mode", "sec-fetch-dest", "sec-ch-ua")


def _visitor_id(request: HTTPRequest) -> str:
    """An opaque, day-scoped identifier for an anonymous visitor.

    Most visitors never log in, so a session id counts almost nobody. This
    hashes the client IP and user agent together with LOGIN_SECRET and the
    date: the result is stable for one visitor for one day, cannot be linked
    across days because the date is part of the input, and cannot be turned
    back into an IP without the secret. Only the digest reaches Sentry -- no
    cookie is set and no address is stored.
    """
    material = "|".join(
        [
            LOGIN_SECRET or "",
            dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"),
            client_ip(request),  # noqa: F405
            request.headers.get("user-agent", ""),
        ]
    )
    return hashlib.sha256(material.encode()).hexdigest()[:16]


def _is_site_owner(user) -> bool:
    """Whether this session belongs to the site owner.

    ADMIN_CHAT_ID is already configured for this service and identifies the one
    account allowed to run the crawler. Unset means nobody qualifies, so a
    missing variable closes the door rather than opening it.
    """
    if user is None or not ADMIN_CHAT_ID:
        return False
    chat_id = getattr(user, "telegram_chat_id", None)
    return chat_id is not None and str(chat_id) == str(ADMIN_CHAT_ID)


def _classify_client(request: HTTPRequest) -> tuple[str, str]:
    """Classify the caller as (client_kind, bot_confidence).

    `client_kind` is decided by the user agent alone, so it can only improve on
    what came before and cannot regress if a proxy ever strips headers.

    `bot_confidence` is the sharper, less certain signal, kept separate on
    purpose: `declared` when the user agent admits it, `likely` when it claims
    to be a browser yet sends none of the headers a browser adds by itself, and
    `none` otherwise. `likely` is a lead to slice on, not a verdict -- a
    genuinely old browser looks the same, and the header evidence has to be
    checked against real traffic before anyone leans on it.

    So `client_kind:browser` is the safe filter, and
    `client_kind:browser bot_confidence:none` the strict one.
    """
    ua = request.headers.get("user-agent", "").lower()
    if not ua or any(hint in ua for hint in _BOT_UA_HINTS):
        return "bot", "declared"
    if not any(h in request.headers for h in _BROWSER_ONLY_HEADERS):
        return "browser", "likely"
    return "browser", "none"


#: Sent on every response. Each is one no page here can be broken by, which
#: is the bar for sending it everywhere without a per-route exception:
#:
#: * nosniff -- a response is the type it says it is, never a script because
#:   it happens to look like one.
#: * the referrer policy sends one only within the site. The browsers' default
#:   (strict-origin-when-cross-origin) still tells every outbound link which
#:   site it came from; nothing here reads a Referer.
#: * X-Frame-Options says what frame-ancestors says, for the browsers and
#:   scanners that only look for the older header.
#: * form-action: every form submits to its own origin, and redirects after a
#:   submit stay there too, so a form injected into a page cannot post
#:   somewhere else.
#: * frame-ancestors: no other origin gets to draw this site inside itself
#:   and put its own buttons over ours. Nothing embeds the site.
#: * object-src and base-uri: no plugin content, and no <base> to repoint
#:   every relative link on a page. The templates use neither.
#:
#: There is no script-src, on purpose. The templates carry over a hundred
#: inline scripts and a couple of dozen inline handlers, so the only policy
#: that would not break them has to allow inline script -- and that allows
#: exactly what such a policy exists to stop. It wants nonces first.
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "X-Frame-Options": "SAMEORIGIN",
    "Content-Security-Policy": (
        "object-src 'none'; base-uri 'self'; frame-ancestors 'self'; form-action 'self'"
    ),
    # A year, no includeSubDomains or preload: those promise on behalf of
    # hostnames this app does not own. Browsers ignore it over plain http.
    "Strict-Transport-Security": "max-age=31536000",
}


class SecurityHeadersMiddleware:
    """Adds SECURITY_HEADERS to every http response.

    Plain ASGI rather than BaseHTTPMiddleware: it only touches the first
    message of a response, and has no reason to sit between a streamed body
    and its client. A header a route set itself is left as the route set it.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                for name, value in SECURITY_HEADERS.items():
                    if name not in headers:
                        headers[name] = value
            await send(message)

        await self.app(scope, receive, send_with_headers)


#: Origins that may read this site's responses from a browser. The api origin
#: is here because it hosts pages of its own, and those are the weaker ones
#: (see the api's account routes), so a flaw there must not be able to speak
#: as a signed-in site visitor. Hence no credentials: another origin can read
#: what is public, and cannot carry the session cookie along with it.
CORS_ORIGINS = [
    "http://127.0.0.1:7000",
    "https://127.0.0.1:7000",
    "https://api.ccdexplorer.io",
    "https://dev-api.ccdexplorer.io",
]


def add_cors(app) -> None:
    """The one place the site's CORS policy is registered.

    It used to be registered twice, with credentials and every method and
    header allowed, and the two copies could drift apart unseen.
    """
    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_credentials=False,
        allow_methods=["GET", "HEAD", "OPTIONS"],
        allow_headers=["*"],
    )


class SiteSessionMiddleware(BaseHTTPMiddleware):
    """Resolves the `access-token` cookie into a SiteUser once per request.

    The cookie holds a rotating *session* token (see the `/site-auth/sessions`
    endpoints), not the account's identity token -- so route handlers never
    see the raw cookie value. This middleware is the single place that talks
    to the resolve endpoint; everything else reads ``request.state.user`` /
    ``request.state.session_id`` (via ``get_user_detailsv2``).
    """

    async def dispatch(self, request: Request, call_next):
        request.state.user = None
        request.state.session_id = None

        if request.url.path.startswith(_SESSION_MIDDLEWARE_SKIP_PREFIXES):
            return await call_next(request)

        cookie_token = request.cookies.get(ACCESS_TOKEN_COOKIE)
        new_session_token = None

        if cookie_token:
            try:
                api_response = await request.app.httpx_client.post(
                    f"{request.app.api_url}/site-auth/sessions/resolve",
                    json={"session_token": cookie_token},
                )
                api_response.raise_for_status()
                data = api_response.json()
            except httpx.HTTPError:
                data = {"ok": False}

            if data.get("ok"):
                request.state.user = SiteUser(**data["user"])
                request.state.session_id = data["session_id"]
                if data["session_token"] != cookie_token:
                    new_session_token = data["session_token"]

        # A logged-in visitor is identified by their session; everyone else by a
        # day-scoped hash, so count_unique(user) covers all traffic rather than
        # the small logged-in slice.
        sentry_sdk.set_user({"id": request.state.session_id or _visitor_id(request)})
        client_kind, bot_confidence = _classify_client(request)
        sentry_sdk.set_tag("client_kind", client_kind)
        sentry_sdk.set_tag("bot_confidence", bot_confidence)
        sentry_sdk.set_tag("visitor_kind", "member" if request.state.session_id else "anonymous")

        response = await call_next(request)

        if cookie_token and request.state.user is None:
            # Session was invalid/revoked -- drop the stale cookie.
            clear_access_token_cookie(request, response)
        elif new_session_token:
            set_access_token_cookie(request, response, new_session_token)

        return response


# def datetime_to_date(value: dt.datetime):
#     return f"{value:%Y-%m-%d}"


# def datetime_to_date_and_time_no_sec(value: dt.datetime):
#     return f"{value:%Y-%m-%d %H:%M} UTC"


# def seperator_no_decimals(value: int):
#     return f"{int(value):,.0f}"


# def humanize_timedelta(value: dt.timedelta):
#     return humanize.precisedelta(value, suppress=["days"], format="%0.0f")


async def log_request(request):
    print(
        f"Request event hook: {request.method} {request.url} {request.headers} - Waiting for response"
    )


async def log_response(response):
    request = response.request
    print(
        f"Response event hook: {request.method} {request.url} {response.headers}- Status {response.status_code}"
    )


async def read_addresses_if_available(app):
    """The address maps, from the api, once at boot.

    These were two pickles per net, committed to the repo and refreshed by
    hand with `just addresses`. That cost 79MB of tracked binary, a local
    step nobody remembers, a map six weeks stale by the time it shipped, and
    437MB resident -- because the larger pickle rehydrated a whole document
    per account, leaving 427,000 containers for the collector to re-scan on
    every pass. The gc.freeze() below was the workaround for that.

    Two flat maps built from the api instead: 6.6MB over the wire, 0.06s to
    build, 37MB resident, 5,188 objects. Measured on 123,911 accounts.

    Failure is survivable and must stay survivable: the maps are a cache in
    front of /accounts/get-indexes, so an empty one costs a round trip per
    unknown address rather than a broken site, and the boot carries on.
    """
    print("Start getting addresses to indexes.")
    app.addresses_to_indexes = {"mainnet": {}, "testnet": {}, "devnet": {}}
    app.canonical_addresses = {"mainnet": {}, "testnet": {}, "devnet": {}}
    app.max_index_known = {"mainnet": 0, "testnet": 0, "devnet": 0}
    for net in ["mainnet", "testnet", "devnet"]:
        try:
            result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/accounts/address-index-map",
                app.httpx_client,
            )
            indexes, canonical = address_maps_from_rows(result.return_value if result.ok else None)
        except Exception as error:
            print(f"ERROR getting addresses for {net}: {error}")
            continue
        app.addresses_to_indexes[net] = indexes
        app.canonical_addresses[net] = canonical
        # default=0 because a net with no accounts is a real state -- a
        # fresh devnet -- and max() of nothing raises, which took the whole
        # boot down with it.
        app.max_index_known[net] = max(indexes.values(), default=0)
        print(f"{net}: {len(indexes)} addresses.")

    # Far smaller than the pickles were, but still long-lived and still
    # pointless to re-scan: these two maps live for the process lifetime and
    # never become garbage, so the permanent generation is where they belong.
    gc.collect()
    gc.freeze()
    print("Addresses moved to GC permanent generation.")


class AppSettings(BaseModel):
    static_dir: Path
    templates_dir: Path
    node_modules_dir: Path
    addresses_dir: Path
    ccdexplorer_api_key: str | None = None
    api_url: str | None = None


def resolve_api_urls(app_settings: AppSettings, env: Mapping[str, Any]) -> tuple[str, str]:
    """Where the site fetches from, and the api it shows a visitor. In that order.

    One env var was doing both jobs, so every call a page made went out to
    api.ccdexplorer.io and came back -- a public DNS lookup, a TLS handshake and
    a trip through the proxy, for two containers on the same host. The same
    request measured 28ms over the tunnel against 105ms over the public name,
    and the two responses were byte-identical.

    They have to stay separate because the second one is clicked. base.html
    renders request.state.api_calls into every page's footer, and a link to
    http://10.0.0.1:10101/docs is dead for everyone but me. Only the docs
    links use the second url; every other use of api_url in this base is a
    server-side fetch, and test_api_url_is_internal_and_public holds that line.

    app_settings.api_url overrides both, which is how the tests point the whole
    app at one stand-in.
    """
    if app_settings.api_url:
        return app_settings.api_url, app_settings.api_url
    public = env["API_URL"]
    # API_URL_INTERNAL is absent for every process that has no reason to care,
    # and ccdexplorer.env already answers API_URL for it. The `or` is here for
    # a caller passing a plain dict that does not.
    return env.get("API_URL_INTERNAL") or public, public


def allow_head_on_images(app) -> None:
    """Let a crawler HEAD an og:image instead of being told 405.

    Starlette adds HEAD to any route registered for GET; FastAPI does not. So
    every .../image.png on this site answered a bare
    `{"detail":"Method Not Allowed"}` to the HEAD that most link unfurlers send
    to check an image's type and size before downloading it -- and some treat
    that as the image being unavailable and drop the preview.

    Only the image routes are widened. Unfurlers GET pages, because they need
    the HTML; it is images they HEAD first. The handlers need no special case:
    uvicorn's h11 suppresses the body of a HEAD response on its own, so they go
    on returning exactly what they returned before.
    """
    for route in app.routes:
        if isinstance(route, APIRoute) and route.path.endswith("image.png"):
            route.methods = set(route.methods) | {"HEAD"}


def create_app(app_settings: AppSettings) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.api_url, app.api_docs_url = resolve_api_urls(app_settings, environment)
        app.app_settings = app_settings

        init_time = dt.datetime.now().astimezone(dt.timezone.utc) - timedelta(seconds=10)

        app.httpx_client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=10.0),
            limits=httpx.Limits(max_keepalive_connections=50, keepalive_expiry=90.0),
            headers={"x-ccdexplorer-key": environment["CCDEXPLORER_API_KEY"]},
        )

        # A copy, not the module-level dict: assigning API_KEY into
        # environment itself added this token to ccdexplorer.env.environment
        # for every component in the process that imports it.
        app.env = dict(environment)
        app.credential_issuers = None
        # base/base.html renders this into every page and the templates
        # append it to their ajax urls. Nothing validates it -- the routes
        # that take it as a path parameter ignore it -- so it is a cache
        # buster, not a credential. uuid1 published the host's MAC address
        # and the moment of generation in the source of every page; uuid4 is
        # random, which is all a cache buster needs.
        app.env["API_KEY"] = str(uuid.uuid4())
        app.labeled_accounts_last_requested = init_time
        app.users_last_requested = init_time
        app.nodes_last_requested = init_time
        app.credential_issuers_last_requested = init_time
        app.consensus_last_requested = init_time
        app.staking_pools_last_requested = init_time
        app.exchange_rates_last_requested = init_time
        app.tags = None
        app.nodes = None
        await read_addresses_if_available(app)

        # Keyed by contract address / CNS token id, i.e. unbounded cardinality
        # for an explorer -- as plain dicts these only ever grew, so every
        # contract ever rendered stayed live (and GC-scanned) for the lifetime
        # of the process. A TTLCache keeps just the working set and evicts the
        # rest.
        #
        # ttl is deliberately well above the 5s freshness check the consumers
        # in dressingroom.py apply themselves: those do .get(key), check the
        # stored timestamp, and then look key up *again* -- so if eviction
        # could happen inside that 5s window the second lookup would raise
        # KeyError. Keeping ttl >> 5s leaves their own check the binding one
        # and makes this purely an eviction bound.
        def _net_ttl_caches():
            return {
                net: TTLCache(maxsize=2_000, ttl=60) for net in ["mainnet", "testnet", "devnet"]
            }

        app.schema_cache = _net_ttl_caches()
        app.token_information_cache = _net_ttl_caches()
        app.cns_domain_cache = _net_ttl_caches()
        # Per-token metadata, keyed by token address -- distinct from
        # token_information_cache above, which is per *contract*. Declared
        # here to sit with its siblings, but utils.token_info_cache_for
        # creates it on demand too, so the transaction page cannot quietly
        # go back to one api call per logged event if this line is lost.
        app.token_address_info_cache = _net_ttl_caches()
        app.blocks_cache = {"mainnet": [], "testnet": [], "devnet": []}
        app.last_finalized_block = {"mainnet": 0, "testnet": 0, "devnet": 0}

        app.transactions_cache = {"mainnet": [], "testnet": [], "devnet": []}
        app.accounts_cache = {"mainnet": [], "testnet": [], "devnet": []}
        app.identity_providers_cache = {"mainnet": {}, "testnet": {}, "devnet": {}}
        app.consensus_cache = {"mainnet": {}, "testnet": {}, "devnet": {}}
        app.consensus_genesis = {"mainnet": None, "testnet": None, "devnet": None}
        app.finalized_history = {
            "mainnet": deque(maxlen=5),
            "testnet": deque(maxlen=5),
            "devnet": deque(maxlen=5),
        }
        app.consensus_prev_branches = {"mainnet": set(), "testnet": set(), "devnet": set()}
        app.new_block_hashes = {"mainnet": set(), "testnet": set(), "devnet": set()}
        # stamped by ajax_consensus_own_page / ajax_consensus_visual on every
        # poll -- repeated_task_get_consensus only does its 0.5s fetch for a
        # net while someone has polled it recently (see CONSENSUS_IDLE_GRACE
        # in home.py); otherwise this job is dead weight against the API
        # 24/7 for a page that's rarely open
        app.consensus_last_seen = {"mainnet": None, "testnet": None, "devnet": None}
        # same, for repeated_task_get_chain_head; stamped by
        # ajax_last_finalized_height
        app.chain_head_last_seen = {"mainnet": None, "testnet": None, "devnet": None}
        # the head block itself, for pollers that want more than its height --
        # the running payday row also shows the head's slot time
        app.chain_head = {"mainnet": None, "testnet": None, "devnet": None}
        # same, for repeated_task_get_home_tables; stamped by ajax_last_blocks
        # and ajax_last_txs
        app.home_tables_last_seen = {"mainnet": None, "testnet": None, "devnet": None}
        app.plt_cache = {"mainnet": {}, "testnet": {}, "devnet": {}}
        app.primed_suspended_cache = {}
        app.staking_pools_cache = {
            "open_for_all": {},
            "closed_for_new": {},
            "closed_for_all": {},
        }
        app.community_labels = None
        app.community_labels_last_requested = init_time
        await repeated_task_get_staking_pools(app)
        await repeated_task_get_accounts_id_providers(app)
        await repeated_task_get_community_labeled_accounts(app)
        scheduler.start()
        # One persistent headless Chromium, reused by every chart-image render
        # (see return_plot_response) -- without this, kaleido launches a brand
        # new Chromium process per render, and enough concurrent renders can
        # exhaust container memory.
        kaleido.start_sync_server()
        # plotly hands kaleido per-call options that a running server ignores,
        # and warns about it on every render. With the warmer redrawing 24
        # charts in two themes every 50 minutes that is around 1,400 identical
        # lines a day, which is enough to bury anything worth reading. Matched
        # on the message so any other kaleido warning still comes through.
        warnings.filterwarnings(
            "ignore",
            message="The kopts argument is ignored if using a server.",
            category=UserWarning,
        )
        try:
            yield
        finally:
            scheduler.shutdown()
            kaleido.stop_sync_server()
            await app.httpx_client.aclose()

    app = FastAPI(
        lifespan=lifespan,
        # Before any handler: `net` is a network, and no parameter is a dot-segment.
        dependencies=[Depends(guard_path_params)],
        # No API docs on the site. This is a server-rendered app, not an API:
        # the documented API is a separate service, and the docs people are
        # meant to read are at docs.ccdexplorer.io.
        #
        # /docs and /redoc were both serving their UI shells with a 200. They
        # looked broken rather than useful only because /openapi.json falls
        # through to the catch-all and returns the site's own HTML, so swagger
        # fetched a page instead of a schema. Looking broken is not the same as
        # being off, and the route inventory is not something to publish by
        # accident.
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        swagger_ui_parameters={"syntaxHighlight.theme": "obsidian"},
        separate_input_output_schemas=False,
        title="ccdexplorer.io",
        summary="ccdexplorer.io.",
        version="1.0.0",
        contact={
            "name": "explorer.ccd on Telegram",
        },
        license_info={
            "name": "Apache 2.0",
            "url": "https://www.apache.org/licenses/LICENSE-2.0.html",
        },
    )
    app.add_middleware(GZipMiddleware, minimum_size=1000)
    app.add_middleware(SiteSessionMiddleware)

    app.mount("/static", StaticFiles(directory=app_settings.static_dir), name="static")

    # --- Lottie website tester -------------------------------------------
    # https://github.com/asweigart/lottie-website-tester is a single HTML file
    # that crawls this site from the visitor's own browser, reporting 404s,
    # page weight and redirect chains. It only works same-origin, so it has to
    # be served from here rather than opened locally.
    #
    # The file is vendored at tools/lottie/lottie.html -- upstream's install is
    # "download it, upload it anywhere on your domain" -- and kept out of the
    # /static mount so this route, not StaticFiles, decides who gets it.
    # `just lottie-update` refreshes it from upstream.
    #
    # Restricted to the site owner, not merely to anyone signed in: this is a
    # crawler with configurable concurrency, and there are hundreds of
    # registered accounts. It must also stay on this origin -- from a subdomain
    # the browser downgrades every check to an opaque no-cors result, so the
    # status codes disappear and with them the point of running it.
    @app.get("/lottie.html", include_in_schema=False)
    async def lottie_tester(request: HTTPRequest) -> Response:
        lottie_file = app_settings.static_dir.parent / "tools" / "lottie" / "lottie.html"
        if not _is_site_owner(getattr(request.state, "user", None)):
            return Response(status_code=404)
        if not lottie_file.is_file():
            return Response(status_code=404)
        return FileResponse(lottie_file, media_type="text/html")

    app.mount(
        "/node", NodeModulesFiles(directory=app_settings.node_modules_dir), name="node_modules"
    )
    app.mount("/addresses", StaticFiles(directory=app_settings.addresses_dir), name="addresses")

    app.state.templates = Jinja2Templates(directory=app_settings.templates_dir)
    app.state.templates = app.state.templates
    app.templates = app.state.templates
    # So the shared chart tile can find the page for whatever plot_name it was
    # given, without every dashboard template having to pass it in.
    app.state.templates.env.globals["spec_for_plot"] = spec_for_plot

    Instrumentator().instrument(app)

    @app.get("/metrics")
    def metrics() -> Response:
        # Create a registry that reads from PROMETHEUS_MULTIPROC_DIR
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)

        data = generate_latest(registry)
        return Response(content=data, media_type=CONTENT_TYPE_LATEST)

    # Registered here, above include_router, because home.router's
    # `/{net}` matches any single segment -- so a /health defined inside it
    # is unreachable. It answered 302 -> /mainnet from the day it was
    # written, and the container healthcheck passed only because urllib
    # follows redirects and rendered the homepage instead.
    #
    # Deliberately touches nothing: no Mongo, no api, no app state. A health
    # route that calls a dependency reports that dependency's health, and a
    # blue/green flip then waits on the wrong thing.
    @app.get("/health", include_in_schema=False)
    def health() -> dict[str, str]:
        return {"status": "ok"}

    # What build is actually answering. /health cannot close this gap: both
    # blue/green colours answer it 200, which is what blue/green means, so it
    # proves a container is alive and nothing about which image it is.
    #
    # BUILD_TAG is baked into the image at docker build time, so this is the
    # container's own account of itself rather than a repeat of what the
    # deployer set. That is what lets the deploy gate assert that the thing it
    # health-checked is the thing it built.
    #
    # Above include_router for the same reason as /health: home.router's
    # `/{net}` would otherwise swallow it.
    @app.get("/version", include_in_schema=False)
    def version() -> dict[str, str]:
        return {"build": BUILD_TAG}

    # ── .well-known ──────────────────────────────────────────────────────
    @app.get("/.well-known/security.txt", include_in_schema=False)
    def security_txt() -> Response:
        body = (
            "Contact: mailto:security@ccdexplorer.io\n"
            "Expires: 2027-08-09T00:00:00.000Z\n"
            "Canonical: https://ccdexplorer.io/.well-known/security.txt\n"
        )
        return Response(content=body, media_type="text/plain")

    @app.get("/security.txt", include_in_schema=False)
    def security_txt_legacy() -> RedirectResponse:
        # RFC 9116 legacy fallback location; the canonical copy lives under
        # /.well-known/.
        return RedirectResponse(url="/.well-known/security.txt", status_code=301)

    @app.get("/.well-known/change-password", include_in_schema=False)
    def well_known_change_password() -> RedirectResponse:
        # https://w3c.github.io/webappsec-change-password-url/ -- lets
        # browsers/password managers deep-link straight to account settings.
        return RedirectResponse(url="/settings/user/overview#account-security", status_code=302)

    add_cors(app)
    # Last, so outermost: what another middleware answers on its own account
    # still leaves through this one.
    app.add_middleware(SecurityHeadersMiddleware)

    app.include_router(home.router)
    app.include_router(transaction.router)
    app.include_router(block.router)
    app.include_router(account.router)
    app.include_router(account_tab_transactions.router)
    app.include_router(account_tab_tokens.router)
    app.include_router(account_tab_locks.router)
    app.include_router(account_tab_validator.router)
    app.include_router(account_pool.router)
    app.include_router(node.router)
    app.include_router(og.router)
    app.include_router(smart_contracts.router)
    app.include_router(smart_contract_tab_tokens.router)
    app.include_router(tools.router)
    app.include_router(projects.router)
    app.include_router(usersv2.router)
    app.include_router(auth.router)
    app.include_router(statistics.router)
    app.include_router(tokens.router)
    app.include_router(nodes.router)
    app.include_router(staking.router)
    app.include_router(smart_wallets.router)
    app.include_router(charts_home.router)
    app.include_router(sc_accounts_growth.router)
    app.include_router(sc_transactions_count.router)
    app.include_router(sc_active_addresses.router)
    app.include_router(sc_holders.router)
    app.include_router(sc_plt_transfers.router)
    app.include_router(sc_agent_registries.router)
    # Last, so a handwritten page still wins the slug over a generated one.
    app.include_router(generated.router)

    allow_head_on_images(app)

    @app.exception_handler(404)
    async def exception_handler_404(request: Request, exc: Exception):
        return request.app.templates.TemplateResponse(
            request,
            "base/error.html",
            {
                # environment, not request.app.env: an error handler that
                # needs app state fails exactly when that state is what went
                # wrong, replacing the real error with one about itself.
                "env": environment,
                "request": request,
                "error": "Can't find the page you are looking for!",
            },
            # Said in the status as well as on the page. TemplateResponse
            # defaults to 200, so every missing page on the site claimed to be
            # one -- which matters more now chart state lives in the path,
            # where a crawler can walk any number of made-up months.
            status_code=404,
        )

    @app.exception_handler(500)
    async def exception_handler_500(request: Request, exc: Exception):
        return request.app.templates.TemplateResponse(
            request,
            "base/error.html",
            {
                "env": environment,
                "request": request,
                "error": "Something's not quite right!",
            },
            # The same omission as the 404 handler above had: TemplateResponse
            # defaults to 200, so every unhandled error on the site reported
            # success. A monitor watching status codes saw none of them, and
            # an htmx swap put the error page where a chart had been as
            # though it had worked.
            status_code=500,
        )

    @scheduler.scheduled_job(
        "interval",
        minutes=PLOT_WARM_INTERVAL_MINUTES,
        args=[app],
        # Shortly after boot as well, so a deploy does not leave every chart
        # cold for whoever arrives first.
        next_run_time=dt.datetime.now(dt.UTC) + dt.timedelta(seconds=30),
    )
    async def repeated_task_warm_plot_images(app: FastAPI):
        """Redraw every chart before its cache entry expires.

        A chart image is a Plotly figure through kaleido: about a second of
        headless Chromium, serialised behind one lock. Cached it is a few
        hundred microseconds, so the only people who ever pay are the ones who
        arrive just after an entry expired -- and the chart bot made that far
        worse, because an inline picker asks Telegram to fetch all eighteen
        thumbnails at once. Eighteen simultaneous cold renders, queued.

        So they are refreshed on a timer instead, a little sooner than they
        expire. It costs about eighteen seconds of kaleido an hour and means
        nobody waits. Each image is evicted immediately before it is
        re-requested, because asking for a cached chart does not redraw it.

        One at a time, deliberately: the render lock is first-come, so a real
        request arriving mid-sweep waits for one redraw rather than all of
        them.
        """
        # Each chart in the one state it opens in, not every window and
        # grouping: that would be 600 renders a sweep instead of 80.
        targets = plot_warm_targets(app)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://plot-warmer", timeout=180.0
        ) as client:
            warmed = 0
            # Both themes: the site asks for dark and the chart bot asks for
            # light, and they are separate cache entries. Warming only one
            # leaves the other paying a cold render on first use, which is
            # exactly the wait this job exists to remove.
            wanted = [(path, params, theme) for path, params in targets for theme in PLOT_THEMES]
            for path, params, theme in wanted:
                query = {**params, "theme": theme}
                try:
                    # Not evicted first. Clearing the entry and then drawing its
                    # replacement left the chart blank for the length of a
                    # render, and the render lock is global, so a reader
                    # arriving then waited for a redraw nobody asked them to
                    # pay for. forcing_plot_render redraws and overwrites, so
                    # the old image is served until the new one exists.
                    with forcing_plot_render():
                        response = await client.get(path, params=query)
                except Exception as error:  # a cold chart is not worth an outage
                    print(f"plot warmer: {path} [{theme}] failed ({error})")
                    continue
                if response.status_code == 200:
                    warmed += 1
                else:
                    print(f"plot warmer: {path} [{theme}] returned {response.status_code}")
        print(f"plot warmer: {warmed}/{len(wanted)} chart images warm")

    @scheduler.scheduled_job("interval", seconds=5, args=[app])
    async def repeated_task_get_blocks_and_transactions(app: FastAPI):
        """Keep the home page's caches warm for whoever arrives next.

        While someone is actually on the home page, repeated_task_get_home_tables
        is refreshing the same two caches every 2s -- doing it again here would
        just be a second fetch of what was read a moment ago.
        """
        now = dt.datetime.now().astimezone(dt.timezone.utc)
        for net in ["mainnet", "testnet", "devnet"]:
            last_seen = app.home_tables_last_seen[net]
            if (
                last_seen is not None
                and (now - last_seen).total_seconds() <= HOME_TABLES_IDLE_GRACE_SECONDS
            ):
                continue
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/blocks/last/50", app.httpx_client
            )
            app.blocks_cache[net] = api_result.return_value if api_result.ok else None
            app.last_finalized_block[net] = (
                app.blocks_cache[net][0]["height"] if app.blocks_cache[net] else 0
            )
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/transactions/last/50", app.httpx_client
            )
            app.transactions_cache[net] = api_result.return_value if api_result.ok else []

    @scheduler.scheduled_job("interval", seconds=2, args=[app])
    async def repeated_task_get_home_tables(app: FastAPI):
        """Refresh the home page's panels at the cadence the page polls them.

        The baseline job above runs every 5s, so a 2s poll re-rendered the same
        ten blocks twice and then jumped three. Ten rows rather than fifty --
        that is all either panel renders -- and only for nets someone is on.
        """
        now = dt.datetime.now().astimezone(dt.timezone.utc)
        for net in ["mainnet", "testnet", "devnet"]:
            last_seen = app.home_tables_last_seen[net]
            if (
                last_seen is None
                or (now - last_seen).total_seconds() > HOME_TABLES_IDLE_GRACE_SECONDS
            ):
                continue
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/blocks/last/10", app.httpx_client
            )
            if api_result.ok and api_result.return_value:
                app.blocks_cache[net] = api_result.return_value
                app.last_finalized_block[net] = api_result.return_value[0]["height"]
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/transactions/last/10", app.httpx_client
            )
            if api_result.ok and api_result.return_value:
                app.transactions_cache[net] = api_result.return_value

    @scheduler.scheduled_job("interval", seconds=1, args=[app])
    async def repeated_task_get_chain_head(app: FastAPI):
        """Keep last_finalized_block fresh for the pollers that read it.

        repeated_task_get_blocks_and_transactions also sets it, but only every
        5s, so anything polling it faster than that sees the same height four
        times and then a jump of four. This asks for one block instead of
        fifty, and only for nets someone is actually watching.
        """
        now = dt.datetime.now().astimezone(dt.timezone.utc)
        for net in ["mainnet", "testnet", "devnet"]:
            last_seen = app.chain_head_last_seen[net]
            if (
                last_seen is None
                or (now - last_seen).total_seconds() > CHAIN_HEAD_IDLE_GRACE_SECONDS
            ):
                continue
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/{net}/blocks/last/1", app.httpx_client
            )
            if api_result.ok and api_result.return_value:
                head = api_result.return_value[0]
                app.chain_head[net] = head
                app.last_finalized_block[net] = head["height"]

    @scheduler.scheduled_job("interval", seconds=0.5, args=[app])
    async def repeated_task_get_consensus(app: FastAPI):
        now = dt.datetime.now().astimezone(dt.timezone.utc)
        for net in ["mainnet", "testnet", "devnet"]:
            last_seen = app.consensus_last_seen[net]
            if (
                last_seen is None
                or (now - last_seen).total_seconds() > CONSENSUS_IDLE_GRACE_SECONDS
            ):
                # nobody has polled a consensus page for this net recently --
                # skip the fetch rather than hitting the API every 0.5s for
                # an empty room
                continue
            await refresh_consensus_cache(app, net)

    @scheduler.scheduled_job("interval", seconds=60, args=[app])
    async def repeated_task_get_community_labeled_accounts(app: FastAPI):
        try:
            print("community labeled accounts update...")
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/mainnet/misc/community-labeled-accounts", app.httpx_client
            )
            app.community_labels = api_result.return_value if api_result.ok else None

            app.community_labels_last_requested = dt.datetime.now().astimezone(dt.timezone.utc)
        except httpx.HTTPError:
            app.community_labels = None

    @scheduler.scheduled_job("interval", seconds=60, args=[app])
    async def repeated_task_get_accounts_id_providers(app: FastAPI):
        for net in ["mainnet", "testnet", "devnet"]:
            try:
                api_result = await get_url_from_api(
                    f"{app.api_url}/v2/{net}/accounts/last/50", app.httpx_client
                )
                app.accounts_cache[net] = api_result.return_value if api_result.ok else []

                # First in the cycle, and on its own. The address map is a
                # boot-time snapshot and this is the only thing that keeps it
                # current, but it used to sit at the bottom of this block --
                # below an identity-providers call whose `continue` on a None
                # answer skipped it outright, and below every line that could
                # raise into the net-wide `except` further down. A top-up that
                # silently stops leaves every account created since boot
                # rendering as an address instead of an index, because
                # from_address_to_index has no other way to learn one.
                for account_ in app.accounts_cache[net] or ():
                    try:
                        account_info: CCD_AccountInfo = CCD_AccountInfo(**account_["account_info"])
                    except Exception as error:  # noqa: BLE001
                        # One unparseable account costs that account, not the
                        # rest of the net's new ones behind it in the list.
                        print(f"{net}: skipped an account in the map top-up: {error}")
                        continue
                    if account_info.address[:29] not in app.addresses_to_indexes[net]:
                        add_account_info_to_cache(account_info, app, net)

                identity_providers = {}
                api_result = await get_url_from_api(
                    f"{app.api_url}/v2/{net}/misc/identity-providers",
                    app.httpx_client,
                )
                if api_result.return_value is None:
                    continue
                for id in api_result.return_value:  # type: ignore
                    if not isinstance(id, dict):
                        # a malformed entry (e.g. a flaky devnet returning an
                        # error payload instead of a list) shouldn't blow up
                        # the whole cache refresh for this net
                        continue
                    id = CCD_IpInfo(**id)
                    identity_providers[str(id.identity)] = {
                        "ip_identity": id.identity,
                        "ip_description": id.description.name,
                    }

                app.identity_providers_cache[net] = identity_providers if api_result.ok else None

                api_result = await get_url_from_api(
                    f"{app.api_url}/v2/{net}/plts/overview", app.httpx_client
                )
                # Keep plt_cache[net] a dict even when there's no PLT data yet
                # (e.g. a 404 "Can't list tokens on {net}" for a net with none
                # indexed) -- consumers do plt_cache[net].get(...)/`in` checks
                # and would crash on None.
                app.plt_cache[net] = api_result.return_value if api_result.ok else {}
                if not api_result.ok:
                    print(f"ERROR: {api_result.return_value}")
            except Exception as error:
                # one network's failure shouldn't stop the others from refreshing
                print(f"ERROR in repeated_task_get_accounts_id_providers for {net}: {error}")

    @scheduler.scheduled_job("interval", seconds=5 * 60, args=[app])
    async def repeated_task_get_staking_pools(app: FastAPI):
        print("Staking pools cache + primed suspended cache...")

        temp_dict = {}
        for status in ["open_for_all", "closed_for_new", "closed_for_all"]:
            api_result = await get_url_from_api(
                f"{app.api_url}/v2/mainnet/accounts/paydays/pools/{status}",
                app.httpx_client,
            )

            temp_dict[status] = api_result.return_value if api_result.ok else {}

        all_pool_with_status = []
        for status in ["open_for_all", "closed_for_all", "closed_for_new"]:
            for pool_id, pool in temp_dict.get(status, {}).items():  # use [] if it's a list
                pool_with_status = {**pool, "status": status}
                all_pool_with_status.append(pool_with_status)

        app.staking_pools_cache = all_pool_with_status

        api_result = await get_url_from_api(
            f"{app.api_url}/v2/mainnet/accounts/validators/primed-suspended",
            app.httpx_client,
        )
        app.primed_suspended_cache = api_result.return_value if api_result.ok else {}

        print("Staking pools cache + primed suspended cache updated.")

        app.templates.env.filters["datetime_format_day_only_from_ms_timestamp"] = (
            datetime_format_day_only_from_ms_timestamp  # noqa: F405
        )
        app.templates.env.filters["datetime_format_normal_from_ms_timestamp"] = (
            datetime_format_normal_from_ms_timestamp  # noqa: F405
        )
        app.templates.env.filters["datetime_format_day_only"] = datetime_format_day_only  # noqa: F405

        app.templates.env.filters["hex_to_rgba"] = hex_to_rgba  # noqa: F405
        app.templates.env.filters["token_value_no_decimals"] = token_value_no_decimals  # noqa: F405
        app.templates.env.filters["uptime"] = uptime  # noqa: F405
        # The token heading and the tabulator tables must agree on what a token
        # is called; one helper, used by both.
        app.templates.env.globals["token_display_name"] = token_display_name  # noqa: F405
        app.templates.env.filters["short_url"] = short_url  # noqa: F405
        app.templates.env.filters["safe_url"] = safe_url  # noqa: F405
        app.templates.env.filters["round_x_decimal_with_comma"] = round_x_decimal_with_comma  # noqa: F405
        app.templates.env.filters["round_x_decimal_no_comma"] = round_x_decimal_no_comma  # noqa: F405
        app.templates.env.filters["lottery_power"] = lottery_power  # noqa: F405
        app.templates.env.filters["datetime_delta_format_since"] = datetime_delta_format_since  # noqa: F405
        app.templates.env.filters["datetime_delta_format_between_dates"] = (
            datetime_delta_format_between_dates  # noqa: F405
        )
        app.templates.env.filters["millify"] = millify  # noqa: F405
        app.templates.env.filters["datetime_delta_format_since_parse"] = (
            datetime_delta_format_since_parse  # noqa: F405
        )
        app.templates.env.filters["datetime_delta_format_until"] = datetime_delta_format_until  # noqa: F405
        app.templates.env.filters["instance_link_from_str"] = instance_link_from_str  # noqa: F405

        app.templates.env.filters["split_into_url_slug"] = split_into_url_slug  # noqa: F405
        app.templates.env.filters["token_amount_using_decimals"] = token_amount_using_decimals  # noqa: F405
        app.templates.env.filters["token_amount_using_decimals_rounded"] = (
            token_amount_using_decimals_rounded  # noqa: F405
        )
        app.templates.env.filters["from_address_to_index"] = from_address_to_index  # noqa: F405
        app.templates.env.filters["apy_perc"] = apy_perc  # noqa: F405

        app.templates.env.filters["cooldown_string"] = cooldown_string  # noqa: F405
        app.templates.env.filters["datetime_regular"] = datetime_regular  # noqa: F405
        app.templates.env.filters["datetime_regular_parse"] = datetime_regular_parse  # noqa: F405
        app.templates.env.filters["micro_ccd_display"] = micro_ccd_display  # noqa: F405
        app.templates.env.filters["tx_type_translator"] = tx_type_translator  # noqa: F405
        app.templates.env.filters["x402"] = x402_for_tx  # noqa: F405
        app.templates.env.filters["account_link"] = account_link  # noqa: F405
        app.templates.env.filters["block_height_link"] = block_height_link  # noqa: F405
        app.templates.env.filters["block_hash_link"] = block_hash_link  # noqa: F405
        app.templates.env.filters["tx_hash_link"] = tx_hash_link  # noqa: F405
        app.templates.env.filters["shorten_address"] = shorten_address  # noqa: F405
        app.templates.env.filters["micro_ccd_no_decimals"] = micro_ccd_no_decimals  # noqa: F405
        app.templates.env.filters["expectation_view"] = expectation_view  # noqa: F405
        app.templates.env.filters["format_preference_key"] = format_preference_key  # noqa: F405
        app.templates.env.filters["user_string"] = user_string  # noqa: F405
        app.templates.env.filters["split_contract_into_url_slug_and_token_id"] = (
            split_contract_into_url_slug_and_token_id  # noqa: F405
        )
        app.templates.env.filters["none"] = none  # noqa: F405
        app.templates.env.filters["account_label_on_index_for_label"] = (
            account_label_on_index_for_label  # noqa: F405
        )
        app.templates.env.filters["datetime_delta_format_schedule_node"] = (
            datetime_delta_format_schedule_node  # noqa: F405
        )
        app.templates.env.filters["datetime_delta_format_uptime"] = datetime_delta_format_uptime  # noqa: F405
        app.templates.env.filters["is_account_address"] = is_account_address  # noqa: F405

    return app
