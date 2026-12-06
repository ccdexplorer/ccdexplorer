import os
import json
import re
import sys
import ast
from dotenv import load_dotenv


load_dotenv()

LIVE_PORT = os.environ.get("LIVE_PORT", "")
BRANCH = os.environ.get("BRANCH", "dev")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "prod")
# The short sha this image was built from, baked in at docker build time by
# build-projects.yml -- not set at deploy time, which is the whole point. The
# blue/green pipeline needs to ask a running container which build it is, and
# an answer the deployer supplied would only repeat what the deployer already
# believed. "unknown" means the image was built outside that workflow.
BUILD_TAG = os.environ.get("BUILD_TAG", "unknown")
NOTIFIER_API_TOKEN = os.environ.get("NOTIFIER_API_TOKEN")
SITE_URL = os.environ.get("SITE_URL")
API_TOKEN = os.environ.get("API_TOKEN", "api_token")
# The chart bot is a second Telegram bot with its own token: it answers inline
# queries in other people's chats, which the notification bot must never do.
CHART_BOT_TOKEN = os.environ.get("CHART_BOT_TOKEN", "")
FASTMAIL_TOKEN = os.environ.get("FASTMAIL_TOKEN")
CCDEXPLORER_API_KEY = os.environ.get("CCDEXPLORER_API_KEY")
COIN_MARKET_CAP_API_KEY = os.environ.get("COIN_MARKET_CAP_API_KEY")
FALLBACK_URI = os.environ.get("FALLBACK_URI")
MONGO_URI = os.environ.get("MONGO_URI")
# Optional, narrower-scoped credentials for devnet-only tooling (e.g. rebuild_devnet.py),
# so a Mongo user restricted to just the concordium_devnet database can be used instead
# of the shared MONGO_URI that other services need broad mainnet/testnet/devnet access with.
DEVNET_MONGO_URI = os.environ.get("DEVNET_MONGO_URI", MONGO_URI)
# Separate Mongo instance the test suite points at, so pytest runs never
# contend with production for connections on the shared MONGO_URI host.
TEST_MONGO_URI = os.environ.get("TEST_MONGO_URI", MONGO_URI)
# Overrides the read preference MongoDB()/MongoMotor() use (see
# mongodb/core.py's nearest= handling). Only meant to be set by the test
# harness, when TEST_MONGO_URI points at a replica-set secondary that would
# otherwise reject PRIMARY-affinity reads server-side (NotPrimaryError).
# One of: primary, primaryPreferred, secondary, secondaryPreferred, nearest.
MONGO_READ_PREFERENCE = os.environ.get("MONGO_READ_PREFERENCE")
# Per-client connection pool ceiling. pymongo defaults to 100, and we build a
# client per deployable (~27 of them, most running per-net), so the fleet's
# theoretical demand ran into the thousands against a mongod that caps
# connections at ~80% of its file descriptor limit. Most of these clients are
# serial workers that never need anywhere near 100 concurrent sockets.
MONGO_MAX_POOL_SIZE = int(os.environ.get("MONGO_MAX_POOL_SIZE", "20"))
ADMIN_CHAT_ID = os.environ.get("ADMIN_CHAT_ID")
# An apprise `bark://` url for iOS push, used only by Tooter.critical() -- the
# alerts that mean something is down, not the ones that mean something is
# worth reading. It carries a device key, so it is a secret and lives in the
# environment like every other token here.
#
# Unset is the normal case: most of the ~20 deployables that embed tooter have
# no business paging anyone, and an unset value makes critical() behave exactly
# like the telegram-only alert it replaced. Only the services that watch the
# estate need it. Format, whole thing in one variable because apprise parses
# it: bark://<host>/<device-key> (barks:// for https).
BARK_URL = os.environ.get("BARK_URL", "")
# A nightly window in which Bark stays silent. A critical alert is built to
# defeat Do Not Disturb, so the phone cannot silence it and the window has to
# be honoured in Tooter.bark(). Telegram is unaffected: it obeys silent mode
# already and is the record of what the estate did overnight.
#
# The zone is explicit rather than taken from the host, because almost none of
# these containers set TZ and so run on UTC -- an hour behind Amsterdam in
# winter and two in summer. Blank either end to page at any hour.
BARK_QUIET_START = os.environ.get("BARK_QUIET_START", "23:00")
BARK_QUIET_END = os.environ.get("BARK_QUIET_END", "06:00")
BARK_QUIET_TZ = os.environ.get("BARK_QUIET_TZ", "Europe/Amsterdam")
MAILTO_LINK = os.environ.get("MAILTO_LINK")
MAILTO_USER = os.environ.get("MAILTO_USER")
API_NET = os.environ.get("API_NET", "mainnet")
API_URL = os.environ.get("API_URL")
# Where a process fetches the api from, as opposed to the api a visitor is
# shown. On ccd-100 the site reaches the api over the WireGuard address
# instead of its own public hostname, which saves a TLS handshake and a
# round trip out to the internet and back for every call a page makes.
# Unset, it is API_URL, so nothing changes for anything that does not set it.
API_URL_INTERNAL = os.environ.get("API_URL_INTERNAL") or API_URL
LOGIN_SECRET = os.environ.get("LOGIN_SECRET")
API_KEY_HEADER = "x-ccdexplorer-key"
API_CODEX_KEY = os.environ.get("API_CODEX_KEY")
API_ACCOUNT_TESTNET = "4NkwL9zPsZF6Y8VDztVtBv38fmgoY8GneDsGZ6zRpTZJgyX29E"
API_ACCOUNT_MAINNET = "3GjqwYXv5sGY1QZdhx3uBdNz1LWUofQAn4tyV6wQu8cg9592Ur"
if not os.environ.get("GRPC_MAINNET"):
    GRPC_MAINNET = []
else:
    GRPC_MAINNET = ast.literal_eval(os.environ["GRPC_MAINNET"])

if not os.environ.get("GRPC_TESTNET"):
    GRPC_TESTNET = []
else:
    GRPC_TESTNET = ast.literal_eval(os.environ["GRPC_TESTNET"])

if not os.environ.get("GRPC_DEVNET"):
    # Falls back to the last-known devnet host; devnets rotate frequently, so
    # override via GRPC_DEVNET whenever Concordium spins up a new one.
    GRPC_DEVNET = [{"host": "--secure--grpc.devnet-p11-2.concordium.com", "port": 20000}]
else:
    GRPC_DEVNET = ast.literal_eval(os.environ["GRPC_DEVNET"])
RUN_ON_NET = os.environ.get("RUN_ON_NET", "mainnet")
RUN_LOCAL_STR = os.environ.get("RUN_LOCAL_STR", "local")
REDIS_URL = os.environ.get("REDIS_URL")
SENTRY_DSN = os.environ.get("SENTRY_DSN")


def sentry_dsn(dsn: str | None) -> str | None:
    """`dsn`, or None when Sentry must stay off.

    Every sentry_sdk.init in this repo routes its DSN through here, so there is
    one place that knows when reporting is unwanted -- and no call site can be
    switched off only by an environment variable it happens to read. A test run
    in a container once created 77 issues on the celery project because
    celery_app/core.py passed a DSN written into its own source straight to
    init: SENTRY_DSN="" could not reach it, and one import armed the process
    global excepthook.

    Two signals, because neither covers the other:

    * SENTRY_DISABLED is an environment variable, so a subprocess inherits it.
      That matters -- a pytest collection failure is reported from a separate
      interpreter, which has no pytest in its own sys.modules.
    * `pytest in sys.modules` needs no cooperation from whoever started the
      process, so it holds for a test run that never loads our conftest.

    Returns "" when off, not None. This is the part that is easy to get wrong:
    sentry_sdk.init(dsn=None) falls back to reading the SENTRY_DSN environment
    variable itself and comes up live, so None does not disable anything in a
    container that has one set. An empty string blocks that fallback and leaves
    the client with no transport, which is what actually stops events leaving.

    When reporting is wanted, `dsn` is handed back untouched -- including None,
    so the SDK's own behaviour is unchanged where a call site relies on it.
    """
    if os.environ.get("SENTRY_DISABLED") == "1":
        return ""
    if "pytest" in sys.modules:
        return ""
    return dsn


def sentry_dsn_from_env(name: str) -> str | None:
    """The DSN in environment variable `name`, or "" -- off -- if there is none.

    A DSN does not belong in source. Two were written into this public
    repository, and anyone who ran the code anywhere reported into the project
    as `production` (two issues on 2026-11-21 came from a machine running a
    copy from /tmp). Read from the environment, a copy of the code with no DSN
    reports nowhere.

    Absent is "", not None, for the reason `sentry_dsn` gives: None lets the
    SDK read SENTRY_DSN itself, which a container with another service's DSN
    would obey. And absent is announced: a service that quietly stopped
    reporting looks exactly like a healthy one.
    """
    dsn = os.environ.get(name, "").strip()
    if not dsn:
        if os.environ.get("SENTRY_DISABLED") != "1" and "pytest" not in sys.modules:
            print(f"Sentry is off: {name} is not set.", flush=True)
        return ""
    return sentry_dsn(dsn)


SENTRY_ENVIRONMENT = os.environ.get("SENTRY_ENVIRONMENT")
HEARTBEAT_PROGRESS_DOCUMENT_ID = os.environ.get(
    "HEARTBEAT_PROGRESS_DOCUMENT_ID", "heartbeat_last_processed_block"
)
HEARTBEAT_SPECIAL_PURPOSE = os.environ.get(
    "HEARTBEAT_SPECIAL_PURPOSE", "special_purpose_block_request"
)
MAX_BLOCKS_PER_RUN = int(os.environ.get("MAX_BLOCKS_PER_RUN", 100))
# Bounds how many gRPC calls heartbeat fires concurrently when fetching block
# info / special events for a batch of blocks, instead of one-at-a-time.
# Kept conservative by default since smaller nodes (e.g. devnet) can return
# RESOURCE_EXHAUSTED ("Too many concurrent requests") under higher fan-out;
# bump it via the env var for beefier mainnet/testnet nodes if desired.
HEARTBEAT_FETCH_CONCURRENCY = int(os.environ.get("HEARTBEAT_FETCH_CONCURRENCY", 20))
DEBUG = False if os.environ.get("DEBUG", False) == "False" else True
BLOCK_COUNT_SPECIALS_CHECK = int(os.environ.get("BLOCK_COUNT_SPECIALS_CHECK", 2000))
TX_REQUEST_LIMIT_DISPLAY = int(os.environ.get("TX_REQUEST_LIMIT_DISPLAY", 4999))
COIN_API_KEY = os.environ.get("COIN_API_KEY")
# Set in the recurring stack since before this was read anywhere. CoinGecko
# throttles keyless callers hard, which is what made the spot job fail.
COIN_GECKO_API_KEY = os.environ.get("COIN_GECKO_API_KEY")
REPO_DIR = os.environ.get("REPO_DIR", "/Users/sander/Developer/open_source/ccdexplorer-accounts")
ON_SERVER = os.environ.get("ON_SERVER", False)

environment = {
    "SITE_URL": SITE_URL,
    "CCDEXPLORER_API_KEY": CCDEXPLORER_API_KEY,
    "API_ACCOUNT_TESTNET": API_ACCOUNT_TESTNET,
    "API_ACCOUNT_MAINNET": API_ACCOUNT_MAINNET,
    "API_NET": API_NET,
    "API_URL": API_URL,
    "API_URL_INTERNAL": API_URL_INTERNAL,
    "SENTRY_ENVIRONMENT": SENTRY_ENVIRONMENT,
    "REDIS_URL": REDIS_URL,
    "SENTRY_DSN": SENTRY_DSN,
    "TX_REQUEST_LIMIT_DISPLAY": TX_REQUEST_LIMIT_DISPLAY,
    "NET": "mainnet",
    "ENVIRONMENT": ENVIRONMENT,
    "BUILD_TAG": BUILD_TAG,
}


# --- What Sentry is told about a request ----------------------------------- #
# Identity tokens, reset and verification tokens, login codes and API keys all
# travel in url paths in this codebase, so a trace carried them to a third
# party for as long as it was kept -- and sampling was 100%.

#: A fraction of requests is plenty to see what is slow; the rest only costs.
DEFAULT_TRACES_SAMPLE_RATE = 0.1


def sentry_traces_sample_rate() -> float:
    """Share of requests to trace: SENTRY_TRACES_SAMPLE_RATE, else a tenth.

    A value that is not a number between 0 and 1 falls back to the default
    rather than stopping the process from starting over a monitoring setting.
    """
    raw = os.environ.get("SENTRY_TRACES_SAMPLE_RATE", "")
    try:
        rate = float(raw)
    except ValueError:
        return DEFAULT_TRACES_SAMPLE_RATE
    return rate if 0.0 <= rate <= 1.0 else DEFAULT_TRACES_SAMPLE_RATE


_MASK = "***"
_UUID = re.compile(r"(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
#: Auth routes whose next path segment is a secret, whatever shape it has.
_SECRET_SEGMENT = re.compile(
    r"(/(?:verify-email|verify|reset-password|reset-password-action)/)[^/?#\s]+"
)
_SECRET_QUERY_KEYS = {
    "token",
    "code",
    "key",
    "api_key",
    "apikey",
    "access_token",
    "password",
    "secret",
}
_URL = re.compile(r"https?://[^\s\"'<>]+")


def _mask_query(query: str) -> str:
    parts = []
    for pair in query.split("&"):
        name, sep, value = pair.partition("=")
        parts.append(f"{name}={_MASK}" if sep and name.lower() in _SECRET_QUERY_KEYS else pair)
    return "&".join(parts)


def scrub_url(url: str) -> str:
    """`url` with every secret it carries replaced.

    A uuid anywhere in the path (identity tokens and API keys are uuids), the
    segment after the auth routes that carry a token or code, the code after
    a leading /token/, and the value of any secret-named query parameter.
    Account addresses and ordinary parameters are left as they are, so
    traces still group and read.
    """
    base, qmark, query = url.partition("?")
    query, hmark, fragment = query.partition("#") if qmark else ("", "", "")
    if not qmark:
        base, hmark, fragment = base.partition("#")
    base = _UUID.sub(_MASK, base)
    base = _SECRET_SEGMENT.sub(lambda m: m.group(1) + _MASK, base)
    scheme_end = base.find("://")
    path_start = base.find("/", scheme_end + 3) if scheme_end != -1 else 0
    if base[path_start:].startswith("/token/"):
        head = base[: path_start + len("/token/")]
        rest = base[path_start + len("/token/") :]
        base = head + _MASK + rest[len(rest.split("/", 1)[0]) :]
    out = base
    if qmark:
        out += "?" + _mask_query(_UUID.sub(_MASK, query))
    if hmark:
        out += "#" + fragment
    return out


def _scrub_text(text: str) -> str:
    return _URL.sub(lambda m: scrub_url(m.group(0)), text)


def _scrub_any(node):
    if isinstance(node, str):
        return _scrub_text(node)
    if isinstance(node, dict):
        return {k: _scrub_any(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_scrub_any(v) for v in node]
    return node


#: A header or field whose value is a secret: the whole name, or its last
#: `_`/`-`/`.`-separated part. So x-ccdexplorer-key, session_token and
#: current_password are masked, and token_id and token_address are not.
_SECRET_NAME = re.compile(
    r"(?i)(?:^|[_\-.])(?:token|password|passwd|secret|key|apikey|code|cookie|authorization|session)$"
)


def _mask_named(node):
    """Every value under a secret-looking name masked, at any depth."""
    if isinstance(node, dict):
        return {
            k: (_MASK if isinstance(k, str) and _SECRET_NAME.search(k) else _mask_named(v))
            for k, v in node.items()
        }
    if isinstance(node, list):
        # Headers sometimes come as [name, value] pairs.
        if len(node) == 2 and isinstance(node[0], str) and _SECRET_NAME.search(node[0]):
            return [node[0], _MASK]
        return [_mask_named(v) for v in node]
    return node


def _mask_body(data):
    """A request body, as a dict, json text or a form, with secrets masked."""
    if isinstance(data, str):
        try:
            parsed = json.loads(data)
        except ValueError:
            parsed = None
        if isinstance(parsed, (dict, list)):
            return _mask_named(parsed)
        if "=" in data:
            pairs = []
            for pair in data.split("&"):
                name, sep, _ = pair.partition("=")
                pairs.append(f"{name}={_MASK}" if sep and _SECRET_NAME.search(name) else pair)
            return "&".join(pairs)
        return data
    return _mask_named(data)


def _drop_frame_vars(node) -> None:
    """Remove the local variables from every stack frame in place.

    A frame's locals are whatever the code held -- a user document with its
    token, a notifier call with the bot token in its url -- and no name-based
    mask can find a secret inside a repr. The frames themselves stay.
    """
    if isinstance(node, dict):
        frames = node.get("frames")
        if isinstance(frames, list):
            for frame in frames:
                if isinstance(frame, dict):
                    frame.pop("vars", None)
        for value in node.values():
            _drop_frame_vars(value)
    elif isinstance(node, list):
        for value in node:
            _drop_frame_vars(value)


def scrub_sentry_event(event, hint):
    """before_send / before_send_transaction: secrets out of what is sent.

    Walks the places a url ends up -- the request, every span, breadcrumbs and
    the trace context -- rather than naming fields, so a span attribute added
    by a later SDK version is covered too. Headers, bodies, extra data and
    contexts are masked by name as well: the internal key travels in a
    header and session tokens and passwords in json bodies, none of them in
    a url. Stack frames lose their local variables.
    """
    request = event.get("request")
    if isinstance(request, dict):
        scrubbed = _scrub_any(request)
        query = scrubbed.get("query_string")
        if isinstance(query, str):
            scrubbed["query_string"] = _mask_query(_UUID.sub(_MASK, query))
        if "headers" in scrubbed:
            scrubbed["headers"] = _mask_named(scrubbed["headers"])
        if "data" in scrubbed:
            scrubbed["data"] = _mask_body(scrubbed["data"])
        if "cookies" in scrubbed:
            scrubbed["cookies"] = _MASK
        event["request"] = scrubbed
    for part in ("spans", "breadcrumbs", "contexts", "extra", "tags"):
        if part in event:
            event[part] = _scrub_any(event[part])
    for part in ("contexts", "extra", "tags"):
        if part in event:
            event[part] = _mask_named(event[part])
    for part in ("exception", "threads"):
        if part in event:
            _drop_frame_vars(event[part])
    return event
