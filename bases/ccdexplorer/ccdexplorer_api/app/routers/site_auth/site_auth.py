"""Email/password authentication endpoints for the public site (SiteUser).

These mirror the API-account auth flow in ``routers/auth/auth.py`` but operate on
the unified :class:`SiteUser` stored in ``users_v2_prod``. The site
(`ccdexplorer_site`) has no database or email access of its own, so all hashing,
persistence and email sending happens here; the site only calls these endpoints
and sets the ``access-token`` cookie with the returned ``token``.
"""

# pyright: reportOptionalMemberAccess=false
# pyright: reportOptionalSubscript=false
# pyright: reportAttributeAccessIssue=false
import asyncio
import datetime as dt
import html
import json
from typing import Optional
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, Security
from fastapi.responses import JSONResponse
from fastapi.security.api_key import APIKeyHeader
from pydantic import BaseModel, field_validator
from pymongo import ReplaceOne
from pymongo.collation import Collation

from ccdexplorer.ccdexplorer_api.app.ratelimiting import require_internal_api_auth
from ccdexplorer.ccdexplorer_api.app.security import hash_password, verify_password
from ccdexplorer.ccdexplorer_api.app.state_getters import (
    get_mongo_motor,
    site_users_collection_name,
)
from ccdexplorer.env import API_KEY_HEADER as API_KEY_HEADER_NAME
from ccdexplorer.env import environment
from ccdexplorer.site_user.login_codes import (
    LoginCodePurpose,
    code_document,
    expired_filter,
    is_live,
    new_code,
    redeem_filter,
)
from ccdexplorer.mongodb import CollectionsUtilities, MongoMotor
from ccdexplorer.site_user import SiteUser
from ccdexplorer.tooter import is_acceptable_email_address

# ``require_internal_api_auth`` lets in the site's own key and no other: 401
# for a key that is not registered, 403 for a customer's. The per-endpoint
# ``Security(API_KEY_HEADER)`` below only checks that the header is *present*,
# so this router-level dependency is what actually authenticates these
# server-to-server auth endpoints.
router = APIRouter(
    prefix="/site-auth",
    tags=["Site Auth"],
    include_in_schema=False,
    dependencies=[Depends(require_internal_api_auth)],
)
API_KEY_HEADER = APIKeyHeader(name=API_KEY_HEADER_NAME)

SITE_URL = environment["SITE_URL"]


def _site_link(path: str) -> str:
    """An absolute link back to the site, for use in an email.

    SITE_URL is read from this process's environment, and it has been absent
    from the API's environment while present in the site's. Nothing failed:
    the f-strings below interpolated None, and users were emailed links to
    "None/auth/verify-email/<token>", which is what a white page at the URL
    "None" looks like when the mail client resolves it.

    A setting that is missing must not reach someone's inbox, so this raises
    rather than formatting whatever it was given.
    """
    base = (SITE_URL or "").strip()
    if not base:
        raise RuntimeError(
            "SITE_URL is not set in this process's environment, so links back "
            "to the site cannot be built. Set it wherever the API is deployed."
        )
    return f"{base.rstrip('/')}/{path.lstrip('/')}"


# --- Brute-force / abuse throttling (fixed window, Redis-backed) ------------- #
# The site proxies every call under one shared API key, so the real client IP is
# not visible here; the target email is the meaningful throttle key. All helpers
# fail open if Redis is unavailable so authentication never hard-breaks.
def _client_ip(request: Request) -> str:
    """The browser's address, as the site reported it.

    request.client is always the site here: every call arrives from one host
    under one shared API key, so the peer address is the same for everybody
    and useless as a throttle key. The site sends the real one in X-Client-IP.

    A forwarded header is forgeable, and a caller holding an API key could put
    anything in it. That is accepted deliberately: this is a second key
    alongside the email one, there to make spreading an attack across many
    accounts cost something. It is not an authorization decision, and nothing
    is granted on the strength of it.
    """
    forwarded = request.headers.get("x-client-ip", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else ""


LOGIN_MAX_ATTEMPTS = 10  # failed logins per email...
LOGIN_WINDOW_SECONDS = 15 * 60  # ...within 15 minutes
EMAIL_MAX_PER_WINDOW = 5  # reset/registration emails per email...
EMAIL_WINDOW_SECONDS = 60 * 60  # ...within 1 hour

# The same two windows, keyed on the caller instead of the target. Set well
# above what a household or an office behind one NAT gets through in normal
# use, because the point is not to bound one account -- the per-email limits
# already do that -- but to stop one caller working through a list of
# addresses at ten attempts each.
LOGIN_MAX_ATTEMPTS_PER_IP = 50
EMAIL_MAX_PER_IP = 20


def _throttle_key(bucket: str, key: str) -> str:
    return f"site-auth-throttle:{bucket}:{(key or '').strip().lower()}"


async def _too_many_attempts(request: Request, bucket: str, key: str, limit: int) -> bool:
    """Return True once `key` has reached `limit` within the current window."""
    if not key:
        return False
    try:
        value = await request.app.r.get(_throttle_key(bucket, key))
        current = int(value) if value is not None else 0
    except Exception:
        return False  # Redis down → don't lock users out
    return current >= limit


async def _record_attempt(request: Request, bucket: str, key: str, window_seconds: int) -> None:
    """Increment the counter for `key`, giving it the window's TTL if it has none.

    EXPIRE NX on every hit, not only the first: if that first EXPIRE was lost,
    a count with no TTL would hold the address at its limit for good.
    """
    if not key:
        return
    try:
        await request.app.r.incr(_throttle_key(bucket, key))
        await request.app.r.expire(_throttle_key(bucket, key), window_seconds, nx=True)
    except Exception:
        pass


async def _claim_attempt(
    request: Request, bucket: str, key: str, limit: int, window_seconds: int
) -> bool:
    """Count this attempt now; True if that puts `key` over `limit`.

    Counting first is what makes the limit hold under concurrency. Reading
    the counter, checking the password and only then counting let every
    request of a burst pass the read before the first count landed. INCR is
    atomic, so of any number of simultaneous attempts only those past the
    limit see a count above it. A right password gives its count back
    (_reset_attempts, _refund_attempt), so the limit still bounds failures.
    """
    if not key:
        return False
    name = _throttle_key(bucket, key)
    try:
        count = await request.app.r.incr(name)
        await request.app.r.expire(name, window_seconds, nx=True)
    except Exception:
        return False  # Redis down → don't lock users out
    return int(count) > limit


async def _refund_attempt(request: Request, bucket: str, key: str) -> None:
    """Give back one claimed attempt (a right password is not a failure)."""
    if not key:
        return
    name = _throttle_key(bucket, key)
    try:
        if int(await request.app.r.decr(name)) <= 0:
            await request.app.r.delete(name)
    except Exception:
        pass


#: A hash to check against when there is no account, so that an unknown
#: address takes as long to refuse as a wrong password. Made once, lazily.
_DUMMY_HASH: str | None = None


async def _password_matches(plaintext: str, hashed: str | None, verify=None) -> bool:
    """bcrypt off the event loop, and as slow for no account as for one.

    bcrypt takes about a quarter second. Run inline it froze the worker's
    event loop for every other request; in a thread it does not. With no
    stored hash (no account, or one without a password) it still checks
    against a dummy and answers False, so timing does not tell which
    addresses have accounts.
    """
    global _DUMMY_HASH
    check = verify or verify_password
    if not hashed:
        if _DUMMY_HASH is None:
            _DUMMY_HASH = await asyncio.to_thread(hash_password, uuid4().hex)
        await asyncio.to_thread(check, plaintext, _DUMMY_HASH)
        return False
    return bool(await asyncio.to_thread(check, plaintext, hashed))


async def _reset_attempts(request: Request, bucket: str, key: str) -> None:
    """Clear the counter (e.g. after a successful login)."""
    if not key:
        return
    try:
        await request.app.r.delete(_throttle_key(bucket, key))
    except Exception:
        pass


def _normalised(value: str) -> str:
    """An address as it is stored and looked up: no padding, no case.

    Case-distinct copies of one address were possible, which made two
    accounts of one mailbox and let the per-address throttles be stepped
    around by changing a letter's case.
    """
    return value.strip().lower()


class _Email(BaseModel):
    """Request bodies whose `email` is normalised the moment it arrives."""

    @field_validator("email", check_fields=False, mode="before")
    @classmethod
    def _tidy(cls, value):
        return _normalised(value) if isinstance(value, str) else value


class RegisterRequest(_Email):
    email: str
    password: str


class LoginRequest(_Email):
    email: str
    password: str


class ForgotPasswordRequest(_Email):
    email: str


class ResetPasswordRequest(BaseModel):
    reset_password_token: str
    password: str


class SetPasswordRequest(_Email):
    password: str
    email: Optional[str] = None
    session_id: Optional[str] = None
    # Required once the account has a password; see _require_current_password.
    current_password: Optional[str] = None


class SetEmailRequest(_Email):
    email: str
    current_password: Optional[str] = None


class ResolveSessionRequest(BaseModel):
    session_token: str


class RevokeOtherSessionsRequest(BaseModel):
    keep_session_id: Optional[str] = None


class RedeemLoginCodeRequest(BaseModel):
    code: str


class CreateSessionRequest(BaseModel):
    # Sent by the site (not read from this request's own headers): the caller
    # here is the site's backend, not the browser, so its own User-Agent would
    # be the site's httpx client, not the visitor's.
    user_agent: Optional[str] = None


# --- Short-lived token lifecycle (reset / email verification) --------------- #
# These are single-use links emailed to the user; they must expire so a leaked
# link (mailbox access, logs) can't be replayed indefinitely.
RESET_TOKEN_TTL = dt.timedelta(hours=1)
VERIFICATION_TOKEN_TTL = dt.timedelta(hours=24)


def _now() -> dt.datetime:
    return dt.datetime.now().astimezone(dt.timezone.utc)


def _issue_reset_token(user: SiteUser) -> None:
    user.reset_password_token = str(uuid4())
    user.reset_password_token_expires = _now() + RESET_TOKEN_TTL


def _issue_verification_token(user: SiteUser) -> None:
    user.verification_token = str(uuid4())
    user.verification_token_expires = _now() + VERIFICATION_TOKEN_TTL


def _expiry_ok(expires: Optional[dt.datetime]) -> bool:
    """True only if `expires` is a future timestamp.

    A missing expiry (token issued before expiry existed) is treated as expired
    so that no non-expiring link stays usable. Mongo may return naive datetimes;
    those are assumed to be UTC.
    """
    if expires is None:
        return False
    if expires.tzinfo is None:
        expires = expires.replace(tzinfo=dt.timezone.utc)
    return _now() <= expires


async def get_site_user_by_field(field: str, value, mongomotor: MongoMotor) -> Optional[SiteUser]:
    """Return the first SiteUser whose ``field`` equals ``value``, if any."""
    result = await mongomotor.utilities[site_users_collection_name()].find_one({field: value})
    if result:
        return SiteUser(**result)
    return None


#: Matching an address ignoring case, without a regex built from user input.
EMAIL_COLLATION = Collation(locale="en", strength=2)


async def get_site_user_by_email(email: str, mongomotor: MongoMotor) -> Optional[SiteUser]:
    """The account holding this address, however its letters were cased.

    Accounts stored before addresses were lowercased may hold any case, and
    must go on being found by whichever one their owner types.
    """
    result = await mongomotor.utilities[site_users_collection_name()].find_one(
        {"email_address": email}, collation=EMAIL_COLLATION
    )
    return SiteUser(**result) if result else None


async def save_user(user: SiteUser, mongomotor: MongoMotor) -> None:
    """Upsert the SiteUser keyed on its token (preserves the existing ``_id``)."""
    user.last_modified = dt.datetime.now().astimezone(dt.timezone.utc)
    await mongomotor.utilities[site_users_collection_name()].bulk_write(
        [
            ReplaceOne(
                {"token": str(user.token)},
                user.model_dump(exclude_none=True),
                upsert=True,
            )
        ]
    )


# --- Sessions ----------------------------------------------------------- #
# ``SiteUser.token`` stays exactly what it always was: the account's stable
# identity (Telegram linking, the Mongo lookup/replace key, every existing
# `/site-auth/{token}/...` call). The browser cookie no longer holds that
# value directly -- it holds a *session* token from this collection, one per
# logged-in device, so individual devices can be listed/revoked without
# touching the account's identity.
#
# The session token rotates on every use (at most once per ROTATE_THROTTLE),
# the same idea OAuth refresh-token rotation uses. The value it replaces stays
# on the session doc as `previous_token` until the *next* rotation overwrites
# it -- so a request that raced a rotation (e.g. a page firing a couple of
# near-simultaneous HTMX calls on the same cookie) still converges back onto
# the current token instead of getting logged out.
ROTATE_THROTTLE = dt.timedelta(seconds=30)

# How long a session may live, and how long it may sit unused.
#
# Sessions used to carry no expiry at all: created_at, last_seen_at and a
# revoked flag, with no TTL index behind them. The cookie's 30-day max_age is
# a hint to the browser and nothing more -- a captured session token stayed
# valid for ever, until somebody thought to revoke it by hand. Rotation was
# already in place, but rotating a token that never expires does not bound
# anything; it only changes which string the holder has to keep.
#
# The absolute lifetime matches the cookie, so the two agree on when a login
# ends. The idle timeout is the shorter of the two on purpose: it is what
# closes a session left open on a machine the owner has walked away from.
SESSION_ABSOLUTE_LIFETIME = dt.timedelta(days=30)
SESSION_IDLE_TIMEOUT = dt.timedelta(days=14)


def _session_expiry_reason(doc: dict, now: dt.datetime) -> Optional[str]:
    """Why this session is no longer usable, or None while it still is."""
    created = _as_utc(doc.get("created_at"))
    if created is not None and now - created >= SESSION_ABSOLUTE_LIFETIME:
        return "expired"
    last_seen = _as_utc(doc.get("last_seen_at")) or created
    if last_seen is not None and now - last_seen >= SESSION_IDLE_TIMEOUT:
        return "idle"
    return None


def _device_label(user_agent: Optional[str]) -> Optional[str]:
    """Coarse "Browser on OS" label from a User-Agent string, e.g. "Chrome on
    macOS" or "Safari on iPhone". Deliberately approximate (order-sensitive
    substring checks, not a full UA-parsing library) -- this is only meant to
    help someone recognize a device in their own session list, not to
    fingerprint or precisely identify one.
    """
    if not user_agent:
        return None
    ua = user_agent

    if "iPhone" in ua:
        os_label = "iPhone"
    elif "iPad" in ua:
        os_label = "iPad"
    elif "Android" in ua:
        os_label = "Android"
    elif "Mac OS X" in ua:
        os_label = "macOS"
    elif "Windows" in ua:
        os_label = "Windows"
    elif "Linux" in ua:
        os_label = "Linux"
    else:
        os_label = None

    # Order matters: Edge/Chrome UAs also contain "Safari", and Chrome's UA
    # also contains "OPR" only for Opera -- check the more specific tokens first.
    if "Edg/" in ua:
        browser = "Edge"
    elif "OPR/" in ua or "Opera" in ua:
        browser = "Opera"
    elif "Chrome" in ua:
        browser = "Chrome"
    elif "Firefox" in ua:
        browser = "Firefox"
    elif "Safari" in ua:
        browser = "Safari"
    else:
        browser = None

    if browser and os_label:
        return f"{browser} on {os_label}"
    return browser or os_label


def _as_utc(value: Optional[dt.datetime]) -> Optional[dt.datetime]:
    """Mongo may hand back naive datetimes; treat those as UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value


async def create_session(
    user_token: str, mongomotor: MongoMotor, user_agent: Optional[str] = None
) -> dict:
    """Mint a new session (one per logged-in device) for ``user_token``.

    No IP address or other network identifiers are captured or stored -- just
    a rotating bearer token, its lifecycle timestamps, which account it
    belongs to, and (if provided) a coarse "Browser on OS" device label
    derived from the User-Agent header, so an account owner can tell sessions
    apart on the "Active sessions" list.
    """
    now = _now()
    doc = {
        "_id": str(uuid4()),
        "token": str(uuid4()),
        "previous_token": None,
        "user_token": user_token,
        "created_at": now,
        "last_seen_at": now,
        "last_rotated_at": now,
        "revoked": False,
        "revoked_reason": None,
        "device": _device_label(user_agent),
    }
    await mongomotor.utilities[CollectionsUtilities.user_sessions].insert_one(doc)
    return doc


async def _resolved(
    user_token: str, session_id: str, session_token: str, mongomotor: MongoMotor
) -> dict:
    user = await get_site_user_by_field("token", user_token, mongomotor)
    if user is None:
        return {"ok": False, "reason": "invalid"}
    return {
        "ok": True,
        "session_id": session_id,
        "session_token": session_token,
        "user": json.loads(user.model_dump_json()),
    }


async def resolve_session(session_token: str, mongomotor: MongoMotor) -> dict:
    """Authenticate a session cookie value, rotating it if it's due."""
    sessions = mongomotor.utilities[CollectionsUtilities.user_sessions]
    now = _now()

    doc = await sessions.find_one({"token": session_token, "revoked": False})
    if doc is not None:
        expired = _session_expiry_reason(doc, now)
        if expired:
            # Mark it rather than just refusing, so it leaves the owner's
            # "Active sessions" list and cannot be resurrected by a request
            # still holding the previous token.
            await sessions.update_one(
                {"_id": doc["_id"]},
                {"$set": {"revoked": True, "revoked_reason": expired}},
            )
            return {"ok": False, "reason": expired}
        last_rotated = _as_utc(doc.get("last_rotated_at")) or _as_utc(doc["created_at"])
        if now - last_rotated >= ROTATE_THROTTLE:
            new_token = str(uuid4())
            result = await sessions.update_one(
                {"_id": doc["_id"], "token": session_token},
                {
                    "$set": {
                        "token": new_token,
                        "previous_token": session_token,
                        "last_rotated_at": now,
                        "last_seen_at": now,
                    }
                },
            )
            if result.matched_count:
                returned_token = new_token
            else:
                # Lost a concurrent rotation race (e.g. two near-simultaneous
                # requests both crossing ROTATE_THROTTLE at once) -- some other
                # request already rotated this token first. `new_token` was
                # never persisted, so don't hand it back to the browser;
                # converge on whichever token actually won.
                winner = await sessions.find_one({"_id": doc["_id"]})
                returned_token = winner["token"] if winner else session_token
        else:
            await sessions.update_one(
                {"_id": doc["_id"]},
                {"$set": {"last_seen_at": now}},
            )
            returned_token = session_token
        return await _resolved(doc["user_token"], doc["_id"], returned_token, mongomotor)

    doc = await sessions.find_one({"previous_token": session_token, "revoked": False})
    if doc is not None:
        expired = _session_expiry_reason(doc, now)
        if expired:
            await sessions.update_one(
                {"_id": doc["_id"]},
                {"$set": {"revoked": True, "revoked_reason": expired}},
            )
            return {"ok": False, "reason": expired}
        # In-flight request racing a rotation that already happened --
        # converge on the current token instead of forcing a re-login.
        return await _resolved(doc["user_token"], doc["_id"], doc["token"], mongomotor)

    # Nothing else is a session. A cookie holding a raw SiteUser.token was
    # once accepted here as a login, to carry browsers across the move to
    # sessions; every session from then has since outlived its absolute
    # lifetime, and all that was left was the account token working as a
    # password that could never be changed.
    return {"ok": False, "reason": "invalid"}


async def list_user_sessions(user_token: str, mongomotor: MongoMotor) -> list[dict]:
    cursor = (
        mongomotor.utilities[CollectionsUtilities.user_sessions]
        .find({"user_token": user_token, "revoked": False})
        .sort("last_seen_at", -1)
    )
    return [doc async for doc in cursor]


async def revoke_session(
    user_token: str, session_id: str, reason: str, mongomotor: MongoMotor
) -> None:
    await mongomotor.utilities[CollectionsUtilities.user_sessions].update_one(
        {"_id": session_id, "user_token": user_token},
        {"$set": {"revoked": True, "revoked_reason": reason}},
    )


async def revoke_other_sessions(
    user_token: str,
    keep_session_id: Optional[str],
    reason: str,
    mongomotor: MongoMotor,
) -> None:
    query: dict = {"user_token": user_token, "revoked": False}
    if keep_session_id:
        query["_id"] = {"$ne": keep_session_id}
    await mongomotor.utilities[CollectionsUtilities.user_sessions].update_many(
        query, {"$set": {"revoked": True, "revoked_reason": reason}}
    )


def _iso_utc(value: Optional[dt.datetime]) -> Optional[str]:
    """Serialize as an unambiguous UTC ISO string (explicit +00:00).

    Real MongoDB drivers hand back naive datetimes for UTC-stored values; a
    bare ``.isoformat()`` on those loses the "this is UTC" marker, and
    downstream code that calls ``.astimezone()`` on a naive datetime silently
    reinterprets it as the *server's local time* instead -- a real bug, not
    just a display nit. Normalizing to aware-UTC before serializing avoids it
    regardless of what timezone the server process happens to run in.
    """
    value = _as_utc(value)
    return value.isoformat() if value else None


def _session_public(doc: dict) -> dict:
    return {
        "session_id": doc["_id"],
        "created_at": _iso_utc(doc.get("created_at")),
        "last_seen_at": _iso_utc(doc.get("last_seen_at")),
        "device": doc.get("device"),
    }


# --- Login / session audit trail ----------------------------------------- #
# Deliberately no IP address, user agent, or other device/network identifiers
# -- this log exists only so an account owner can see *that* something
# happened (a login, a suspected stolen cookie) and *when*, not track devices.
async def _append_audit_entry(
    user_token: Optional[str],
    event: str,
    mongomotor: MongoMotor,
) -> None:
    """Best-effort audit log write -- never let this break an auth flow."""
    if not user_token:
        return
    try:
        await mongomotor.utilities[CollectionsUtilities.login_audit_log].insert_one(
            {
                "user_token": user_token,
                "event": event,
                "at": _now(),
            }
        )
    except Exception:
        pass


async def get_audit_log(user_token: str, mongomotor: MongoMotor, limit: int = 10) -> list[dict]:
    cursor = (
        mongomotor.utilities[CollectionsUtilities.login_audit_log]
        .find({"user_token": user_token})
        .sort("at", -1)
        .limit(limit)
    )
    return [doc async for doc in cursor]


def _audit_public(doc: dict) -> dict:
    return {
        "event": doc.get("event"),
        "at": _iso_utc(doc.get("at")),
    }


def require_email_address(email: str) -> None:
    """Turn away anything the mailer would not send to, before it is stored.

    The mailer makes the same check and refuses quietly, which is right for a
    notification and wrong here: the account would exist, the page would say
    to look for a verification mail, and none would come. A 422 with a
    sentence, because the site shows `detail` to the visitor as it stands.
    """
    if not is_acceptable_email_address(email):
        raise HTTPException(status_code=422, detail="Please enter a valid email address.")


PASSWORD_MIN_LENGTH = 8
#: bcrypt reads 72 bytes and ignores the rest, so a longer password would be
#: accepted and then quietly only partly checked.
PASSWORD_MAX_BYTES = 72


def require_acceptable_password(password: str) -> None:
    """A password worth storing: not trivially short, not silently truncated.

    Asked of every new password and never of a login, so an account that
    predates the rule is not locked out by it. A 422 with a sentence, as with
    the address check: the site shows `detail` as it stands.
    """
    if len(password) < PASSWORD_MIN_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"Please choose a password of at least {PASSWORD_MIN_LENGTH} characters.",
        )
    if len(password.encode("utf-8")) > PASSWORD_MAX_BYTES:
        raise HTTPException(
            status_code=422,
            detail=f"Please choose a password of at most {PASSWORD_MAX_BYTES} bytes.",
        )


def send_verification_email(request: Request, user: SiteUser) -> None:
    """Email the user a link to confirm ownership of their email address."""
    request.app.tooter.email_api(
        title="CCDExplorer.io - Verify your email",
        body=(
            "Welcome to CCDExplorer! Please confirm your email address by clicking "
            f"<a href='{_site_link(f'auth/verify-email/{user.verification_token}')}'>"
            "Verify email</a>. "
            "If this wasn't you, please ignore this email."
        ),
        email_address=user.email_address,
    )


@router.post("/register", response_class=JSONResponse)
async def register(
    request: Request,
    body: RegisterRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Create a new email/password SiteUser and send a verification email."""
    # Before the throttle, so that what is counted is always an address.
    require_email_address(body.email)
    require_acceptable_password(body.password)
    # Throttle to prevent verification-email bombing / registration spam.
    caller = _client_ip(request)
    if await _too_many_attempts(request, "register", body.email, EMAIL_MAX_PER_WINDOW) or (
        await _too_many_attempts(request, "register-ip", caller, EMAIL_MAX_PER_IP)
    ):
        raise HTTPException(status_code=429, detail="Too many attempts. Please try again later.")
    await _record_attempt(request, "register", body.email, EMAIL_WINDOW_SECONDS)
    await _record_attempt(request, "register-ip", caller, EMAIL_WINDOW_SECONDS)
    existing = await get_site_user_by_email(body.email, mongomotor)
    if existing:
        raise HTTPException(status_code=409, detail="Email address already registered.")

    user = SiteUser(
        token=str(uuid4()),
        email_address=body.email,
        password=hash_password(body.password),
        email_verified=False,
        last_modified=_now(),
    )
    _issue_verification_token(user)
    await save_user(user, mongomotor)
    send_verification_email(request, user)
    return {"ok": True, "needs_verification": True}


@router.post("/login", response_class=JSONResponse)
async def login(
    request: Request,
    body: LoginRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Verify email/password and return the SiteUser token on success."""
    caller = _client_ip(request)
    # Counted before anything else, per address and per caller; see
    # _claim_attempt. Both are claimed so a refused attempt still costs.
    over_email = await _claim_attempt(
        request, "login", body.email, LOGIN_MAX_ATTEMPTS, LOGIN_WINDOW_SECONDS
    )
    over_caller = await _claim_attempt(
        request, "login-ip", caller, LOGIN_MAX_ATTEMPTS_PER_IP, LOGIN_WINDOW_SECONDS
    )
    if over_email or over_caller:
        raise HTTPException(
            status_code=429,
            detail="Too many login attempts. Please wait a few minutes and try again.",
        )
    user = await get_site_user_by_email(body.email, mongomotor)
    if not await _password_matches(body.password, user.password if user is not None else None):
        if user is not None:
            await _append_audit_entry(user.token, "login_failed", mongomotor)
        raise HTTPException(status_code=401, detail="Invalid email or password.")
    # The right password is not a failure: the address's count is cleared, and
    # the caller's gets this attempt back -- not cleared, because a run of
    # failures against many accounts is what that one bounds.
    await _reset_attempts(request, "login", body.email)
    await _refund_attempt(request, "login-ip", caller)
    if not user.email_verified:
        raise HTTPException(status_code=403, detail="Please verify your email address first.")
    await _append_audit_entry(user.token, "login_success", mongomotor)
    return {"token": user.token}


@router.get("/verify-email/{verification_token}", response_class=JSONResponse)
async def verify_email(
    verification_token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Confirm an email address and return the token so the site can log the user in."""
    user = await get_site_user_by_field("verification_token", verification_token, mongomotor)
    if user is None or not _expiry_ok(user.verification_token_expires):
        raise HTTPException(status_code=404, detail="Invalid or expired verification link.")
    user.email_verified = True
    user.verification_token = None
    user.verification_token_expires = None
    await save_user(user, mongomotor)
    return {"token": user.token}


@router.post("/forgot-password", response_class=JSONResponse)
async def forgot_password(
    request: Request,
    body: ForgotPasswordRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Email a reset link if the address is known. Always returns ok (no enumeration)."""
    # Throttle to prevent reset-email bombing. Stay silent (still return ok) so
    # this can't be turned into an enumeration or error oracle either.
    caller = _client_ip(request)
    if await _too_many_attempts(request, "forgot", body.email, EMAIL_MAX_PER_WINDOW) or (
        await _too_many_attempts(request, "forgot-ip", caller, EMAIL_MAX_PER_IP)
    ):
        return {"ok": True}
    await _record_attempt(request, "forgot", body.email, EMAIL_WINDOW_SECONDS)
    await _record_attempt(request, "forgot-ip", caller, EMAIL_WINDOW_SECONDS)
    user = await get_site_user_by_email(body.email, mongomotor)
    if user is not None:
        _issue_reset_token(user)
        await save_user(user, mongomotor)
        request.app.tooter.email_api(
            title="CCDExplorer.io - Reset password",
            body=(
                f"Someone requested a password reset for your account on {SITE_URL}. "
                f"If this was you, click "
                f"<a href='{_site_link(f'auth/reset-password/{user.reset_password_token}')}'>"
                "Reset password</a>. "
                "If this wasn't you, please ignore this email."
            ),
            email_address=user.email_address,
        )
    return {"ok": True}


@router.post("/reset-password", response_class=JSONResponse)
async def reset_password(
    body: ResetPasswordRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Set a new password from a reset token and return the token to log the user in."""
    require_acceptable_password(body.password)
    user = await get_site_user_by_field(
        "reset_password_token", body.reset_password_token, mongomotor
    )
    if user is None or not _expiry_ok(user.reset_password_token_expires):
        raise HTTPException(status_code=404, detail="Invalid or expired reset link.")
    user.password = hash_password(body.password)
    user.reset_password_token = None
    user.reset_password_token_expires = None
    await save_user(user, mongomotor)
    # A password reset proves mailbox ownership, not device ownership -- kick
    # every existing session (including any that still has the old password's
    # session cookie) and let this flow issue a fresh one.
    await revoke_other_sessions(user.token, None, "password_changed", mongomotor)
    return {"token": user.token}


async def _require_current_password(
    request: Request, user: SiteUser, supplied: Optional[str]
) -> None:
    """Whoever changes a credential has to know the one it replaces.

    A session proves a browser was signed in once, not that the person at it
    knows the password: a stolen cookie, or one script on the site's origin,
    could otherwise swap the password and the address and keep the account.

    An account with no password -- a Telegram-first one adding its first --
    has nothing to ask for, and passes. Wrong guesses count against the
    account, so this is not a way to test passwords without the login limit.
    """
    if not user.password:
        return
    key = str(user.token)
    if await _claim_attempt(request, "reauth", key, LOGIN_MAX_ATTEMPTS, LOGIN_WINDOW_SECONDS):
        raise HTTPException(status_code=429, detail="Too many attempts. Try again later.")
    if not supplied or not await _password_matches(supplied, user.password):
        raise HTTPException(status_code=403, detail="Current password is incorrect.")
    await _reset_attempts(request, "reauth", key)


def _tell_the_owner(
    request: Request, address: Optional[str], verified: bool, title: str, body: str
) -> None:
    """A notice to an address the owner has proved, if there is one.

    Takes the address rather than the user, because the call being reported
    may be about to replace it -- and the one to tell is the one before.
    """
    if address and verified:
        request.app.tooter.email_api(title=title, body=body, email_address=address)


@router.post("/{token}/set-email", response_class=JSONResponse)
async def set_email(
    request: Request,
    token: str,
    body: SetEmailRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Set/change a SiteUser's email address and require re-verification.

    Used by the settings page so that every email address ends up verified.
    """
    require_email_address(body.email)
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")

    # Re-saving the same, already-verified address is a no-op.
    if body.email == user.email_address and user.email_verified:
        return {"ok": True, "needs_verification": False}

    await _require_current_password(request, user, body.current_password)

    other = await get_site_user_by_email(body.email, mongomotor)
    if other is not None and other.token != user.token:
        raise HTTPException(status_code=409, detail="Email address already in use.")

    # Told before the address is replaced: afterwards there is nobody left to
    # tell who did not do it.
    _tell_the_owner(
        request,
        user.email_address,
        user.email_verified,
        "CCDExplorer.io - Email address changed",
        f"The email address on your account on {SITE_URL} is being changed to "
        f"<b>{html.escape(body.email)}</b>. If this wasn't you, reset your password at once.",
    )
    user.email_address = body.email
    user.email_verified = False
    _issue_verification_token(user)
    await save_user(user, mongomotor)
    send_verification_email(request, user)
    return {"ok": True, "needs_verification": True}


@router.post("/{token}/resend-verification", response_class=JSONResponse)
async def resend_verification(
    request: Request,
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Re-send the verification email for a user's current (unverified) address."""
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")
    if not user.email_address:
        raise HTTPException(status_code=400, detail="No email address to verify.")
    if user.email_verified:
        return {"ok": True, "needs_verification": False}

    # Always issue a fresh token so the resent link is valid even if a previous
    # verification token had already expired.
    _issue_verification_token(user)
    await save_user(user, mongomotor)
    send_verification_email(request, user)
    return {"ok": True, "needs_verification": True}


@router.post("/{token}/set-password", response_class=JSONResponse)
async def set_password(
    request: Request,
    token: str,
    body: SetPasswordRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Add/replace a password for an existing (e.g. Telegram-first) SiteUser.

    If a new email is supplied, it is stored and a verification email is sent.
    """
    if body.email:
        require_email_address(body.email)
    require_acceptable_password(body.password)
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")

    await _require_current_password(request, user, body.current_password)
    replacing = bool(user.password)
    address_on_file, was_verified = user.email_address, user.email_verified

    if body.email and (body.email != user.email_address):
        other = await get_site_user_by_email(body.email, mongomotor)
        if other is not None:
            raise HTTPException(status_code=409, detail="Email address already in use.")
        user.email_address = body.email
        user.email_verified = False

    if not user.email_address:
        raise HTTPException(
            status_code=400, detail="An email address is required to set a password."
        )

    user.password = hash_password(body.password)

    # Email/password login requires a verified email. A Telegram-first user may
    # already have an (unverified) email, so confirm ownership before allowing it.
    needs_verification = not user.email_verified
    if needs_verification:
        _issue_verification_token(user)

    if replacing:
        _tell_the_owner(
            request,
            address_on_file,
            was_verified,
            "CCDExplorer.io - Password changed",
            f"The password on your account on {SITE_URL} was just changed. "
            "If this wasn't you, reset your password at once.",
        )
    await save_user(user, mongomotor)

    # Setting/changing a password from the settings page is done from a
    # logged-in session -- keep that one device signed in, kick every other.
    await revoke_other_sessions(user.token, body.session_id, "password_changed", mongomotor)

    if needs_verification:
        send_verification_email(request, user)

    return {"ok": True, "needs_verification": needs_verification}


# --------------------------------------------------------------------------- #
# Sessions ("see sessions" / "log out everywhere")
# --------------------------------------------------------------------------- #
@router.post("/{token}/sessions", response_class=JSONResponse)
async def create_session_endpoint(
    token: str,
    body: CreateSessionRequest = CreateSessionRequest(),
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Mint a session for account ``token`` -- called right after a successful
    login/register/verify-email/reset-password, so the browser cookie can hold
    a rotating session token instead of the account's identity token."""
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")
    session = await create_session(user.token, mongomotor, user_agent=body.user_agent)
    return {"session_id": session["_id"], "session_token": session["token"]}


@router.post("/sessions/resolve", response_class=JSONResponse)
async def resolve_session_endpoint(
    body: ResolveSessionRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Authenticate + (if due) rotate a session token. Called once per site
    request by the site's session middleware."""
    return await resolve_session(body.session_token, mongomotor)


@router.get("/{token}/sessions", response_class=JSONResponse)
async def list_sessions_endpoint(
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """List active sessions/devices for the settings page."""
    sessions = await list_user_sessions(token, mongomotor)
    return {"sessions": [_session_public(s) for s in sessions]}


@router.delete("/{token}/sessions/{session_id}", response_class=JSONResponse)
async def revoke_session_endpoint(
    token: str,
    session_id: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Revoke a single session (e.g. from the "Active sessions" list)."""
    await revoke_session(token, session_id, "user_revoked", mongomotor)
    return {"ok": True}


@router.post("/{token}/sessions/revoke-others", response_class=JSONResponse)
async def revoke_other_sessions_endpoint(
    token: str,
    body: RevokeOtherSessionsRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """ "Log out of all other devices"."""
    await revoke_other_sessions(token, body.keep_session_id, "logout_others", mongomotor)
    await _append_audit_entry(token, "logout_others", mongomotor)
    return {"ok": True}


# --------------------------------------------------------------------------- #
# One-time codes: what a link holds instead of the account token
# --------------------------------------------------------------------------- #
@router.post("/login-codes/redeem", response_class=JSONResponse)
async def redeem_login_code(
    body: RedeemLoginCodeRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Spend a login code from the bot and return the account it was issued for.

    The site calls this for ``/token/<code>`` and then starts a session. The
    code is deleted by being asked about, whatever the answer, and a refusal
    does not say which of unknown, used, lapsed or wrong-purpose it was.
    """
    issued = await mongomotor.utilities[CollectionsUtilities.login_codes].find_one_and_delete(
        redeem_filter(body.code, LoginCodePurpose.LOGIN)
    )
    user = (
        await get_site_user_by_field("token", issued["user_token"], mongomotor)
        if is_live(issued)
        else None
    )
    if user is None:
        raise HTTPException(status_code=404, detail="Invalid or expired login link.")
    await _append_audit_entry(user.token, "login_success", mongomotor)
    return {"token": user.token}


@router.post("/{token}/telegram-link-code", response_class=JSONResponse)
async def issue_telegram_link_code(
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Mint the code the settings page's "Connect Telegram" link carries.

    The bot spends it to attach a chat to this account. The deep link used to
    carry the account token itself, printed into the page.
    """
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")
    codes = mongomotor.utilities[CollectionsUtilities.login_codes]
    await codes.delete_many(expired_filter())
    code = new_code()
    await codes.insert_one(code_document(code, user.token, LoginCodePurpose.LINK))
    return {"code": code}


@router.get("/{token}/audit-log", response_class=JSONResponse)
async def audit_log_endpoint(
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Recent login/session activity for the settings page."""
    entries = await get_audit_log(token, mongomotor)
    return {"entries": [_audit_public(e) for e in entries]}


# --------------------------------------------------------------------------- #
# Account lifecycle: deletion + data export
# --------------------------------------------------------------------------- #
@router.delete("/{token}", response_class=JSONResponse)
async def delete_account(
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Permanently delete a SiteUser and every session belonging to it."""
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")
    await mongomotor.utilities[site_users_collection_name()].delete_one({"token": token})
    await mongomotor.utilities[CollectionsUtilities.user_sessions].delete_many(
        {"user_token": token}
    )
    return {"ok": True}


def _prune_disabled_notifications(prefs: Optional[dict]) -> dict:
    """From a {field_name: NotificationPreferences|null} mapping, keep only
    entries that have at least one channel actually turned on, and within
    those, only the enabled channel(s). Used to keep the data export focused
    on features the user has actually enabled instead of the full skeleton of
    every possible per-event/per-channel toggle (almost all left at their
    default "off")."""
    if not prefs:
        return {}
    pruned: dict = {}
    for key, value in prefs.items():
        if not value:
            continue
        enabled_channels = {
            channel: service
            for channel in ("telegram", "email")
            if (service := value.get(channel)) and service.get("enabled")
        }
        if enabled_channels:
            pruned[key] = enabled_channels
    return pruned


@router.get("/{token}/export", response_class=JSONResponse)
async def export_account(
    token: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> JSONResponse:
    """The account's data as a downloadable JSON document, secrets stripped
    and notification preferences pruned down to what's actually enabled."""
    user = await get_site_user_by_field("token", token, mongomotor)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found.")
    data = json.loads(
        user.model_dump_json(exclude={"password", "reset_password_token", "verification_token"})
    )

    data["other_notification_preferences"] = _prune_disabled_notifications(
        data.get("other_notification_preferences")
    )
    for account in (data.get("accounts") or {}).values():
        account["account_notification_preferences"] = _prune_disabled_notifications(
            account.get("account_notification_preferences")
        )
        account["validator_notification_preferences"] = _prune_disabled_notifications(
            account.get("validator_notification_preferences")
        )
    for contract in (data.get("contracts") or {}).values():
        contract_update_issued = (contract.get("contract_notification_preferences") or {}).get(
            "contract_update_issued"
        )
        contract["contract_notification_preferences"] = {
            "contract_update_issued": _prune_disabled_notifications(contract_update_issued)
        }

    return JSONResponse(content=data)
