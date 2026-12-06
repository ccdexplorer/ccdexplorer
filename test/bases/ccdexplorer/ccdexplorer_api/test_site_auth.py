"""Tests for the security fixes on the ``/site-auth`` router.

These cover finding #3 from the security review:

* The endpoints now require a *valid* API key (``require_api_auth``), not just a
  present header. Bogus keys are rejected; the site's registered key passes.
* Login / forgot-password / register are throttled per email to stop brute force
  and verification/reset email bombing.

They follow the unit style of ``test_mcp_auth_headers.py`` (call the functions
directly with in-memory fakes) so they need no live Mongo/Redis.
"""

import datetime as dt
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app.ratelimiting import require_api_auth
from ccdexplorer.ccdexplorer_api.app.routers.site_auth import site_auth
from ccdexplorer.ccdexplorer_api.app.security import hash_password
from ccdexplorer.mongodb import CollectionsUtilities


# --------------------------------------------------------------------------- #
# In-memory fakes
# --------------------------------------------------------------------------- #
class FakeRedis:
    """Minimal async stand-in for the bits of redis the throttler uses."""

    def __init__(self):
        self.store: dict[str, int] = {}

    async def get(self, key):
        value = self.store.get(key)
        return None if value is None else str(value).encode()  # real client returns bytes

    async def incr(self, key):
        self.store[key] = int(self.store.get(key, 0)) + 1
        return self.store[key]

    async def decr(self, key):
        self.store[key] = int(self.store.get(key, 0)) - 1
        return self.store[key]

    async def expire(self, key, ttl, nx=False, **_):
        return True

    async def delete(self, key):
        self.store.pop(key, None)
        return 1


def _matches(doc: dict, query: dict, ignore_case: bool = False) -> bool:
    for key, cond in query.items():
        value = doc.get(key)
        if isinstance(cond, dict) and "$ne" in cond:
            if value == cond["$ne"]:
                return False
        elif ignore_case and isinstance(value, str) and isinstance(cond, str):
            # What a strength-2 collation does: letters compare without case.
            if value.casefold() != cond.casefold():
                return False
        elif value != cond:
            return False
    return True


class FakeCursor:
    """Minimal async stand-in for a Mongo cursor: supports .sort()/.limit()
    chaining (mutating the pending result list) and `async for`."""

    def __init__(self, docs):
        self._docs = list(docs)

    def sort(self, key, direction=-1):
        self._docs.sort(key=lambda d: d.get(key), reverse=(direction == -1))
        return self

    def limit(self, n):
        self._docs = self._docs[:n]
        return self

    def __aiter__(self):
        return self._aiter()

    async def _aiter(self):
        for doc in self._docs:
            yield dict(doc)


class FakeCollection:
    def __init__(self, docs=None):
        self.docs = list(docs or [])

    async def find_one(self, query, projection=None, collation=None):
        for doc in self.docs:
            if _matches(doc, query, ignore_case=collation is not None):
                return dict(doc)
        return None

    def find(self, query=None):
        query = query or {}
        return FakeCursor([doc for doc in self.docs if _matches(doc, query)])

    async def insert_one(self, doc):
        self.docs.append(dict(doc))
        return SimpleNamespace(inserted_id=doc.get("_id"))

    async def update_one(self, query, update):
        for doc in self.docs:
            if _matches(doc, query):
                doc.update(update.get("$set", {}))
                return SimpleNamespace(matched_count=1)
        return SimpleNamespace(matched_count=0)

    async def update_many(self, query, update):
        count = 0
        for doc in self.docs:
            if _matches(doc, query):
                doc.update(update.get("$set", {}))
                count += 1
        return SimpleNamespace(matched_count=count)

    async def delete_one(self, query):
        for i, doc in enumerate(self.docs):
            if _matches(doc, query):
                del self.docs[i]
                return SimpleNamespace(deleted_count=1)
        return SimpleNamespace(deleted_count=0)

    async def delete_many(self, query):
        before = len(self.docs)
        self.docs = [doc for doc in self.docs if not _matches(doc, query)]
        return SimpleNamespace(deleted_count=before - len(self.docs))

    async def bulk_write(self, operations):  # save_user() writes through this
        return None


class FakeMongo:
    def __init__(self, users=None, sessions=None, audit_log=None):
        users = users if users is not None else FakeCollection([])
        self.utilities = {
            # Both keys point at the same collection so tests don't depend on
            # the developer's local ENVIRONMENT setting -- see
            # state_getters.site_users_collection_name().
            CollectionsUtilities.users_v2_prod: users,
            CollectionsUtilities.users_v2_dev: users,
            CollectionsUtilities.user_sessions: (
                sessions if sessions is not None else FakeCollection([])
            ),
            CollectionsUtilities.login_audit_log: (
                audit_log if audit_log is not None else FakeCollection([])
            ),
        }


class FakeTooter:
    def __init__(self):
        self.emails = []

    def email_api(self, **kwargs):
        self.emails.append(kwargs)


def make_request(redis=None, tooter=None, headers=None, client_host="198.51.100.1"):
    """A stand-in Request.

    `headers` and `client` are part of it because the auth routes now read the
    caller's address to throttle on -- a request object without them is not
    one these routes can handle.
    """
    app = SimpleNamespace(r=redis or FakeRedis(), tooter=tooter or FakeTooter())
    return SimpleNamespace(
        app=app,
        headers=headers if headers is not None else {},
        client=SimpleNamespace(host=client_host) if client_host else None,
    )


# --------------------------------------------------------------------------- #
# Authentication: a valid API key is required (finding #3, part A)
# --------------------------------------------------------------------------- #
def test_site_auth_router_enforces_valid_api_key():
    """The router carries the validating dependency, not just presence checks.

    The narrower one: a registered key was not enough of a question to ask,
    see test_internal_routes_auth.py.
    """
    dep_names = [d.dependency.__name__ for d in site_auth.router.dependencies]
    assert "require_internal_api_auth" in dep_names


def _scope_for(api_key: str, keys: dict):
    async def fake_get_api_keys(*args, **kwargs):
        return keys

    app = SimpleNamespace(
        state=SimpleNamespace(get_api_keys_fn=fake_get_api_keys),
        motormongo=None,
    )
    return {"app": app, "headers": [(b"x-ccdexplorer-key", api_key.encode())]}


@pytest.mark.asyncio
async def test_require_api_auth_rejects_bogus_key():
    request = SimpleNamespace(scope=_scope_for("bogus-key", {}))
    with pytest.raises(HTTPException) as exc:
        await require_api_auth(request)
    assert exc.value.status_code == 401


@pytest.mark.asyncio
async def test_require_api_auth_accepts_registered_key():
    keys = {"site-key": {"api_account_id": "acct", "api_group": "grp"}}
    request = SimpleNamespace(scope=_scope_for("site-key", keys))
    assert await require_api_auth(request) == ("acct", "grp")


# --------------------------------------------------------------------------- #
# Throttling (finding #3, part B)
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_login_throttles_after_max_attempts():
    """After LOGIN_MAX_ATTEMPTS failures the next attempt is 429, not 401."""
    email = "victim@example.com"
    # User has no password set, so each attempt fails fast (no bcrypt) but still
    # increments the throttle counter.
    users = FakeCollection([{"token": "tok", "email_address": email}])
    mongo = FakeMongo(users)
    request = make_request()
    body = site_auth.LoginRequest(email=email, password="guess")

    for _ in range(site_auth.LOGIN_MAX_ATTEMPTS):
        with pytest.raises(HTTPException) as exc:
            await site_auth.login(request=request, body=body, mongomotor=mongo)
        assert exc.value.status_code == 401

    with pytest.raises(HTTPException) as exc:
        await site_auth.login(request=request, body=body, mongomotor=mongo)
    assert exc.value.status_code == 429


@pytest.mark.asyncio
async def test_login_valid_key_reaches_credentials_check():
    """A request that passed auth but has no matching user gets the app-level
    401 ('Invalid email or password'), proving the valid-key path runs."""
    mongo = FakeMongo(FakeCollection([]))  # no users
    request = make_request()
    body = site_auth.LoginRequest(email="nobody@example.com", password="x")

    with pytest.raises(HTTPException) as exc:
        await site_auth.login(request=request, body=body, mongomotor=mongo)
    assert exc.value.status_code == 401
    assert exc.value.detail == "Invalid email or password."


@pytest.mark.asyncio
async def test_login_success_returns_token_and_clears_throttle():
    email = "user@example.com"
    users = FakeCollection(
        [
            {
                "token": "the-token",
                "email_address": email,
                "password": hash_password("correct-horse"),
                "email_verified": True,
            }
        ]
    )
    redis = FakeRedis()
    # Pre-load some prior failures; a successful login must wipe them.
    redis.store[site_auth._throttle_key("login", email)] = 3
    request = make_request(redis=redis)

    bad = site_auth.LoginRequest(email=email, password="wrong")
    with pytest.raises(HTTPException):
        await site_auth.login(request=request, body=bad, mongomotor=FakeMongo(users))

    good = site_auth.LoginRequest(email=email, password="correct-horse")
    result = await site_auth.login(request=request, body=good, mongomotor=FakeMongo(users))
    assert result == {"token": "the-token"}
    assert site_auth._throttle_key("login", email) not in redis.store


@pytest.mark.asyncio
async def test_forgot_password_stops_emailing_when_throttled_but_stays_silent():
    email = "reset@example.com"
    users = FakeCollection([{"token": "tok", "email_address": email}])
    tooter = FakeTooter()
    request = make_request(tooter=tooter)
    body = site_auth.ForgotPasswordRequest(email=email)

    # Calls up to the limit each send one email...
    for _ in range(site_auth.EMAIL_MAX_PER_WINDOW):
        assert await site_auth.forgot_password(
            request=request, body=body, mongomotor=FakeMongo(users)
        ) == {"ok": True}

    # ...the next is throttled: still 'ok' (no enumeration), but no extra email.
    assert await site_auth.forgot_password(
        request=request, body=body, mongomotor=FakeMongo(users)
    ) == {"ok": True}
    assert len(tooter.emails) == site_auth.EMAIL_MAX_PER_WINDOW


@pytest.mark.asyncio
async def test_register_throttled_returns_429():
    email = "spam-target@example.com"
    redis = FakeRedis()
    redis.store[site_auth._throttle_key("register", email)] = site_auth.EMAIL_MAX_PER_WINDOW
    request = make_request(redis=redis)
    body = site_auth.RegisterRequest(email=email, password="whatever")

    with pytest.raises(HTTPException) as exc:
        await site_auth.register(
            request=request, body=body, mongomotor=FakeMongo(FakeCollection([]))
        )
    assert exc.value.status_code == 429


# --------------------------------------------------------------------------- #
# Reset / verification token expiry (finding #5)
# --------------------------------------------------------------------------- #
def _future():
    return dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)


def _past():
    return dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)


def _user_doc(**overrides):
    doc = {"token": "tok", "email_address": "u@example.com"}
    doc.update(overrides)
    return doc


@pytest.mark.asyncio
async def test_reset_password_accepts_unexpired_token():
    mongo = FakeMongo(
        FakeCollection(
            [_user_doc(reset_password_token="rt", reset_password_token_expires=_future())]
        )
    )
    result = await site_auth.reset_password(
        body=site_auth.ResetPasswordRequest(reset_password_token="rt", password="new-password-1"),
        mongomotor=mongo,
    )
    assert result == {"token": "tok"}


@pytest.mark.asyncio
async def test_reset_password_rejects_expired_token():
    mongo = FakeMongo(
        FakeCollection([_user_doc(reset_password_token="rt", reset_password_token_expires=_past())])
    )
    with pytest.raises(HTTPException) as exc:
        await site_auth.reset_password(
            body=site_auth.ResetPasswordRequest(
                reset_password_token="rt", password="new-password-1"
            ),
            mongomotor=mongo,
        )
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_reset_password_rejects_token_without_expiry():
    """Legacy tokens stored before expiry existed must not be usable."""
    mongo = FakeMongo(FakeCollection([_user_doc(reset_password_token="rt")]))
    with pytest.raises(HTTPException) as exc:
        await site_auth.reset_password(
            body=site_auth.ResetPasswordRequest(
                reset_password_token="rt", password="x-long-enough-1"
            ),
            mongomotor=mongo,
        )
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_verify_email_accepts_unexpired_token():
    mongo = FakeMongo(
        FakeCollection(
            [
                _user_doc(
                    verification_token="vt",
                    verification_token_expires=_future(),
                    email_verified=False,
                )
            ]
        )
    )
    result = await site_auth.verify_email(verification_token="vt", mongomotor=mongo)
    assert result == {"token": "tok"}


@pytest.mark.asyncio
async def test_verify_email_rejects_expired_token():
    mongo = FakeMongo(
        FakeCollection(
            [
                _user_doc(
                    verification_token="vt",
                    verification_token_expires=_past(),
                    email_verified=False,
                )
            ]
        )
    )
    with pytest.raises(HTTPException) as exc:
        await site_auth.verify_email(verification_token="vt", mongomotor=mongo)
    assert exc.value.status_code == 404


# --------------------------------------------------------------------------- #
# Sessions: rotate-on-use, no PII stored
# --------------------------------------------------------------------------- #
def _utc_now():
    return dt.datetime.now(dt.timezone.utc)


def _session_doc(**overrides):
    now = _utc_now()
    doc = {
        "_id": "sess-1",
        "token": "current-token",
        "previous_token": None,
        "user_token": "tok",
        "created_at": now,
        "last_seen_at": now,
        "last_rotated_at": now,
        "revoked": False,
        "revoked_reason": None,
    }
    doc.update(overrides)
    return doc


@pytest.mark.asyncio
async def test_create_session_mints_rotating_token_with_no_pii():
    # "No PII" here means no IP address / network identifiers -- a coarse
    # "Browser on OS" device label is the one deliberate exception, so an
    # account owner can tell sessions apart on the "Active sessions" list.
    mongo = FakeMongo(FakeCollection([_user_doc()]))
    session = await site_auth.create_session("tok", mongo)
    assert session["user_token"] == "tok"
    assert session["token"]
    assert session["device"] is None
    assert set(session.keys()) == {
        "_id",
        "token",
        "previous_token",
        "user_token",
        "created_at",
        "last_seen_at",
        "last_rotated_at",
        "revoked",
        "revoked_reason",
        "device",
    }


@pytest.mark.asyncio
async def test_create_session_stores_coarse_device_label_from_user_agent():
    mongo = FakeMongo(FakeCollection([_user_doc()]))
    session = await site_auth.create_session(
        "tok",
        mongo,
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    )
    assert session["device"] == "Chrome on macOS"


@pytest.mark.asyncio
async def test_resolve_session_within_throttle_window_does_not_rotate():
    sessions = FakeCollection([_session_doc(last_rotated_at=_utc_now())])
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.resolve_session("current-token", mongo)
    assert result["ok"] is True
    assert result["session_token"] == "current-token"


@pytest.mark.asyncio
async def test_resolve_session_rotates_after_throttle_window():
    stale = _utc_now() - site_auth.ROTATE_THROTTLE - dt.timedelta(seconds=1)
    sessions = FakeCollection([_session_doc(last_rotated_at=stale, created_at=stale)])
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.resolve_session("current-token", mongo)
    assert result["ok"] is True
    assert result["session_token"] != "current-token"
    stored = sessions.docs[0]
    assert stored["token"] == result["session_token"]
    assert stored["previous_token"] == "current-token"


@pytest.mark.asyncio
async def test_resolve_session_concurrent_rotation_converges_instead_of_orphaning():
    """Two near-simultaneous requests both see the throttle has elapsed and
    both race to rotate. The loser's `update_one` matches nothing (the token
    it filtered on was already replaced by the winner) -- it must not hand
    back its own locally-generated token, since that value was never
    persisted anywhere and would orphan the browser's cookie on the next
    request."""

    class RaceyCollection(FakeCollection):
        """Simulates a second request winning the rotation race between this
        request's find_one and its update_one."""

        def __init__(self, docs, winner_token):
            super().__init__(docs)
            self._winner_token = winner_token
            self._raced = False

        async def update_one(self, query, update):
            if not self._raced and "previous_token" not in query and query.get("token"):
                self._raced = True
                for doc in self.docs:
                    if doc["_id"] == query["_id"]:
                        doc["token"] = self._winner_token
                        doc["previous_token"] = query["token"]
                        doc["last_rotated_at"] = _utc_now()
            return await super().update_one(query, update)

    stale = _utc_now() - site_auth.ROTATE_THROTTLE - dt.timedelta(seconds=1)
    sessions = RaceyCollection(
        [_session_doc(last_rotated_at=stale, created_at=stale)],
        winner_token="winner-token",
    )
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.resolve_session("current-token", mongo)
    assert result["ok"] is True
    # Must converge on the token the winning request actually persisted, not
    # some locally-generated token this request lost the race to write.
    assert result["session_token"] == "winner-token"
    assert sessions.docs[0]["token"] == "winner-token"


@pytest.mark.asyncio
async def test_resolve_session_previous_token_converges_to_current_token():
    """A request racing a rotation (using the just-superseded token) gets the
    new current token back, and does *not* trigger another rotation or get
    logged out -- there's no reuse-detection/revocation on the previous
    token, however long ago the rotation happened."""
    sessions = FakeCollection(
        [
            _session_doc(
                token="new-token",
                previous_token="old-token",
                last_rotated_at=_utc_now() - dt.timedelta(hours=1),
            )
        ]
    )
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.resolve_session("old-token", mongo)
    assert result["ok"] is True
    assert result["session_token"] == "new-token"
    assert sessions.docs[0]["token"] == "new-token"  # unchanged: no re-rotation
    assert sessions.docs[0]["revoked"] is False


@pytest.mark.asyncio
async def test_resolve_session_unknown_token_fails():
    mongo = FakeMongo(FakeCollection([_user_doc()]), FakeCollection([]))
    result = await site_auth.resolve_session("nonexistent", mongo)
    assert result == {"ok": False, "reason": "invalid"}


@pytest.mark.asyncio
async def test_resolve_session_refuses_an_account_token_cookie():
    """Pre-session-layer cookies held the raw SiteUser.token directly, and
    the resolver went on taking one as a login. See test_login_codes.py."""
    sessions = FakeCollection([])
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.resolve_session("tok", mongo)
    assert result == {"ok": False, "reason": "invalid"}
    assert sessions.docs == []


@pytest.mark.asyncio
async def test_revoke_other_sessions_keeps_the_given_session():
    sessions = FakeCollection(
        [
            _session_doc(_id="keep", token="t1", user_token="tok"),
            _session_doc(_id="drop", token="t2", user_token="tok"),
        ]
    )
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    await site_auth.revoke_other_sessions("tok", "keep", "logout_others", mongo)
    by_id = {d["_id"]: d for d in sessions.docs}
    assert by_id["keep"]["revoked"] is False
    assert by_id["drop"]["revoked"] is True
    assert by_id["drop"]["revoked_reason"] == "logout_others"


@pytest.mark.asyncio
async def test_revoke_other_sessions_with_no_keep_id_revokes_all():
    """Used by password reset, which has no "current device" to preserve."""
    sessions = FakeCollection(
        [
            _session_doc(_id="a", token="t1", user_token="tok"),
            _session_doc(_id="b", token="t2", user_token="tok"),
        ]
    )
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    await site_auth.revoke_other_sessions("tok", None, "password_changed", mongo)
    assert all(d["revoked"] for d in sessions.docs)


def test_session_public_timestamps_are_unambiguous_utc():
    """Real Mongo drivers return naive datetimes for UTC-stored values. If the
    serialized ISO string doesn't carry an explicit UTC offset, downstream
    ``.astimezone()`` calls (e.g. the site's `datetime_delta_format_since`
    filter) silently reinterpret it as the *server's local time* -- a real
    bug, not just cosmetic. Reproduces it against a naive doc field."""
    import dateutil.parser

    naive_created_at = dt.datetime(2026, 8, 9, 14, 32, 10)  # no tzinfo, as real pymongo returns
    assert naive_created_at.tzinfo is None

    public = site_auth._session_public(
        {"_id": "s1", "created_at": naive_created_at, "last_seen_at": naive_created_at}
    )
    parsed = dateutil.parser.parse(public["created_at"])
    assert parsed.tzinfo is not None
    assert parsed.astimezone(dt.timezone.utc) == naive_created_at.replace(tzinfo=dt.timezone.utc)


@pytest.mark.asyncio
async def test_list_user_sessions_excludes_revoked():
    sessions = FakeCollection(
        [
            _session_doc(_id="active", user_token="tok", revoked=False),
            _session_doc(_id="gone", user_token="tok", revoked=True),
        ]
    )
    mongo = FakeMongo(FakeCollection([_user_doc()]), sessions)
    result = await site_auth.list_user_sessions("tok", mongo)
    assert [s["_id"] for s in result] == ["active"]


@pytest.mark.asyncio
async def test_export_account_strips_secrets():
    users = FakeCollection(
        [
            {
                "token": "tok",
                "email_address": "u@example.com",
                "password": "hashed",
                "reset_password_token": "rt",
                "verification_token": "vt",
            }
        ]
    )
    mongo = FakeMongo(users)
    export = await site_auth.export_account(token="tok", mongomotor=mongo)
    body = json.loads(export.body)
    assert "password" not in body
    assert "reset_password_token" not in body
    assert "verification_token" not in body
    assert body["email_address"] == "u@example.com"


@pytest.mark.asyncio
async def test_export_account_prunes_disabled_notification_preferences():
    users = FakeCollection(
        [
            {
                "token": "tok",
                "email_address": "u@example.com",
                "accounts": {
                    "123": {
                        "account_index": 123,
                        "label": "my wallet",
                        "account_notification_preferences": {
                            "payday_account_reward": {
                                "telegram": {"enabled": True, "limit": 1_000_000},
                                "email": {"enabled": False},
                            },
                            "account_transfer": {
                                "telegram": {"enabled": False},
                                "email": {"enabled": False},
                            },
                            "data_registered": None,
                        },
                        "validator_notification_preferences": None,
                    }
                },
                "other_notification_preferences": {
                    "protocol_update": {
                        "telegram": None,
                        "email": {"enabled": True},
                    },
                    "module_deployed": {
                        "telegram": {"enabled": False},
                        "email": None,
                    },
                },
            }
        ]
    )
    mongo = FakeMongo(users)
    export = await site_auth.export_account(token="tok", mongomotor=mongo)
    body = json.loads(export.body)

    # Only the actually-enabled event/channel combination survives.
    other_prefs = body["other_notification_preferences"]
    assert set(other_prefs.keys()) == {"protocol_update"}
    assert set(other_prefs["protocol_update"].keys()) == {"email"}
    assert other_prefs["protocol_update"]["email"]["enabled"] is True

    account_prefs = body["accounts"]["123"]["account_notification_preferences"]
    assert set(account_prefs.keys()) == {"payday_account_reward"}
    assert set(account_prefs["payday_account_reward"].keys()) == {"telegram"}
    assert account_prefs["payday_account_reward"]["telegram"]["enabled"] is True
    assert account_prefs["payday_account_reward"]["telegram"]["limit"] == 1_000_000

    assert body["accounts"]["123"]["validator_notification_preferences"] == {}
    # Non-preference fields are untouched.
    assert body["accounts"]["123"]["label"] == "my wallet"


@pytest.mark.asyncio
async def test_delete_account_cascades_sessions():
    users = FakeCollection([_user_doc()])
    sessions = FakeCollection([_session_doc(user_token="tok")])
    mongo = FakeMongo(users, sessions)
    await site_auth.delete_account(token="tok", mongomotor=mongo)
    assert users.docs == []
    assert sessions.docs == []


@pytest.mark.asyncio
async def test_login_success_writes_audit_entry_without_pii():
    email = "audited@example.com"
    users = FakeCollection(
        [
            {
                "token": "tok",
                "email_address": email,
                "password": hash_password("correct-horse"),
                "email_verified": True,
            }
        ]
    )
    audit = FakeCollection([])
    mongo = FakeMongo(users, audit_log=audit)
    body = site_auth.LoginRequest(email=email, password="correct-horse")
    await site_auth.login(request=make_request(), body=body, mongomotor=mongo)
    assert audit.docs[0]["event"] == "login_success"
    assert audit.docs[0]["user_token"] == "tok"
    assert set(audit.docs[0].keys()) == {"user_token", "event", "at"}


# --------------------------------------------------------------------------- #
# Links back to the site in emails
#
# Reported as "the validate your email link leads to a white page with url
# None". SITE_URL is read from this process's environment and was set for the
# site but never for the API, so the f-strings that built these links
# interpolated None and users were emailed "None/auth/verify-email/<token>".
# Nothing failed at the time: the email sent, and the link was broken.
# --------------------------------------------------------------------------- #
def test_site_link_builds_an_absolute_url(monkeypatch):
    monkeypatch.setattr(site_auth, "SITE_URL", "https://ccdexplorer.io")

    assert (
        site_auth._site_link("auth/verify-email/vt")
        == "https://ccdexplorer.io/auth/verify-email/vt"
    )


def test_site_link_does_not_double_the_separator(monkeypatch):
    """A trailing slash on the setting is not the caller's problem."""
    monkeypatch.setattr(site_auth, "SITE_URL", "https://ccdexplorer.io/")

    assert (
        site_auth._site_link("/auth/verify-email/vt")
        == "https://ccdexplorer.io/auth/verify-email/vt"
    )


@pytest.mark.parametrize("unset", [None, "", "   "])
def test_site_link_refuses_to_build_a_link_without_site_url(monkeypatch, unset):
    """The bug itself: no SITE_URL must mean no link, not the text "None"."""
    monkeypatch.setattr(site_auth, "SITE_URL", unset)

    with pytest.raises(RuntimeError) as exc:
        site_auth._site_link("auth/verify-email/vt")
    assert "SITE_URL" in str(exc.value)


def test_verification_email_carries_an_absolute_link(monkeypatch):
    monkeypatch.setattr(site_auth, "SITE_URL", "https://ccdexplorer.io")
    tooter = FakeTooter()
    user = SimpleNamespace(verification_token="vt", email_address="u@example.com")

    site_auth.send_verification_email(make_request(tooter=tooter), user)

    body = tooter.emails[0]["body"]
    assert "https://ccdexplorer.io/auth/verify-email/vt" in body
    assert "None/auth" not in body


def test_no_verification_email_is_sent_when_the_link_cannot_be_built(monkeypatch):
    """Better to fail loudly here than to put a dead link in someone's inbox."""
    monkeypatch.setattr(site_auth, "SITE_URL", None)
    tooter = FakeTooter()
    user = SimpleNamespace(verification_token="vt", email_address="u@example.com")

    with pytest.raises(RuntimeError):
        site_auth.send_verification_email(make_request(tooter=tooter), user)
    assert tooter.emails == []


@pytest.mark.asyncio
async def test_reset_password_email_carries_an_absolute_link(monkeypatch):
    """The same f-string bug was in the reset email, twice."""
    monkeypatch.setattr(site_auth, "SITE_URL", "https://ccdexplorer.io")
    email = "reset-link@example.com"
    tooter = FakeTooter()
    users = FakeCollection([{"token": "tok", "email_address": email}])

    await site_auth.forgot_password(
        request=make_request(tooter=tooter),
        body=site_auth.ForgotPasswordRequest(email=email),
        mongomotor=FakeMongo(users),
    )

    body = tooter.emails[0]["body"]
    assert "https://ccdexplorer.io/auth/reset-password/" in body
    assert "None/auth" not in body
    assert "on https://ccdexplorer.io." in body


# --------------------------------------------------------------------------- #
# Session expiry
#
# Sessions carried no expiry at all: created_at, last_seen_at, a revoked flag,
# and no TTL index. The cookie's 30-day max_age is a hint to the browser and
# nothing more, so a captured session token stayed valid until somebody
# revoked it by hand. Rotation was already in place, but rotating a token that
# never expires does not bound anything.
# --------------------------------------------------------------------------- #
def test_a_fresh_session_is_not_expired():
    assert site_auth._session_expiry_reason(_session_doc(), _utc_now()) is None


def test_a_session_past_its_absolute_lifetime_is_expired():
    old = _utc_now() - site_auth.SESSION_ABSOLUTE_LIFETIME - dt.timedelta(minutes=1)
    doc = _session_doc(created_at=old, last_seen_at=_utc_now())

    assert site_auth._session_expiry_reason(doc, _utc_now()) == "expired"


def test_an_actively_used_session_still_expires_eventually():
    """Use does not extend it past the absolute lifetime -- that is the point."""
    old = _utc_now() - site_auth.SESSION_ABSOLUTE_LIFETIME - dt.timedelta(days=5)
    doc = _session_doc(created_at=old, last_seen_at=_utc_now(), last_rotated_at=_utc_now())

    assert site_auth._session_expiry_reason(doc, _utc_now()) == "expired"


def test_a_session_left_unused_goes_idle_before_the_absolute_limit():
    unused_since = _utc_now() - site_auth.SESSION_IDLE_TIMEOUT - dt.timedelta(minutes=1)
    doc = _session_doc(created_at=unused_since, last_seen_at=unused_since)

    assert site_auth._session_expiry_reason(doc, _utc_now()) == "idle"


def test_the_idle_window_is_shorter_than_the_absolute_one():
    assert site_auth.SESSION_IDLE_TIMEOUT < site_auth.SESSION_ABSOLUTE_LIFETIME


def test_a_session_with_no_timestamps_is_not_treated_as_expired():
    """Missing fields must not log everyone out on deploy."""
    doc = _session_doc(created_at=None, last_seen_at=None)

    assert site_auth._session_expiry_reason(doc, _utc_now()) is None


# --------------------------------------------------------------------------- #
# Throttling on the caller, not only the target
#
# Every call reaches the API from the site, under one shared API key, so
# request.client is the same for everybody. Keyed only on the target email,
# ten attempts each against ten thousand addresses cost an attacker nothing.
# --------------------------------------------------------------------------- #
def test_the_forwarded_client_ip_is_used_when_present():
    request = make_request()
    request.headers = {"x-client-ip": "203.0.113.7"}

    assert site_auth._client_ip(request) == "203.0.113.7"


def test_only_the_first_hop_of_a_forwarded_chain_is_used():
    request = make_request()
    request.headers = {"x-client-ip": "203.0.113.7, 10.0.0.1"}

    assert site_auth._client_ip(request) == "203.0.113.7"


def test_the_peer_address_is_the_fallback():
    request = make_request()
    request.headers = {}
    request.client = SimpleNamespace(host="198.51.100.4")

    assert site_auth._client_ip(request) == "198.51.100.4"


def test_the_per_caller_limits_are_looser_than_the_per_target_ones():
    """They bound a sweep across accounts; the email keys bound one account."""
    assert site_auth.LOGIN_MAX_ATTEMPTS_PER_IP > site_auth.LOGIN_MAX_ATTEMPTS
    assert site_auth.EMAIL_MAX_PER_IP > site_auth.EMAIL_MAX_PER_WINDOW


# --------------------------------------------------------------------------- #
# An email address is checked before it is stored
#
# The three routes that accept a new address took any string, stored it, and
# mailed a verification link to it. The mailer now refuses an address it
# cannot send to safely, but refusing there is silent: the account exists, the
# page says "check your inbox", and nothing ever arrives. So the same check
# runs here first, where there is someone to tell.
# --------------------------------------------------------------------------- #
class RecordingCollection(FakeCollection):
    """A collection that remembers whether anything was written to it."""

    def __init__(self, docs=None):
        super().__init__(docs)
        self.writes = []

    async def bulk_write(self, operations):
        self.writes.append(operations)


NOT_AN_ADDRESS = [
    "a@example.com&smtp=evil.example",
    "a@example.com,json://evil.example/x",
    "a@example.com&bcc=other@evil.example",
    "a@example.com other@evil.example",
    "nobody",
    "",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("email", NOT_AN_ADDRESS)
async def test_register_refuses_what_is_not_an_address(email):
    tooter = FakeTooter()
    users = RecordingCollection([])

    with pytest.raises(HTTPException) as exc:
        await site_auth.register(
            request=make_request(tooter=tooter),
            body=site_auth.RegisterRequest(email=email, password="whatever"),
            mongomotor=FakeMongo(users),
        )

    assert exc.value.status_code == 422
    # The site shows `detail` to the visitor as it comes, so it has to be a
    # sentence and not pydantic's list of error dicts.
    assert isinstance(exc.value.detail, str)
    assert users.writes == []
    assert tooter.emails == []


@pytest.mark.asyncio
async def test_register_still_takes_an_ordinary_address(monkeypatch):
    monkeypatch.setattr(site_auth, "SITE_URL", "https://ccdexplorer.io")
    tooter = FakeTooter()
    users = RecordingCollection([])

    result = await site_auth.register(
        request=make_request(tooter=tooter),
        body=site_auth.RegisterRequest(email="user+ccd@example.com", password="whatever"),
        mongomotor=FakeMongo(users),
    )

    assert result == {"ok": True, "needs_verification": True}
    assert len(users.writes) == 1
    assert tooter.emails[0]["email_address"] == "user+ccd@example.com"


@pytest.mark.asyncio
@pytest.mark.parametrize("email", NOT_AN_ADDRESS)
async def test_set_email_refuses_what_is_not_an_address(email):
    tooter = FakeTooter()
    users = RecordingCollection([{"token": "tok", "email_address": "old@example.com"}])

    with pytest.raises(HTTPException) as exc:
        await site_auth.set_email(
            request=make_request(tooter=tooter),
            token="tok",
            body=site_auth.SetEmailRequest(email=email),
            mongomotor=FakeMongo(users),
        )

    assert exc.value.status_code == 422
    assert isinstance(exc.value.detail, str)
    assert users.writes == []
    assert tooter.emails == []


@pytest.mark.asyncio
@pytest.mark.parametrize("email", [e for e in NOT_AN_ADDRESS if e])
async def test_set_password_refuses_a_new_address_that_is_not_one(email):
    """An empty email here means "keep the one I have", so it is not in the
    list; anything else that is given has to be an address."""
    tooter = FakeTooter()
    users = RecordingCollection([{"token": "tok", "email_address": "old@example.com"}])

    with pytest.raises(HTTPException) as exc:
        await site_auth.set_password(
            request=make_request(tooter=tooter),
            token="tok",
            body=site_auth.SetPasswordRequest(password="whatever", email=email),
            mongomotor=FakeMongo(users),
        )

    assert exc.value.status_code == 422
    assert users.writes == []
    assert tooter.emails == []


@pytest.mark.asyncio
async def test_set_password_without_an_email_is_untouched_by_the_check():
    users = RecordingCollection(
        [{"token": "tok", "email_address": "old@example.com", "email_verified": True}]
    )

    result = await site_auth.set_password(
        request=make_request(),
        token="tok",
        body=site_auth.SetPasswordRequest(password="whatever"),
        mongomotor=FakeMongo(users),
    )

    assert result == {"ok": True, "needs_verification": False}


# --------------------------------------------------------------------------- #
# Changing a credential needs the current password
# --------------------------------------------------------------------------- #
# set-password and set-email took the account token and nothing else. A hijacked
# session, or one script running on the site's origin, could replace the
# password and the address in two calls and own the account for good. An account
# that has a password now has to say it. One that has none -- the Telegram-first
# account adding its first -- has nothing to say, and is unchanged.

PASSWORD = "correct-horse"


def _with_password(**extra):
    doc = {
        "token": "tok",
        "email_address": "old@example.com",
        "email_verified": True,
        "password": hash_password(PASSWORD),
    }
    doc.update(extra)
    return RecordingCollection([doc])


@pytest.mark.asyncio
async def test_a_password_cannot_be_replaced_without_the_old_one():
    users = _with_password()
    with pytest.raises(HTTPException) as exc:
        await site_auth.set_password(
            request=make_request(),
            token="tok",
            body=site_auth.SetPasswordRequest(password="attackers"),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 403
    assert users.writes == []


@pytest.mark.asyncio
async def test_a_password_cannot_be_replaced_with_a_wrong_one():
    users = _with_password()
    with pytest.raises(HTTPException) as exc:
        await site_auth.set_password(
            request=make_request(),
            token="tok",
            body=site_auth.SetPasswordRequest(password="attackers", current_password="guess"),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 403
    assert users.writes == []


@pytest.mark.asyncio
async def test_a_password_is_replaced_when_the_old_one_is_given():
    users = _with_password()
    result = await site_auth.set_password(
        request=make_request(),
        token="tok",
        body=site_auth.SetPasswordRequest(password="a-new-one", current_password=PASSWORD),
        mongomotor=FakeMongo(users),
    )
    assert result["ok"] is True
    assert len(users.writes) == 1


@pytest.mark.asyncio
async def test_the_owner_hears_that_the_password_changed():
    tooter = FakeTooter()
    await site_auth.set_password(
        request=make_request(tooter=tooter),
        token="tok",
        body=site_auth.SetPasswordRequest(password="a-new-one", current_password=PASSWORD),
        mongomotor=FakeMongo(_with_password()),
    )
    assert [e["email_address"] for e in tooter.emails] == ["old@example.com"]


@pytest.mark.asyncio
async def test_the_first_password_of_a_telegram_account_needs_no_old_one():
    users = RecordingCollection(
        [{"token": "tok", "email_address": "old@example.com", "email_verified": True}]
    )
    result = await site_auth.set_password(
        request=make_request(),
        token="tok",
        body=site_auth.SetPasswordRequest(password="first-one"),
        mongomotor=FakeMongo(users),
    )
    assert result["ok"] is True


@pytest.mark.asyncio
async def test_the_address_cannot_be_changed_without_the_password():
    users = _with_password()
    tooter = FakeTooter()
    with pytest.raises(HTTPException) as exc:
        await site_auth.set_email(
            request=make_request(tooter=tooter),
            token="tok",
            body=site_auth.SetEmailRequest(email="attacker@example.org"),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 403
    assert users.writes == []
    assert tooter.emails == []


@pytest.mark.asyncio
async def test_the_address_changes_when_the_password_is_given_and_the_old_one_is_told():
    users = _with_password()
    tooter = FakeTooter()
    result = await site_auth.set_email(
        request=make_request(tooter=tooter),
        token="tok",
        body=site_auth.SetEmailRequest(email="new@example.org", current_password=PASSWORD),
        mongomotor=FakeMongo(users),
    )
    assert result == {"ok": True, "needs_verification": True}
    recipients = [e["email_address"] for e in tooter.emails]
    assert "old@example.com" in recipients  # the notice
    assert "new@example.org" in recipients  # the verification link


@pytest.mark.asyncio
async def test_an_account_without_a_password_may_still_add_an_email():
    users = RecordingCollection([{"token": "tok"}])
    result = await site_auth.set_email(
        request=make_request(),
        token="tok",
        body=site_auth.SetEmailRequest(email="new@example.org"),
        mongomotor=FakeMongo(users),
    )
    assert result["ok"] is True


@pytest.mark.asyncio
async def test_guessing_the_current_password_is_throttled():
    users = _with_password()
    redis = FakeRedis()
    statuses = []
    for _ in range(site_auth.LOGIN_MAX_ATTEMPTS + 2):
        with pytest.raises(HTTPException) as exc:
            await site_auth.set_email(
                request=make_request(redis=redis),
                token="tok",
                body=site_auth.SetEmailRequest(email="x@example.org", current_password="guess"),
                mongomotor=FakeMongo(users),
            )
        statuses.append(exc.value.status_code)
    assert statuses[-1] == 429
    assert set(statuses[: site_auth.LOGIN_MAX_ATTEMPTS]) == {403}


# --------------------------------------------------------------------------- #
# Addresses are one address whatever their case; passwords have a floor
# --------------------------------------------------------------------------- #
GOOD_PASSWORD = "a long enough one"


@pytest.mark.asyncio
async def test_registering_stores_the_address_lowercased_and_trimmed():
    tooter = FakeTooter()
    users = RecordingCollection([])
    await site_auth.register(
        request=make_request(tooter=tooter),
        body=site_auth.RegisterRequest(email="  Alice@Example.ORG ", password=GOOD_PASSWORD),
        mongomotor=FakeMongo(users),
    )
    assert tooter.emails[0]["email_address"] == "alice@example.org"


@pytest.mark.asyncio
async def test_a_case_variant_of_a_registered_address_is_a_duplicate():
    users = RecordingCollection([{"token": "t", "email_address": "alice@example.org"}])
    with pytest.raises(HTTPException) as exc:
        await site_auth.register(
            request=make_request(),
            body=site_auth.RegisterRequest(email="ALICE@example.org", password=GOOD_PASSWORD),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 409


@pytest.mark.asyncio
async def test_an_account_stored_with_capitals_is_still_found_by_any_case():
    """Accounts from before addresses were lowercased have to keep working."""
    users = FakeCollection(
        [
            {
                "token": "tok",
                "email_address": "Alice@Example.org",
                "email_verified": True,
                "password": hash_password(GOOD_PASSWORD),
            }
        ]
    )
    for typed in ("alice@example.org", "ALICE@EXAMPLE.ORG", "Alice@Example.org"):
        result = await site_auth.login(
            request=make_request(),
            body=site_auth.LoginRequest(email=typed, password=GOOD_PASSWORD),
            mongomotor=FakeMongo(users),
        )
        assert result == {"token": "tok"}, typed


@pytest.mark.asyncio
async def test_changing_a_letters_case_does_not_reset_the_login_throttle():
    users = FakeCollection([])
    redis = FakeRedis()
    last = None
    for variant in ("a@example.org", "A@example.org", "a@EXAMPLE.org", "A@Example.ORG"):
        for _ in range(site_auth.LOGIN_MAX_ATTEMPTS // 4 + 1):
            try:
                await site_auth.login(
                    request=make_request(redis=redis, client_host=None),
                    body=site_auth.LoginRequest(email=variant, password="x"),
                    mongomotor=FakeMongo(users),
                )
            except HTTPException as exc:
                last = exc.status_code
    assert last == 429


@pytest.mark.asyncio
@pytest.mark.parametrize("password", ["", "short", "1234567"])
async def test_register_refuses_a_password_that_is_too_short(password):
    users = RecordingCollection([])
    with pytest.raises(HTTPException) as exc:
        await site_auth.register(
            request=make_request(),
            body=site_auth.RegisterRequest(email="new@example.org", password=password),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 422
    assert "at least" in exc.value.detail
    assert users.writes == []


@pytest.mark.asyncio
async def test_register_refuses_a_password_bcrypt_would_cut_short():
    with pytest.raises(HTTPException) as exc:
        await site_auth.register(
            request=make_request(),
            body=site_auth.RegisterRequest(email="new@example.org", password="x" * 73),
            mongomotor=FakeMongo(RecordingCollection([])),
        )
    assert exc.value.status_code == 422


@pytest.mark.asyncio
async def test_the_longest_acceptable_password_is_accepted():
    result = await site_auth.register(
        request=make_request(),
        body=site_auth.RegisterRequest(email="new@example.org", password="x" * 72),
        mongomotor=FakeMongo(RecordingCollection([])),
    )
    assert result["ok"] is True


@pytest.mark.asyncio
async def test_a_reset_to_a_short_password_leaves_the_token_unused():
    users = RecordingCollection(
        [_user_doc(reset_password_token="rt", reset_password_token_expires=_future())]
    )
    with pytest.raises(HTTPException) as exc:
        await site_auth.reset_password(
            body=site_auth.ResetPasswordRequest(reset_password_token="rt", password="short"),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 422
    assert users.writes == []


@pytest.mark.asyncio
async def test_set_password_refuses_a_short_one():
    users = RecordingCollection([{"token": "tok", "email_address": "old@example.org"}])
    with pytest.raises(HTTPException) as exc:
        await site_auth.set_password(
            request=make_request(),
            token="tok",
            body=site_auth.SetPasswordRequest(password="short"),
            mongomotor=FakeMongo(users),
        )
    assert exc.value.status_code == 422
    assert users.writes == []


@pytest.mark.asyncio
async def test_login_is_not_held_to_the_policy():
    """An account from before the rule must still be able to log in."""
    users = FakeCollection(
        [
            {
                "token": "tok",
                "email_address": "old@example.org",
                "email_verified": True,
                "password": hash_password("abc"),
            }
        ]
    )
    result = await site_auth.login(
        request=make_request(),
        body=site_auth.LoginRequest(email="old@example.org", password="abc"),
        mongomotor=FakeMongo(users),
    )
    assert result == {"token": "tok"}
