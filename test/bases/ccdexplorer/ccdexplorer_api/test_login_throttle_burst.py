"""The login limit holds under a burst, and bcrypt stays off the event loop.

Both login routes read the counters, verified the password, and only then
counted the attempt. Every request in a concurrent burst passed the read
before the first count landed, so the limit was no limit, and each one ran
bcrypt (about a quarter second) on the event loop, freezing the worker for
everyone. Now an attempt is counted before anything else, atomically, and
bcrypt runs in a thread -- for an unknown address too, so the answer takes
as long whether or not the account exists.
"""

import asyncio
import threading
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app.routers.auth import auth
from ccdexplorer.ccdexplorer_api.app.routers.site_auth import site_auth
from ccdexplorer.ccdexplorer_api.app.security import hash_password

EMAIL = "a@example.org"
GOOD = "correct horse"
STORED = hash_password(GOOD)


class YieldingRedis:
    """Like the real client, every call gives the event loop a turn."""

    def __init__(self):
        self.store: dict[str, int] = {}
        self.ttl: dict[str, int] = {}

    async def get(self, key):
        await asyncio.sleep(0)
        value = self.store.get(key)
        return None if value is None else str(value).encode()

    async def incr(self, key):
        await asyncio.sleep(0)
        self.store[key] = int(self.store.get(key, 0)) + 1
        return self.store[key]

    async def decr(self, key):
        await asyncio.sleep(0)
        self.store[key] = int(self.store.get(key, 0)) - 1
        return self.store[key]

    async def expire(self, key, ttl, nx=False, **_):
        await asyncio.sleep(0)
        if nx and key in self.ttl:
            return False
        self.ttl[key] = ttl
        return True

    async def delete(self, key):
        await asyncio.sleep(0)
        self.store.pop(key, None)
        self.ttl.pop(key, None)
        return 1


class _Verifier:
    """Stands in for verify_password, counting calls and where they ran."""

    def __init__(self):
        self.calls = 0
        self.on_loop_thread = 0

    def __call__(self, plaintext, hashed):
        self.calls += 1
        if threading.current_thread() is threading.main_thread():
            self.on_loop_thread += 1
        return plaintext == GOOD and hashed == STORED


# --- the site's /site-auth/login --------------------------------------------


def _site_user():
    return SimpleNamespace(token="tok", password=STORED, email_verified=True)


def _site(monkeypatch, user):
    verifier = _Verifier()
    monkeypatch.setattr(site_auth, "verify_password", verifier)

    async def by_email(email, mongomotor):
        await asyncio.sleep(0)
        return user

    async def audit(*args, **kwargs):
        return None

    monkeypatch.setattr(site_auth, "get_site_user_by_email", by_email)
    monkeypatch.setattr(site_auth, "_append_audit_entry", audit)
    redis = YieldingRedis()
    request = SimpleNamespace(
        app=SimpleNamespace(r=redis),
        headers={},
        client=SimpleNamespace(host="198.51.100.1"),
    )
    return verifier, redis, request


async def _site_login(request, password):
    body = site_auth.LoginRequest(email=EMAIL, password=password)
    try:
        return await site_auth.login(request=request, body=body, mongomotor=None)
    except HTTPException as refusal:
        return refusal.status_code


async def test_site_a_burst_gets_no_more_guesses_than_the_limit(monkeypatch):
    verifier, _, request = _site(monkeypatch, _site_user())

    answers = await asyncio.gather(*(_site_login(request, "wrong") for _ in range(40)))

    assert verifier.calls <= site_auth.LOGIN_MAX_ATTEMPTS
    assert answers.count(429) == 40 - site_auth.LOGIN_MAX_ATTEMPTS


async def test_site_bcrypt_runs_off_the_event_loop(monkeypatch):
    verifier, _, request = _site(monkeypatch, _site_user())

    assert await _site_login(request, GOOD) == {"token": "tok"}
    assert verifier.calls == 1 and verifier.on_loop_thread == 0


async def test_site_an_unknown_address_costs_a_verify_too(monkeypatch):
    verifier, _, request = _site(monkeypatch, None)

    assert await _site_login(request, "whatever") == 401
    assert verifier.calls == 1 and verifier.on_loop_thread == 0


async def test_site_a_counter_that_lost_its_window_gets_one_back(monkeypatch):
    """A count with no TTL would lock the address out for good."""
    _, redis, request = _site(monkeypatch, _site_user())
    key = site_auth._throttle_key("login", EMAIL)
    redis.store[key] = 3  # its EXPIRE never landed

    await _site_login(request, "wrong")

    assert redis.ttl.get(key) == site_auth.LOGIN_WINDOW_SECONDS


async def test_site_a_good_login_does_not_count_against_the_caller(monkeypatch):
    _, redis, request = _site(monkeypatch, _site_user())
    ip_key = site_auth._throttle_key("login-ip", "198.51.100.1")

    await _site_login(request, "wrong")
    before = redis.store[ip_key]
    await _site_login(request, GOOD)

    assert redis.store[ip_key] == before
    assert site_auth._throttle_key("login", EMAIL) not in redis.store


# --- the api portal's /auth/login -------------------------------------------


class _Templates:
    def TemplateResponse(self, request, name, context, status_code=200, **_):
        return SimpleNamespace(status_code=status_code, context=context)


def _api(monkeypatch, user):
    verifier = _Verifier()
    monkeypatch.setattr(auth, "verify_password", verifier)

    async def by_email(email, db):
        await asyncio.sleep(0)
        return user

    monkeypatch.setattr(auth, "get_user_by_email", by_email)
    redis = YieldingRedis()
    request = SimpleNamespace(
        headers={"x-forwarded-for": "203.0.113.7"},
        client=SimpleNamespace(host="172.18.0.2"),
        app=SimpleNamespace(r=redis, state=SimpleNamespace(templates=_Templates())),
    )
    return verifier, redis, request


def _form(password):
    return SimpleNamespace(username=EMAIL, password=password)


async def test_api_a_burst_gets_no_more_guesses_than_the_limit(monkeypatch):
    verifier, _, request = _api(monkeypatch, SimpleNamespace(token="tok", password=STORED))

    answers = await asyncio.gather(
        *(auth.login(request, None, _form("wrong"), None) for _ in range(40))
    )

    assert verifier.calls <= site_auth.LOGIN_MAX_ATTEMPTS
    assert sum(a.status_code == 429 for a in answers) == 40 - site_auth.LOGIN_MAX_ATTEMPTS


async def test_api_bcrypt_runs_off_the_event_loop_even_for_an_unknown_address(monkeypatch):
    verifier, _, request = _api(monkeypatch, None)

    await auth.login(request, None, _form("whatever"), None)

    assert verifier.calls == 1 and verifier.on_loop_thread == 0


@pytest.mark.parametrize("password", ["wrong", GOOD])
async def test_api_the_good_path_still_works(monkeypatch, password):
    _, _, request = _api(monkeypatch, SimpleNamespace(token="tok", password=STORED))

    result = await auth.login(request, None, _form(password), None)

    assert result.status_code == (303 if password == GOOD else 200)
