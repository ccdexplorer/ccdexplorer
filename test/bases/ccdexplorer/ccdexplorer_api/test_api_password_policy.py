"""A new API-portal password has to be one that bcrypt will actually check.

Registration and set-password took any password, the empty one included.
bcrypt reads only the first 72 bytes, so a longer password was stored as its
first 72 -- anything typed after that never mattered -- and a NUL byte made
the hash raise. A new password is now at least 8 characters, at most 72
bytes, and has no NUL in it. Passwords already stored are not touched: the
policy applies when a password is chosen, never at login.
"""

from types import SimpleNamespace

import pytest
from ccdexplorer.ccdexplorer_api.app import security
from ccdexplorer.ccdexplorer_api.app.routers.auth import auth

from .test_register_keeps_aliases import _Db, _register


@pytest.mark.parametrize(
    "password",
    [
        pytest.param("", id="empty"),
        pytest.param("seven77", id="seven-characters"),
        pytest.param("x" * 73, id="73-bytes"),
        pytest.param("é" * 37, id="37-accents-are-74-bytes"),
        pytest.param("password\x00", id="nul"),
    ],
)
def test_what_the_policy_refuses(password):
    assert security.password_problem(password)


@pytest.mark.parametrize(
    "password",
    [
        pytest.param("eight888", id="eight-characters"),
        pytest.param("x" * 72, id="72-bytes"),
        pytest.param("é" * 36, id="36-accents-are-72-bytes"),
        pytest.param("correct horse battery staple", id="a-passphrase"),
    ],
)
def test_what_the_policy_accepts(password):
    assert security.password_problem(password) is None


# --- register --------------------------------------------------------------


@pytest.fixture(autouse=True)
def nobody_registered_yet(monkeypatch):
    async def by_email(email, db):
        return None

    monkeypatch.setattr(auth, "get_user_by_email", by_email)


@pytest.mark.parametrize("password", ["", "short", "x" * 73])
async def test_register_refuses_a_password_outside_the_policy(password):
    db = _Db()

    answer = await _register(db, password)

    assert answer.template == "auth/register.html"
    assert answer.context["errors"] == [security.password_problem(password)]
    assert db.aliases.claimed() == {}
    assert db.users.docs == []


async def test_register_takes_a_password_inside_the_policy():
    db = _Db()

    answer = await _register(db, "x" * 72)

    assert answer.status_code == 303
    assert len(db.users.docs) == 1


# --- set-password ----------------------------------------------------------


class _Templates:
    def __init__(self):
        self.rendered = []

    def TemplateResponse(self, request, name, context, status_code=200, **_):
        self.rendered.append((name, context))
        return SimpleNamespace(template=name, context=context, status_code=status_code)


def _reset_request():
    sent = []
    templates = _Templates()
    request = SimpleNamespace(
        app=SimpleNamespace(
            tooter=SimpleNamespace(email_api=lambda **k: sent.append(k)),
            state=SimpleNamespace(templates=templates),
        )
    )
    return request, sent, templates


@pytest.fixture
def holder(monkeypatch):
    user = SimpleNamespace(
        password="old-hash",
        token="old-token",
        reset_password_token="rt",
        reset_password_token_expires=None,
        api_account_id="acct",
        email="a@example.org",
        model_dump=lambda **_: {},
    )

    async def by_token(token, db):
        return user if token == "rt" else None

    monkeypatch.setattr(auth, "get_user_by_reset_password_token", by_token)
    return user


class _Writes:
    def __init__(self):
        self.calls = []

    async def bulk_write(self, operations):
        self.calls.append(operations)


@pytest.mark.parametrize("password", ["short", "x" * 73, "pass\x00word"])
async def test_set_password_refuses_a_password_outside_the_policy(holder, password):
    request, sent, _ = _reset_request()
    writes = _Writes()
    db = SimpleNamespace(utilities_db={"api_users": writes})

    answer = await auth.set_new_password_after_forgot(
        request, None, db, password=password, reset_password_token="rt"
    )

    assert answer.template == "auth/reset_password.html"
    assert answer.context["errors"] == [security.password_problem(password)]
    assert answer.context["reset_password_token"] == "rt"
    assert holder.password == "old-hash"
    assert writes.calls == [] and sent == []


async def test_set_password_takes_a_password_inside_the_policy(holder):
    request, sent, _ = _reset_request()
    writes = _Writes()
    db = SimpleNamespace(utilities_db={"api_users": writes})

    answer = await auth.set_new_password_after_forgot(
        request, None, db, password="a fine new password", reset_password_token="rt"
    )

    assert answer.status_code == 303
    assert security.verify_password("a fine new password", holder.password)
    assert len(writes.calls) == 1
    assert len(sent) == 1  # the holder is told their password changed


async def test_an_existing_short_password_still_logs_in():
    stored = security.hash_password("pw")

    assert security.verify_password("pw", stored)


async def test_the_refused_reset_page_renders_with_its_error(holder):
    import httpx2 as httpx

    from ccdexplorer.ccdexplorer_api.app.state_getters import get_mongo_motor

    from conftest import build_test_app

    app = build_test_app()
    app.tooter = SimpleNamespace(email_api=lambda **k: None)

    async def db():
        return SimpleNamespace(utilities_db={"api_users": _Writes()})

    app.dependency_overrides[get_mongo_motor] = db
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        r = await client.post(
            "/auth/set-password", data={"username": "short", "reset_password_token": "rt"}
        )

    assert r.status_code == 200
    assert "at least 8 characters" in r.text
    assert 'value="short"' not in r.text  # the refused password is not echoed back
    assert holder.password == "old-hash"
