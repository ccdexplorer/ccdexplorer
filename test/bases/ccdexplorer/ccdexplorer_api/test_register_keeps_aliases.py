"""A refused or failed registration never keeps an alias.

/auth/register claimed an alias and only then hashed the password. bcrypt
refuses a NUL byte and anything over 4096 bytes, so such a password raised
after the claim: no account, but the alias stayed claimed. The claim search
starts above the highest alias an *account* holds and tries 25, so 25 such
registrations -- from two addresses, under the per-address limit -- answered
every later sign-up with "No account addresses are available", for good.

Now the password is hashed first and a refused one is a form error; a claim
that does not end in an account is handed back; and the search starts above
the highest alias anyone has claimed, so a claim orphaned some other way
cannot wall the search in either.
"""

from types import SimpleNamespace

import pytest

from ccdexplorer.ccdexplorer_api.app.routers.auth import auth
from ccdexplorer.env import API_NET


def _matches(doc, query):
    for key, want in query.items():
        if want == {"$exists": True}:
            if key not in doc:
                return False
        elif want == {"$exists": False}:
            if key in doc:
                return False
        elif doc.get(key) != want:
            return False
    return True


class _Cursor:
    def __init__(self, docs):
        self._docs = docs

    async def to_list(self, length=None):
        return list(self._docs)


class _Aliases:
    def __init__(self, count=60):
        self.docs = [{"net": API_NET, "alias_id": i, "alias": f"alias-{i}"} for i in range(count)]

    async def find_one_and_update(self, query, update):
        for doc in self.docs:
            if _matches(doc, query):
                doc.update(update["$set"])
                return dict(doc)
        return None

    async def find_one(self, query):
        return next((dict(d) for d in self.docs if _matches(d, query)), None)

    async def update_one(self, query, update):
        for doc in self.docs:
            if _matches(doc, query):
                for key in update.get("$unset", {}):
                    doc.pop(key, None)
                return SimpleNamespace(modified_count=1)
        return SimpleNamespace(modified_count=0)

    async def aggregate(self, pipeline):
        docs = [d for d in self.docs if _matches(d, pipeline[0]["$match"])]
        docs.sort(key=lambda d: d["alias_id"], reverse=True)
        return _Cursor(docs[:1])

    def claimed(self):
        return {d["alias_id"]: d["claimed_by"] for d in self.docs if "claimed_by" in d}


class _Users:
    def __init__(self):
        self.docs = []
        self.fail_writes = False

    async def aggregate(self, pipeline):
        top = sorted(self.docs, key=lambda d: d["alias_id"], reverse=True)[:1]
        return _Cursor(top)

    async def bulk_write(self, operations):
        if self.fail_writes:
            raise RuntimeError("primary stepped down")
        self.docs.extend(op._doc for op in operations)


class _Db:
    def __init__(self):
        self.aliases = _Aliases()
        self.users = _Users()
        self.utilities_db = {"api_aliases": self.aliases, "api_users": self.users}


class _Templates:
    def TemplateResponse(self, request, name, context, status_code=200, **_):
        return SimpleNamespace(template=name, context=context, status_code=status_code)


class _Redis:
    async def get(self, key):
        return None

    async def incr(self, key):
        return 1

    async def expire(self, *args, **kwargs):
        return True


def _request():
    return SimpleNamespace(
        headers={"x-forwarded-for": "203.0.113.7"},
        client=SimpleNamespace(host="172.18.0.2"),
        app=SimpleNamespace(r=_Redis(), state=SimpleNamespace(templates=_Templates())),
    )


@pytest.fixture(autouse=True)
def nobody_registered_yet(monkeypatch):
    async def by_email(email, db):
        return None

    monkeypatch.setattr(auth, "get_user_by_email", by_email)


async def _register(db, password, email="new@example.org"):
    form = SimpleNamespace(username=email, password=password)
    return await auth.register(_request(), form, db)


@pytest.mark.parametrize(
    "password",
    [
        pytest.param("\x00", id="nul"),
        pytest.param("pass\x00word", id="nul-inside"),
        pytest.param("x" * 4097, id="over-4096-bytes"),
    ],
)
async def test_a_password_bcrypt_refuses_is_a_form_error_and_claims_nothing(password):
    db = _Db()

    answer = await _register(db, password)

    assert answer.template == "auth/register.html"
    assert answer.context["errors"]
    assert db.aliases.claimed() == {}
    assert db.users.docs == []


async def test_sign_up_survives_a_run_of_refused_passwords():
    """The audit's scenario: more refused registrations than the search tries."""
    db = _Db()
    for n in range(auth.ALIAS_CLAIM_ATTEMPTS + 5):
        await _register(db, "\x00", email=f"x{n}@example.org")

    answer = await _register(db, "correct horse")

    assert answer.status_code == 303
    assert len(db.users.docs) == 1


async def test_a_failed_insert_hands_the_alias_back():
    db = _Db()
    db.users.fail_writes = True

    with pytest.raises(RuntimeError):
        await _register(db, "correct horse")

    assert db.aliases.claimed() == {}


async def test_the_search_starts_above_the_highest_claimed_alias():
    """Claims orphaned before this fix must not wall the search in."""
    db = _Db()
    for doc in db.aliases.docs[:40]:
        doc["claimed_by"] = "ghost"

    alias_id, _ = await auth.claim_alias(db, "acct")

    assert alias_id == 40


async def test_the_search_still_starts_above_the_highest_account():
    """Accounts from before claims existed hold aliases with no claimed_by."""
    db = _Db()
    db.users.docs.append({"alias_id": 12, "api_account_id": "old"})

    alias_id, _ = await auth.claim_alias(db, "acct")

    assert alias_id == 13
