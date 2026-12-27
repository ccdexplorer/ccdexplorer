"""Who may ask for a module to be verified again, and how often.

A verify-build is a docker build of someone else's source on ccd-10, minutes
of cpu each time. The page offers a retry for modules that did not verify,
so the rule is: never for a verified module, and at most once an hour per
module. The page and the api ask the same two questions -- the page whether
to show the button, the api whether to queue -- so both live here.
"""

import datetime as dt

import mongomock

from ccdexplorer.domain.mongo import (
    REVERIFY_COOLDOWN,
    ModuleVerification,
    reverify_claim_filter,
)

NOW = dt.datetime(2026, 12, 27, 12, 0, tzinfo=dt.UTC)
REF = "ab" * 32


def failed(at: dt.datetime | None) -> ModuleVerification:
    return ModuleVerification(
        verified=False, verification_status="verified_failed", verification_timestamp=at
    )


# --- may_reverify ---------------------------------------------------------


def test_a_failed_module_may_be_retried_once_the_hour_is_up():
    assert failed(NOW - REVERIFY_COOLDOWN).may_reverify(NOW)


def test_not_within_the_hour():
    assert not failed(NOW - REVERIFY_COOLDOWN + dt.timedelta(seconds=1)).may_reverify(NOW)


def test_never_a_verified_module():
    verified = ModuleVerification(
        verified=True,
        verification_status="verified_success",
        verification_timestamp=NOW - dt.timedelta(days=30),
    )
    assert not verified.may_reverify(NOW)


def test_a_module_never_attempted_may_be_started():
    assert ModuleVerification(verification_status="not_started").may_reverify(NOW)


def test_a_naive_timestamp_from_mongo_is_utc():
    # pymongo hands dates back naive, in UTC.
    naive = (NOW - dt.timedelta(minutes=10)).replace(tzinfo=None)
    assert not failed(naive).may_reverify(NOW)


# --- reverify_claim_filter -------------------------------------------------


def _modules(*docs):
    collection = mongomock.MongoClient().db.modules
    for doc in docs:
        collection.insert_one(doc)
    return collection


def _claimed(collection) -> bool:
    return collection.find_one(reverify_claim_filter(REF, NOW)) is not None


def test_the_filter_matches_a_failed_module_past_the_hour():
    old = (NOW - dt.timedelta(hours=2)).replace(tzinfo=None)
    doc = {"_id": REF, "verification": failed(old).model_dump(exclude_none=True)}
    assert _claimed(_modules(doc))


def test_the_filter_refuses_within_the_hour():
    recent = (NOW - dt.timedelta(minutes=5)).replace(tzinfo=None)
    doc = {"_id": REF, "verification": failed(recent).model_dump(exclude_none=True)}
    assert not _claimed(_modules(doc))


def test_the_filter_refuses_a_verified_module():
    doc = {
        "_id": REF,
        "verification": {"verified": True, "verification_status": "verified_success"},
    }
    assert not _claimed(_modules(doc))


def test_the_filter_matches_a_module_never_attempted():
    assert _claimed(_modules({"_id": REF, "verification": {"verification_status": "not_started"}}))
    assert _claimed(_modules({"_id": REF}))


def test_the_filter_names_only_its_own_module():
    old = (NOW - dt.timedelta(hours=2)).replace(tzinfo=None)
    doc = {"_id": "cd" * 32, "verification": failed(old).model_dump(exclude_none=True)}
    assert not _claimed(_modules(doc))
