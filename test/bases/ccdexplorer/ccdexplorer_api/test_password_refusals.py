"""A password bcrypt cannot take is a wrong password, not a crash.

passlib raises ValueError for a NUL byte or more than 4096 characters. On the
two login routes that escaped as an unhandled 500, whose frames held the user
document -- token and hash -- and an outsider could trigger it for any
account at will.
"""

import pytest


def _security():
    from ccdexplorer.ccdexplorer_api.app import security

    return security


@pytest.fixture(scope="module")
def stored():
    return _security().hash_password("correct horse")


@pytest.mark.parametrize(
    "attempt",
    [pytest.param("a\x00b", id="nul"), pytest.param("x" * 5000, id="too-long")],
)
def test_an_unhashable_password_does_not_verify(stored, attempt):
    assert _security().verify_password(attempt, stored) is False


def test_the_right_password_still_verifies(stored):
    assert _security().verify_password("correct horse", stored) is True
