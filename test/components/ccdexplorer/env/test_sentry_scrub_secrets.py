"""Secrets that do not travel in urls stay out of Sentry too.

scrub_sentry_event masked secrets in urls only. But the site's internal key
rides in a header on every site-to-api call, json bodies carry session
tokens and passwords, and an exception's frames carry their local variables
-- a user document with its token, a tooter call with the bot token in it.
The SDK's own header filter knows none of the names used here.
"""

import ast
from pathlib import Path

from ccdexplorer.env.settings import scrub_sentry_event

SECRET = "s3cret-value-that-must-not-leave"


def _event(**request):
    return {"request": request}


def test_secret_headers_are_masked():
    event = scrub_sentry_event(
        _event(
            headers={
                "x-ccdexplorer-key": SECRET,
                "X-API-Key": SECRET,
                "Cookie": SECRET,
                "Authorization": f"Bearer {SECRET}",
                "user-agent": "curl/8",
            }
        ),
        None,
    )

    headers = event["request"]["headers"]
    assert SECRET not in str(headers)
    assert headers["user-agent"] == "curl/8"


def test_secret_fields_in_a_body_are_masked_at_any_depth():
    event = scrub_sentry_event(
        _event(
            data={
                "session_token": SECRET,
                "current_password": SECRET,
                "new_password": SECRET,
                "user": {"token": SECRET, "email": "a@example.com"},
                "items": [{"code": SECRET}],
                "token_id": "01",
                "token_address": "<9403,0>-01",
            }
        ),
        None,
    )

    data = event["request"]["data"]
    assert SECRET not in str(data)
    assert data["token_id"] == "01"
    assert data["token_address"] == "<9403,0>-01"
    assert data["user"]["email"] == "a@example.com"


def test_a_raw_json_body_is_masked_too():
    event = scrub_sentry_event(_event(data=f'{{"password": "{SECRET}", "email": "a"}}'), None)

    assert SECRET not in str(event["request"]["data"])


def test_a_form_body_is_masked_too():
    event = scrub_sentry_event(_event(data=f"username=a&password={SECRET}"), None)

    assert SECRET not in str(event["request"]["data"])
    assert "username=a" in event["request"]["data"]


def test_frame_variables_never_leave():
    event = {
        "exception": {
            "values": [
                {
                    "stacktrace": {
                        "frames": [
                            {"function": "login", "vars": {"user": f"SiteUser(token='{SECRET}')"}}
                        ]
                    }
                }
            ]
        },
        "threads": {
            "values": [{"stacktrace": {"frames": [{"function": "run", "vars": {"x": SECRET}}]}}]
        },
    }

    out = scrub_sentry_event(event, None)

    assert SECRET not in str(out)
    assert out["exception"]["values"][0]["stacktrace"]["frames"][0]["function"] == "login"


def test_extra_and_contexts_are_masked_by_name():
    event = scrub_sentry_event(
        {"extra": {"api_key": SECRET}, "contexts": {"auth": {"password": SECRET}}}, None
    )

    assert SECRET not in str(event)


# --- every process that reports runs it ------------------------------------


def _inits(path):
    tree = ast.parse(Path(path).read_text())
    return [
        {kw.arg: kw.value for kw in node.keywords}
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "init"
        and getattr(node.func.value, "id", "") == "sentry_sdk"
    ]


CELERY = "components/ccdexplorer/celery_app/core.py"


def test_celery_sends_no_default_pii():
    (kw,) = _inits(CELERY)
    pii = kw.get("send_default_pii")
    assert pii is None or (isinstance(pii, ast.Constant) and pii.value is False)


def test_celery_scrubs_what_it_sends():
    """Its before_send regroups Dagster events; it must scrub as well."""
    (kw,) = _inits(CELERY)
    name = getattr(kw["before_send"], "id", "")
    tree = ast.parse(Path(CELERY).read_text())
    (hook,) = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name]
    called = {getattr(n.func, "id", "") for n in ast.walk(hook) if isinstance(n, ast.Call)}
    assert "scrub_sentry_event" in called


def test_the_api_scrubs_errors_and_transactions():
    (kw,) = _inits("bases/ccdexplorer/ccdexplorer_api/app/factory.py")
    assert getattr(kw["before_send"], "id", "") == "scrub_sentry_event"
    assert getattr(kw["before_send_transaction"], "id", "") == "scrub_sentry_event"


def test_the_nightrunner_scrubs_what_it_sends():
    (kw,) = _inits("bases/ccdexplorer/dagster_nightrunner/src/_sentry.py")
    assert getattr(kw.get("before_send"), "id", "") == "scrub_sentry_event"
