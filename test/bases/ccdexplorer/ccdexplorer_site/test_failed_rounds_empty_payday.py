"""The failed-rounds table is empty for the first hour or so of every payday.

Rows are recorded per finished epoch by the hourly `validators_missed` job
(cron `2 * * * *`). The payday's first epoch ends an epoch duration (one hour
on mainnet) after the payday block, and only the next :02 run after that picks
it up. Until then the page showed an empty table with no explanation.
"""

import datetime as dt

import jinja2

from ccdexplorer.ccdexplorer_site.app.routers.tools import (
    minutes_until_first_epoch_recorded,
)

UTC = dt.UTC
TEMPLATE_DIR = "projects/ccdexplorer_site/templates"


def at(hh: int, mm: int, ss: int = 0) -> dt.datetime:
    return dt.datetime(2026, 12, 26, hh, mm, ss, tzinfo=UTC)


# --- the countdown --------------------------------------------------------


def test_counts_down_to_the_first_run_after_the_first_epoch_ends():
    # payday 09:00:21 -> epoch ends 10:00:21 -> the 10:02 run records it,
    # with a minute's margin for the run itself.
    assert minutes_until_first_epoch_recorded("2026-12-26T09:00:21.386000", at(9, 20)) == 43


def test_an_epoch_ending_after_the_run_minute_waits_for_the_next_hour():
    # payday 09:03 -> epoch ends 10:03, after the 10:02 run -> the 11:02 run.
    assert minutes_until_first_epoch_recorded("2026-12-26T09:03:00", at(9, 30)) == 93


def test_never_says_zero_minutes():
    assert minutes_until_first_epoch_recorded("2026-12-26T09:00:21", at(10, 2, 50)) == 1


def test_an_aware_timestamp_is_taken_as_is():
    assert minutes_until_first_epoch_recorded("2026-12-26T10:00:21+01:00", at(9, 20)) == 43


def test_no_estimate_once_the_expected_run_has_passed():
    # A stale payday document (yesterday's) or a late job: don't invent a time.
    assert minutes_until_first_epoch_recorded("2026-12-25T09:00:21", at(9, 20)) is None


def test_no_estimate_without_a_payday_time():
    assert minutes_until_first_epoch_recorded(None, at(9, 20)) is None
    assert minutes_until_first_epoch_recorded("not a time", at(9, 20)) is None


# --- the page -------------------------------------------------------------


def _render(validators_missed, minutes):
    stubs = jinja2.DictLoader(
        {
            "base/base.html": "{% block content %}{% endblock %}",
            "base/search_bar_non_home_inclusion.html": "",
            "base/box_title.html": "",
        }
    )
    env = jinja2.Environment(
        loader=jinja2.ChoiceLoader([stubs, jinja2.FileSystemLoader(TEMPLATE_DIR)])
    )
    env.filters["round_x_decimal_with_comma"] = lambda v, d: str(v)
    return env.get_template("tools/validators-missed.html").render(
        {
            "validators_missed": validators_missed,
            "minutes_until_data": minutes,
            "net": "mainnet",
        }
    )


def test_an_empty_payday_says_when_to_come_back():
    page = _render([], 43)
    assert "(No data for current payday yet. Check back in 43 min)" in page


def test_without_an_estimate_it_still_explains_the_empty_table():
    page = _render([], None)
    assert "No data for current payday yet" in page
    assert "Check back in a few minutes" in page


def test_no_message_once_there_is_data():
    row = {"hour_index": 1, "epoch": 6984, "missed": {}}
    page = _render([row], None)
    assert "No data for current payday yet" not in page
