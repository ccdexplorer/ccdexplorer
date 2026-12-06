"""Statistics routes match a date range; they no longer list every day in it.

Three routes built one string per day between two dates from the path, with
no bound, on the event loop, and sent the lot as `{"date": {"$in": [...]}}`.
`/misc/statistics-chain/0001-01-01/9999-12-30` held an api worker for about
six seconds and 200 MB, then failed anyway because the `$in` was larger than
a Mongo message. The dates are ISO strings, which sort as dates, so a
`$gte`/`$lte` range finds the same documents -- the grouped path has always
done exactly this -- and costs nothing to build.
"""

import time
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app.routers.v2 import misc_v2


@pytest.fixture
def queries(monkeypatch):
    seen = []

    async def await_await(db, collection, pipeline, *args, **kwargs):
        seen.append(pipeline)
        return []

    monkeypatch.setattr(misc_v2, "await_await", await_await)
    return seen


MONGO = SimpleNamespace(mainnet="mainnet-db")


def _routes(start, end):
    """Each ungrouped statistics route, called with this date range."""
    return {
        "tx-data": lambda: misc_v2.get_tx_data_for_project(
            None, "mainnet", "all", start, end, mongomotor=MONGO, api_key="k"
        ),
        "statistics-chain": lambda: misc_v2.get_data_for_chain_analysis(
            None, "mainnet", start, end, mongomotor=MONGO, api_key="k"
        ),
        "statistics": lambda: misc_v2.get_data_for_analysis(
            None,
            "mainnet",
            "statistics_transaction_types",
            start,
            end,
            grouping=None,
            mongomotor=MONGO,
            api_key="k",
        ),
    }


ROUTES = list(_routes("", ""))


def _date_matches(pipeline):
    return [
        stage["$match"]["date"]
        for stage in pipeline
        if "$match" in stage and "date" in stage["$match"]
    ]


@pytest.mark.parametrize("route", ROUTES)
async def test_the_dates_are_matched_as_a_range(queries, route):
    await _routes("2024-01-30", "2024-02-02")[route]()

    assert _date_matches(queries[0]) == [{"$gte": "2024-01-30", "$lte": "2024-02-02"}]


@pytest.mark.parametrize("route", ROUTES)
async def test_the_whole_calendar_costs_nothing_to_ask_for(queries, route):
    """The audit's request: about six seconds of a frozen worker, before."""
    started = time.perf_counter()

    await _routes("0001-01-01", "9999-12-30")[route]()

    assert time.perf_counter() - started < 0.1
    assert _date_matches(queries[0]) == [{"$gte": "0001-01-01", "$lte": "9999-12-30"}]


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize(
    "bad",
    [
        pytest.param("2024-1-5", id="unpadded"),
        pytest.param("Jan 5 2024", id="prose"),
        pytest.param("20240105", id="basic-iso"),
        pytest.param("2024-02-30", id="no-such-day"),
        pytest.param("2024-01-05T00:00", id="with-a-time"),
        pytest.param("2024-W01-1", id="week-date"),
    ],
)
async def test_anything_but_an_iso_day_is_refused_before_querying(queries, route, bad):
    """A range over strings is only right when both ends are YYYY-MM-DD."""
    for start, end in ((bad, "2024-02-02"), ("2024-01-01", bad)):
        with pytest.raises(HTTPException) as refused:
            await _routes(start, end)[route]()
        assert refused.value.status_code == 422

    assert queries == []


async def test_the_grouped_path_checks_its_dates_too(queries):
    with pytest.raises(HTTPException) as refused:
        await misc_v2.get_data_for_analysis(
            None,
            "mainnet",
            "statistics_transaction_types",
            "Jan 5 2024",
            "2024-02-02",
            grouping="week",
            mongomotor=MONGO,
            api_key="k",
        )

    assert refused.value.status_code == 422
    assert queries == []
