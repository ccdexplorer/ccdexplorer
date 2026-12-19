"""The CoinMarketCap job that also writes the `USD/CCD` spot document.

It shares that document with the spot job, which stores the timestamp as a
datetime. This one stored CoinMarketCap's `last_updated` verbatim, an ISO
string, and the API's price route answered 500 on `.strftime` until the next
spot run replaced it (Sentry API-CCDEXPLORER-IO-AW, 2026-12-09).
"""

import datetime as dt
from types import SimpleNamespace

from ccdexplorer.dagster_recurring.recurring import update_ccd_market_position as job

CMC_PAYLOAD = {
    "data": {
        "18031": {
            "id": 18031,
            "symbol": "CCD",
            "last_updated": "2026-12-09T22:59:00.000Z",
            "quote": {"USD": {"price": 0.0035, "last_updated": "2026-12-09T22:59:00.000Z"}},
        }
    }
}


class _Response:
    status_code = 200
    text = ""

    def json(self):
        return CMC_PAYLOAD


class _Client:
    def __init__(self, headers=None, timeout=None):
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url):
        return _Response()


class _Collection:
    def __init__(self):
        self.replaced = []

    def bulk_write(self, ops):
        return None

    def replace_one(self, query, doc, upsert=False):
        self.replaced.append(doc)


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, msg):
        self.lines.append(msg)


def _run(monkeypatch):
    monkeypatch.setattr(job.httpx, "Client", _Client)
    monkeypatch.setattr(job, "COIN_MARKET_CAP_API_KEY", "cmc-secret-key-1234")
    rates = _Collection()
    mongodb = SimpleNamespace(mainnet=_AnyKey(_Collection()), utilities=_AnyKey(rates))
    log = _Log()
    job.perform_market_position_update(SimpleNamespace(log=log), mongodb)
    return rates.replaced, log.lines


class _AnyKey(dict):
    def __init__(self, value):
        super().__init__()
        self.value = value

    def __getitem__(self, _key):
        return self.value


def test_the_spot_timestamp_is_stored_as_a_datetime(monkeypatch):
    replaced, _ = _run(monkeypatch)

    (doc,) = replaced
    assert doc["_id"] == "USD/CCD"
    assert doc["timestamp"] == dt.datetime(2026, 12, 9, 22, 59, tzinfo=dt.timezone.utc)


def test_the_api_key_is_not_logged(monkeypatch):
    """The request headers were logged whole, key included, into Dagster's
    run logs."""
    _, lines = _run(monkeypatch)

    assert not any("cmc-secret-key-1234" in line for line in lines)


def test_the_asset_materializes_with_a_datetime_in_its_document(monkeypatch):
    """The datetime that fixed the API went on into the asset's metadata,
    which Dagster requires to be JSON, so every run failed after the write
    (DagsterInvalidMetadata, every 10 minutes from the 2026-12-11 deploy)."""
    import dagster as dg

    from ccdexplorer.dagster_recurring.src.market_position import market_position

    monkeypatch.setattr(job.httpx, "Client", _Client)
    monkeypatch.setattr(job, "COIN_MARKET_CAP_API_KEY", "cmc-secret-key-1234")
    mongodb = SimpleNamespace(mainnet=_AnyKey(_Collection()), utilities=_AnyKey(_Collection()))
    resource = SimpleNamespace(get_client=lambda: mongodb)

    result = dg.materialize(
        [market_position], resources={"mongo_resource": resource}, raise_on_error=False
    )

    assert result.success


# --- a slow CoinMarketCap ---------------------------------------------------
#
# From 2026-12-12 18:00 to 2026-12-16 21:40 every run failed with ReadTimeout:
# the client used httpx's 5 second default and gave up on the first one.


class _SlowThenFine(_Client):
    """Times out on the first request, answers on the next."""

    calls = 0
    timeouts = []

    def __init__(self, headers=None, timeout=None):
        super().__init__(headers)
        _SlowThenFine.timeouts.append(timeout)

    def get(self, url):
        _SlowThenFine.calls += 1
        if _SlowThenFine.calls == 1:
            raise job.httpx.ReadTimeout("The read operation timed out")
        return _Response()


def test_one_timeout_is_retried(monkeypatch):
    monkeypatch.setattr(_SlowThenFine, "calls", 0)
    monkeypatch.setattr(job.httpx, "Client", _SlowThenFine)
    monkeypatch.setattr(job, "COIN_MARKET_CAP_API_KEY", "k")
    rates = _Collection()
    mongodb = SimpleNamespace(mainnet=_AnyKey(_Collection()), utilities=_AnyKey(rates))

    job.perform_market_position_update(SimpleNamespace(log=_Log()), mongodb)

    assert _SlowThenFine.calls == 2
    assert [d["_id"] for d in rates.replaced] == ["USD/CCD"]


def test_the_timeout_is_longer_than_httpx_default(monkeypatch):
    monkeypatch.setattr(_SlowThenFine, "timeouts", [])
    monkeypatch.setattr(_SlowThenFine, "calls", 1)  # no timeout this time
    monkeypatch.setattr(job.httpx, "Client", _SlowThenFine)
    monkeypatch.setattr(job, "COIN_MARKET_CAP_API_KEY", "k")
    mongodb = SimpleNamespace(mainnet=_AnyKey(_Collection()), utilities=_AnyKey(_Collection()))

    job.perform_market_position_update(SimpleNamespace(log=_Log()), mongodb)

    assert _SlowThenFine.timeouts and _SlowThenFine.timeouts[0] > 5


class _AlwaysSlow(_Client):
    calls = 0

    def __init__(self, headers=None, timeout=None):
        super().__init__(headers)

    def get(self, url):
        _AlwaysSlow.calls += 1
        raise job.httpx.ReadTimeout("The read operation timed out")


def test_a_lasting_outage_still_fails_the_run(monkeypatch):
    """Retrying must not turn a dead source into a silent stale price."""
    import pytest

    monkeypatch.setattr(_AlwaysSlow, "calls", 0)
    monkeypatch.setattr(job.httpx, "Client", _AlwaysSlow)
    monkeypatch.setattr(job, "COIN_MARKET_CAP_API_KEY", "k")
    mongodb = SimpleNamespace(mainnet=_AnyKey(_Collection()), utilities=_AnyKey(_Collection()))

    with pytest.raises(job.httpx.ReadTimeout):
        job.perform_market_position_update(SimpleNamespace(log=_Log()), mongodb)
    assert _AlwaysSlow.calls == 2
