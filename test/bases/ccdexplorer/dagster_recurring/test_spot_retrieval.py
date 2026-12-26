from datetime import datetime, timezone
from types import SimpleNamespace

import dagster as dg
import pytest
from ccdexplorer.dagster_recurring.recurring import update_spot_retrieval
from ccdexplorer.dagster_recurring.recurring.update_spot_retrieval import (
    perform_spot_retrieval_update,
)
from ccdexplorer.dagster_recurring.src import spot_retrieval as spot_retrieval_src
from ccdexplorer.mongodb import CollectionsUtilities


class _Collection:
    """Stands in for one Mongo collection, recording what was asked of it."""

    def __init__(self, documents=None):
        self.documents = documents or []
        self.find_calls = 0
        self.bulk_writes = []
        self.indexes = []

    def find(self, *args, **kwargs):
        self.find_calls += 1
        return list(self.documents)

    def bulk_write(self, queue):
        self.bulk_writes.append(queue)

    def create_index(self, key, **kwargs):
        self.indexes.append((key, kwargs))


def _mongodb(translations=("BTC", "ETH", "EUROe")):
    translation_docs = [{"token": t, "translation": t.lower()} for t in translations]
    return SimpleNamespace(
        utilities={
            CollectionsUtilities.token_api_translations: _Collection(translation_docs),
            CollectionsUtilities.exchange_rates: _Collection(),
            CollectionsUtilities.exchange_rates_intraday: _Collection(),
        }
    )


def _context():
    """A Dagster context whose log records what was said at which level.

    The level matters, not just the text: Sentry ships error-level Dagster logs
    as events, so a line's level decides whether it becomes an alert.
    """
    infos: list[str] = []
    warnings: list[str] = []
    errors: list[str] = []
    return SimpleNamespace(
        log=SimpleNamespace(
            info=lambda message, *a, **k: infos.append(message),
            warning=lambda message, *a, **k: warnings.append(message),
            error=lambda message, *a, **k: errors.append(message),
        ),
        infos=infos,
        warnings=warnings,
        errors=errors,
    )


@pytest.fixture(autouse=True)
def sleeps(monkeypatch):
    """Record the pacing instead of waiting it out.

    Patching the sleep rather than the constant keeps PACING_SECONDS readable in
    tests, so its value can be asserted -- it is rate-limit protection, and it
    has been lowered by accident before.

    The name in this module, never `time.sleep` itself. `update_spot_retrieval.time`
    was the time module, so this autouse fixture used to neuter sleeping for the
    whole process while any test in this file ran. Anything polling elsewhere in
    the worker then stopped waiting and spun: on 2026-11-07 this list came back
    holding 175,053 entries of 0.5 instead of [10, 10], and the spin took a
    sibling test out on the 150s pytest timeout. Whether that bites depends on
    how xdist happens to split the suite, so it stayed hidden until two test
    files were added elsewhere.
    """
    recorded: list[float] = []
    monkeypatch.setattr(update_spot_retrieval, "sleep", recorded.append)
    return recorded


# Captured before no_live_coingecko can stub it, so the tests that exercise the
# batch request itself get the real implementation.
coingecko_rates = update_spot_retrieval.coingecko_rates


@pytest.fixture(autouse=True)
def no_live_coingecko(monkeypatch):
    """Nothing here may reach the real CoinGecko.

    The batch request runs before CoinAPI does, so a test that only stubs
    coinapi would otherwise send a live request every run -- and pass or fail
    depending on what the shared-IP rate limit happened to be doing. Tests that
    care about CoinGecko override this with their own stub.
    """

    def _unstubbed(tokens, translation, client):
        return "not called", {}

    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _unstubbed)


def _rate_from(source: str):
    """A per-token source (CoinAPI), which is still one call each."""

    def _fake(token, *args, **kwargs):
        return 200, {"_id": f"USD/{token}", "token": token, "rate": 1.0, "source": source}

    return _fake


def _no_rate(status: int):
    def _fake(token, *args, **kwargs):
        return status, None

    return _fake


def _gecko_batch(*priced, status: int = 200):
    """CoinGecko answers for a whole set of tokens in one call."""
    named = set(priced)

    def _fake(tokens, translation, client):
        return status, {
            token: {"_id": f"USD/{token}", "token": token, "rate": 1.0, "source": "CoinGecko"}
            for token in tokens
            if token in named and translation.get(token)
        }

    return _fake


def _gecko_all(status: int = 200):
    """CoinGecko answers for every token it has an id for."""

    def _fake(tokens, translation, client):
        return status, {
            token: {"_id": f"USD/{token}", "token": token, "rate": 1.0, "source": "CoinGecko"}
            for token in tokens
            if translation.get(token)
        }

    return _fake


def _gecko_none(status: int = 200):
    def _fake(tokens, translation, client):
        return status, {}

    return _fake


def test_every_token_lands_in_a_single_bulk_write(monkeypatch):
    """The point of the batch: one write for the cycle, not one per token."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _rate_from("CoinAPI"))
    mongodb = _mongodb()

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BTC", "ETH", "EUROe"], mongodb
    )

    rates = mongodb.utilities[CollectionsUtilities.exchange_rates]
    assert written == ["BTC", "ETH", "EUROe"]
    assert failed == []
    assert len(rates.bulk_writes) == 1
    assert len(rates.bulk_writes[0]) == 3


def test_translations_are_read_once_for_the_whole_batch(monkeypatch):
    """This query used to run once per token, every ten minutes."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _rate_from("CoinAPI"))
    mongodb = _mongodb()

    perform_spot_retrieval_update(_context(), ["BTC", "ETH", "EUROe"], mongodb)

    assert mongodb.utilities[CollectionsUtilities.token_api_translations].find_calls == 1


def test_a_token_without_a_rate_is_reported_and_the_rest_still_store(monkeypatch):
    """One dead token must not cost the others their prices."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(429))

    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_batch("ETH"))
    mongodb = _mongodb()

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BTC", "ETH"], mongodb
    )

    assert written == ["ETH"]
    assert failed == ["BTC"]
    assert len(mongodb.utilities[CollectionsUtilities.exchange_rates].bulk_writes) == 1


def test_coingecko_is_the_fallback_when_coinapi_has_nothing(monkeypatch):
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(500))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_all())
    mongodb = _mongodb()

    written, failed, unpriceable = perform_spot_retrieval_update(_context(), ["BTC"], mongodb)

    assert (written, failed, unpriceable) == (["BTC"], [], [])
    stored = mongodb.utilities[CollectionsUtilities.exchange_rates].bulk_writes[0]
    assert len(stored) == 1


def test_a_raising_coinapi_still_falls_through_to_coingecko(monkeypatch):
    """An expired CoinAPI key alone must not stop prices being stored."""

    def boom(token, client):
        raise RuntimeError("CoinAPI unreachable")

    monkeypatch.setattr(update_spot_retrieval, "coinapi", boom)
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_all())
    mongodb = _mongodb()

    written, failed, unpriceable = perform_spot_retrieval_update(_context(), ["BTC"], mongodb)

    assert (written, failed, unpriceable) == (["BTC"], [], [])


def test_nothing_is_written_when_no_token_yields_a_rate(monkeypatch):
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(500))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_none())
    mongodb = _mongodb()

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BTC", "ETH"], mongodb
    )

    assert written == []
    assert failed == ["BTC", "ETH"]
    assert mongodb.utilities[CollectionsUtilities.exchange_rates].bulk_writes == []


# --------------------------------------------------------------------------- #
# Tokens nothing can price
#
# Found in production on 2026-09-20: 10 of the 24 configured tokens (tBNB,
# tETH, tMANA, tPOL, tUMB, tUNI, tUSDC, tUSDT, tVNXAU, tWBTC) have no CoinGecko
# id, and CoinAPI answers 401 for everything. They yield nothing every cycle, so
# treating "no rate" as a failure turned this job red every ten minutes -- on a
# job tagged critical_job, for a condition no run can do anything about.
#
# A token with a CoinGecko id that comes back empty is a different thing and
# still fails: that means the provider is down or dropped the listing.
# --------------------------------------------------------------------------- #
def test_a_token_with_no_coingecko_id_is_unpriceable_not_failed(monkeypatch):
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(401))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_none())
    mongodb = _mongodb(translations=("BTC",))

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["tUSDC", "tWBTC"], mongodb
    )

    assert written == []
    assert failed == []
    assert unpriceable == ["tUSDC", "tWBTC"]


def test_a_token_with_a_coingecko_id_that_yields_nothing_still_fails(monkeypatch):
    """Provider down or listing dropped -- that is worth an alert."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(401))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_none(429))
    mongodb = _mongodb(translations=("BTC",))

    written, failed, unpriceable = perform_spot_retrieval_update(_context(), ["BTC"], mongodb)

    assert failed == ["BTC"]
    assert unpriceable == []


def test_the_two_kinds_of_miss_are_separated_in_one_run(monkeypatch):
    """The real production shape: some priced, some dead, some unpriceable."""

    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(401))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_batch("BTC"))
    mongodb = _mongodb(translations=("BTC", "ETH"))

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BTC", "ETH", "tUSDC"], mongodb
    )

    assert written == ["BTC"]
    assert failed == ["ETH"]
    assert unpriceable == ["tUSDC"]
    # The one rate that did come back is still stored.
    assert len(mongodb.utilities[CollectionsUtilities.exchange_rates].bulk_writes[0]) == 1


def test_an_unpriceable_token_is_still_offered_to_coinapi(monkeypatch):
    """Skipping them up front would lose them when the CoinAPI key works again."""
    asked = []

    def coinapi(token, client):
        asked.append(token)
        return 200, {"_id": f"USD/{token}", "token": token, "rate": 3.0, "source": "CoinAPI"}

    monkeypatch.setattr(update_spot_retrieval, "coinapi", coinapi)
    mongodb = _mongodb(translations=("BTC",))

    written, failed, unpriceable = perform_spot_retrieval_update(_context(), ["tUSDC"], mongodb)

    assert asked == ["tUSDC"]
    assert (written, failed, unpriceable) == (["tUSDC"], [], [])


SCHEDULED_AT = datetime(2026, 9, 16, 7, 0, tzinfo=timezone.utc)


def _schedule_context(instance):
    return dg.build_schedule_context(instance=instance, scheduled_execution_time=SCHEDULED_AT)


def test_schedule_asks_for_one_run_covering_every_token(monkeypatch):
    """One run per cycle rather than one per token: the range spans all of them."""
    tokens = ["BTC", "ETH", "EUROe", "USDR"]
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: tokens)

    with dg.instance_for_test() as instance:
        with _schedule_context(instance) as context:
            result = spot_retrieval_src.schedule(context)

        assert isinstance(result, dg.RunRequest)
        # The range is what makes one run cover every token; start and end are
        # the ends of the stored partition order, so new tokens are included
        # without the schedule having to name them.
        assert result.tags[spot_retrieval_src.PARTITION_RANGE_START_TAG] == "BTC"
        assert result.tags[spot_retrieval_src.PARTITION_RANGE_END_TAG] == "USDR"
        assert (
            instance.get_dynamic_partitions(spot_retrieval_src.partitions_def_tokens.name) == tokens
        )


def test_schedule_still_skips_while_a_run_is_in_flight(monkeypatch):
    """Unchanged guard: a slow cycle must not stack runs on top of each other."""
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: ["BTC", "ETH"])
    job_def = spot_retrieval_src.defs.resolve_job_def("j_spot_retrieval")

    with dg.instance_for_test() as instance:
        instance.create_run_for_job(job_def=job_def, status=dg.DagsterRunStatus.STARTED)

        with _schedule_context(instance) as context:
            result = spot_retrieval_src.schedule(context)

        assert isinstance(result, dg.SkipReason)


def test_schedule_skips_when_no_token_has_a_price_source(monkeypatch):
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: [])

    with dg.instance_for_test() as instance:
        with _schedule_context(instance) as context:
            result = spot_retrieval_src.schedule(context)

        assert isinstance(result, dg.SkipReason)


# --------------------------------------------------------------------------- #
# Pacing
#
# The delay between tokens is what keeps a cycle under both providers' rate
# limits. Collapsing the per-token runs into one made it look like dead time --
# it was cut to 0.25s on the first pass -- so these pin down that it is still
# applied, and still long enough.
# --------------------------------------------------------------------------- #
def test_calls_are_paced_between_tokens_but_not_after_the_last(monkeypatch, sleeps):
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _rate_from("CoinAPI"))

    perform_spot_retrieval_update(_context(), ["BTC", "ETH", "EUROe"], _mongodb())

    assert sleeps == [10, 10]


def test_a_single_token_is_not_paced_at_all(monkeypatch, sleeps):
    """Nothing to space out, so a one-token re-run from the UI does not wait."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _rate_from("CoinAPI"))

    perform_spot_retrieval_update(_context(), ["BTC"], _mongodb())

    assert sleeps == []


def test_pacing_is_long_enough_to_stay_under_provider_rate_limits():
    """Sander set this to 10s deliberately; 24 tokens at 0.25s draws 429s."""
    assert update_spot_retrieval.PACING_SECONDS == 10


# --------------------------------------------------------------------------- #
# Tokens that lost their price source
#
# Partitions are never deleted, so the range a scheduled run covers includes
# every token that ever had a price source. Fetching one whose get_price_from
# has since been cleared yields nothing, and a token that yields nothing fails
# the run -- which would fail this job every ten minutes, for ever.
# --------------------------------------------------------------------------- #
def test_a_token_whose_price_source_was_removed_is_dropped_from_the_range(monkeypatch):
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: ["BTC", "ETH"])

    to_fetch, skipped = spot_retrieval_src.tokens_still_configured(["BTC", "RETIRED", "ETH"])

    assert to_fetch == ["BTC", "ETH"]
    assert skipped == ["RETIRED"]


def test_a_range_of_only_retired_tokens_leaves_nothing_to_fetch(monkeypatch):
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: ["BTC"])

    to_fetch, skipped = spot_retrieval_src.tokens_still_configured(["OLD", "OLDER"])

    assert to_fetch == []
    assert skipped == ["OLD", "OLDER"]


def test_a_configured_token_is_never_skipped(monkeypatch):
    """The guard must not quietly stop fetching tokens that do have a source."""
    monkeypatch.setattr(spot_retrieval_src, "current_token_keys", lambda: ["BTC", "ETH", "EUROe"])

    to_fetch, skipped = spot_retrieval_src.tokens_still_configured(["BTC", "ETH", "EUROe"])

    assert to_fetch == ["BTC", "ETH", "EUROe"]
    assert skipped == []


def test_the_asset_covers_a_whole_partition_range_in_one_run():
    """The backfill policy is what lets a single run span every token."""
    assert spot_retrieval_src.spot_retrieval.backfill_policy == dg.BackfillPolicy.single_run()


# --------------------------------------------------------------------------- #
# Which symbols get a rate fetched
#
# get_price_from names the symbol that prices a token, not whether to price it.
# Read as a flag, with the token's own _id used as the key, the job fetched
# rates nobody reads and missed ones consumers need. Reported from production on
# 2026-09-20 as: "No spot rate for 10 of 24 tokens: tWBTC, tVNXAU, tUSDT,
# tUSDC, tUNI, tMANA, tETH, tUMB, tBNB, tPOL".
# --------------------------------------------------------------------------- #
class _TagCollection:
    def __init__(self, docs):
        self.docs = docs

    def find(self, *args, **kwargs):
        return list(self.docs)


def _partition_mongo(monkeypatch, token_docs, plt_docs=()):
    from ccdexplorer.dagster_recurring.src import _partitions
    from ccdexplorer.mongodb import Collections

    mongodb = SimpleNamespace(
        mainnet={
            Collections.tokens_tags: _TagCollection(token_docs),
            Collections.plts_tags: _TagCollection(plt_docs),
        }
    )
    monkeypatch.setattr(_partitions, "shared_mongodb", lambda: mongodb)
    return _partitions


def test_a_wrapped_token_is_fetched_under_the_symbol_that_prices_it(monkeypatch):
    _partitions = _partition_mongo(
        monkeypatch,
        [
            {"_id": "tETH", "get_price_from": "ETH"},
            {"_id": "tUSDC", "get_price_from": "USDC"},
            {"_id": "ETH", "get_price_from": "ETH"},
        ],
    )

    keys = _partitions.current_token_keys()

    # One fetch for ETH, not one for ETH and another for tETH that no consumer
    # reads and no price source lists.
    assert keys == ["ETH", "USDC"]


def test_a_symbol_no_token_is_named_after_is_still_fetched(monkeypatch):
    """tPOL is priced by MATIC; nothing is called MATIC, so _id never found it."""
    _partitions = _partition_mongo(monkeypatch, [{"_id": "tPOL", "get_price_from": "MATIC"}])

    assert _partitions.current_token_keys() == ["MATIC"]


def test_tokens_without_a_price_source_are_left_out(monkeypatch):
    _partitions = _partition_mongo(
        monkeypatch,
        [
            {"_id": "CCD", "get_price_from": "CCD"},
            {"_id": "NOPRICE"},
            {"_id": "X", "get_price_from": None},
        ],
    )

    assert _partitions.current_token_keys() == ["CCD"]


def test_plts_are_included_by_their_symbol_too(monkeypatch):
    _partitions = _partition_mongo(
        monkeypatch,
        [{"_id": "CCD", "get_price_from": "CCD"}],
        [{"_id": "EURR", "get_price_from": "EURR"}],
    )

    assert _partitions.current_token_keys() == ["CCD", "EURR"]


# --------------------------------------------------------------------------- #
# The batched CoinGecko request
#
# /simple/price takes a comma-separated list of ids. Asking per token instead
# made about six requests a minute at 10s pacing, and the keyless endpoint
# started answering 429 after roughly ten of them -- so on 2026-09-20 the run
# priced ETH, USDC, BTC, USDT, UNI, MANA, BUSD, VNXAU, DOGE and SHIB, then
# failed CCD, EUROe and EURR with "CoinGecko: 429" and marked the run failed.
# --------------------------------------------------------------------------- #
class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload


class _RecordingClient:
    def __init__(self, payload, status_code=200):
        self._response = _FakeResponse(payload, status_code)
        self.calls = []

    def get(self, url, headers=None):
        self.calls.append((url, headers))
        return self._response


TRANSLATIONS = {"BTC": "bitcoin", "ETH": "ethereum", "CCD": "concordium"}


def test_every_token_is_priced_in_a_single_request():
    client = _RecordingClient(
        {
            "bitcoin": {"usd": 80323, "last_updated_at": 1789893740},
            "ethereum": {"usd": 2576.44, "last_updated_at": 1789893750},
            "concordium": {"usd": 0.00323024, "last_updated_at": 1789893760},
        }
    )

    status, rates = coingecko_rates(["BTC", "ETH", "CCD"], TRANSLATIONS, client)

    assert status == 200
    assert len(client.calls) == 1
    assert sorted(rates) == ["BTC", "CCD", "ETH"]
    assert rates["CCD"]["rate"] == 0.00323024
    assert rates["CCD"]["source"] == "CoinGecko"


def test_the_ids_are_comma_joined_and_deduplicated():
    client = _RecordingClient({"bitcoin": {"usd": 1.0}})

    coingecko_rates(["BTC", "BTC"], {"BTC": "bitcoin"}, client)

    url = client.calls[0][0]
    assert "ids=bitcoin&" in url
    assert url.count("bitcoin") == 1


def test_a_token_with_no_coingecko_id_is_not_asked_for():
    client = _RecordingClient({"bitcoin": {"usd": 1.0}})

    _, rates = coingecko_rates(["BTC", "tUSDC"], {"BTC": "bitcoin"}, client)

    assert "tUSDC" not in client.calls[0][0]
    assert sorted(rates) == ["BTC"]


def test_no_request_is_made_when_no_token_has_an_id():
    client = _RecordingClient({})

    status, rates = coingecko_rates(["tUSDC", "tETH"], {}, client)

    assert (status, rates) == ("not called", {})
    assert client.calls == []


def test_a_token_asked_for_but_not_answered_for_is_absent():
    """CoinGecko knows the id but has no USD price right now."""
    client = _RecordingClient({"bitcoin": {"usd": 1.0}, "ethereum": {}})

    _, rates = coingecko_rates(["BTC", "ETH"], TRANSLATIONS, client)

    assert sorted(rates) == ["BTC"]


def test_a_non_200_yields_no_rates(caplog):
    client = _RecordingClient({}, status_code=429)

    status, rates = coingecko_rates(["BTC"], TRANSLATIONS, client)

    assert (status, rates) == (429, {})


def test_the_api_key_is_sent_when_one_is_configured(monkeypatch):
    """It was set in the recurring stack all along and never read."""
    monkeypatch.setattr(update_spot_retrieval, "COIN_GECKO_API_KEY", "cg-demo-key")
    client = _RecordingClient({"bitcoin": {"usd": 1.0}})

    coingecko_rates(["BTC"], TRANSLATIONS, client)

    assert client.calls[0][1] == {"x-cg-demo-api-key": "cg-demo-key"}


def test_no_key_header_is_sent_when_none_is_configured(monkeypatch):
    monkeypatch.setattr(update_spot_retrieval, "COIN_GECKO_API_KEY", None)
    client = _RecordingClient({"bitcoin": {"usd": 1.0}})

    coingecko_rates(["BTC"], TRANSLATIONS, client)

    assert client.calls[0][1] is None


def test_coinapi_is_only_asked_about_what_coingecko_missed(monkeypatch, sleeps):
    """One batch call, then one CoinAPI call for the leftover -- not four."""
    asked = []

    def coinapi(token, client):
        asked.append(token)
        return 200, {"_id": f"USD/{token}", "token": token, "rate": 9.0, "source": "CoinAPI"}

    monkeypatch.setattr(update_spot_retrieval, "coinapi", coinapi)
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_batch("BTC", "ETH"))
    mongodb = _mongodb(translations=("BTC", "ETH"))

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BTC", "ETH", "tUSDC"], mongodb
    )

    assert asked == ["tUSDC"]
    assert written == ["BTC", "ETH", "tUSDC"]
    assert (failed, unpriceable) == ([], [])
    # Only one CoinAPI call, so nothing to pace.
    assert sleeps == []


# --- the intraday series --------------------------------------------------
#
# A price chart needs the day at this job's own cadence, not the single point a
# day the nightly forex job writes. The series is a by-product of a run that
# already has the rate in hand, which is cheap -- but it is a by-product, and
# the tests below are mostly about it staying one.


def _ccd_rate(timestamp):
    def _fake(token, *args, **kwargs):
        return 200, {
            "_id": f"USD/{token}",
            "token": token,
            "rate": 0.0035,
            "source": "CoinAPI",
            "timestamp": timestamp,
        }

    return _fake


def test_the_id_is_the_rates_own_timestamp():
    """So two cycles seeing one unchanged price collapse to a single point."""
    moment = datetime(2026, 9, 24, 10, 0, 20, tzinfo=timezone.utc)
    first = update_spot_retrieval.intraday_point(
        {"token": "CCD", "rate": 0.0035, "timestamp": moment}
    )
    again = update_spot_retrieval.intraday_point(
        {"token": "CCD", "rate": 0.0035, "timestamp": moment}
    )
    assert first["_id"] == again["_id"] == "USD/CCD-20260924T100020Z"


def test_a_naive_timestamp_is_read_as_utc():
    """CoinAPI hands back whatever its payload carried.

    Reading that as local time would file the point hours away from where it
    belongs, silently, and only for tokens that took the fallback route.
    """
    point = update_spot_retrieval.intraday_point(
        {"token": "CCD", "rate": 0.0035, "timestamp": datetime(2026, 9, 24, 10, 0, 20)}
    )
    assert point["_id"] == "USD/CCD-20260924T100020Z"
    assert point["timestamp"].tzinfo is timezone.utc


def test_a_different_timestamp_is_a_different_point():
    a = update_spot_retrieval.intraday_point(
        {"token": "CCD", "rate": 1.0, "timestamp": datetime(2026, 9, 24, 10, 0, 0)}
    )
    b = update_spot_retrieval.intraday_point(
        {"token": "CCD", "rate": 1.0, "timestamp": datetime(2026, 9, 24, 10, 10, 0)}
    )
    assert a["_id"] != b["_id"]


def test_ccd_is_appended_to_the_series_and_other_tokens_are_not(monkeypatch):
    moment = datetime(2026, 9, 24, 10, 0, 20, tzinfo=timezone.utc)
    monkeypatch.setattr(
        update_spot_retrieval,
        "fetch_rate_from_coinapi",
        lambda context, token, client: _ccd_rate(moment)(token)[1],
    )
    mongodb = _mongodb(translations=())
    perform_spot_retrieval_update(_context(), ["CCD", "BTC"], mongodb)

    series = mongodb.utilities[CollectionsUtilities.exchange_rates_intraday]
    assert len(series.bulk_writes) == 1
    written = series.bulk_writes[0]
    assert len(written) == 1, "only CCD belongs in the series"


def test_the_retention_is_declared_on_every_run(monkeypatch):
    """create_index is idempotent, and doing it here means recreating the
    collection cannot quietly drop the retention."""
    moment = datetime(2026, 9, 24, 10, 0, 20, tzinfo=timezone.utc)
    monkeypatch.setattr(
        update_spot_retrieval,
        "fetch_rate_from_coinapi",
        lambda context, token, client: _ccd_rate(moment)(token)[1],
    )
    mongodb = _mongodb(translations=())
    perform_spot_retrieval_update(_context(), ["CCD"], mongodb)

    series = mongodb.utilities[CollectionsUtilities.exchange_rates_intraday]
    assert series.indexes == [
        ("timestamp", {"expireAfterSeconds": update_spot_retrieval.INTRADAY_RETENTION_DAYS * 86400})
    ]


def test_a_broken_series_write_does_not_fail_the_spot_run(monkeypatch):
    """The spot rates are this job's duty; the series is a chart's convenience."""
    moment = datetime(2026, 9, 24, 10, 0, 20, tzinfo=timezone.utc)
    monkeypatch.setattr(
        update_spot_retrieval,
        "fetch_rate_from_coinapi",
        lambda context, token, client: _ccd_rate(moment)(token)[1],
    )

    def explode(*args, **kwargs):
        raise RuntimeError("mongo is having a day")

    monkeypatch.setattr(update_spot_retrieval, "store_intraday_points", explode)
    mongodb = _mongodb(translations=())

    written, failed, unpriceable = perform_spot_retrieval_update(_context(), ["CCD"], mongodb)

    assert written == ["CCD"], "the spot rate still landed"
    assert mongodb.utilities[CollectionsUtilities.exchange_rates].bulk_writes


# A token CoinAPI will not price is not an incident
#
# Sentry's Dagster integration ships every error-level log line as an event. For
# the week to 2026-09-27 two of them -- BNB and UMB, both 403 from CoinAPI --
# accounted for 4,134 of the 4,200 events on the celery project, one per token
# per cycle, forever. The condition is real but it is a configuration gap, and
# perform_spot_retrieval_update already reports it: the token lands in `failed`
# or `unpriceable` and the run summary names it once. The per-token line is a
# duplicate of an alert that already exists, so it belongs below error level.


def test_a_token_coinapi_will_not_price_is_logged_below_error(monkeypatch):
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(403))
    context = _context()

    result = update_spot_retrieval.fetch_rate_from_coinapi(context, "BNB", client=None)

    assert result is None
    assert context.errors == []
    assert any("No spot rate for BNB" in line for line in context.warnings)
    assert any("403" in line for line in context.warnings)


def test_a_raising_coinapi_is_still_an_error(monkeypatch):
    """An exception is not a priced-out token -- that one stays an alert."""

    def _boom(token, client):
        raise RuntimeError("connection reset")

    monkeypatch.setattr(update_spot_retrieval, "coinapi", _boom)
    context = _context()

    result = update_spot_retrieval.fetch_rate_from_coinapi(context, "BNB", client=None)

    assert result is None
    assert any("Error in CoinAPI call for BNB" in line for line in context.errors)


def test_the_run_summary_is_still_where_the_alert_lives(monkeypatch):
    """Dropping the per-token level must not cost the caller its classification."""
    monkeypatch.setattr(update_spot_retrieval, "coinapi", _no_rate(403))
    monkeypatch.setattr(update_spot_retrieval, "coingecko_rates", _gecko_none())
    mongodb = _mongodb(translations=("BNB",))

    written, failed, unpriceable = perform_spot_retrieval_update(
        _context(), ["BNB", "UMB"], mongodb
    )

    assert written == []
    assert failed == ["BNB"]  # has a CoinGecko id and still got nothing
    assert unpriceable == ["UMB"]  # no id at all, CoinAPI was the only route
