"""Which tokens fetch history from CoinGecko, and which are left alone.

USDR was in the list under the CoinGecko id `stablr-usd`. On 2026-11-29 CoinGecko
began answering 404 "coin not found" for it (a search for "stablr" now finds only
StablR Euro), and the response was swallowed, so the USDR partition of
j_historical_rates failed -- and would have every night. Its stored history had
been frozen since 2026-08-27 anyway. Both StablR tokens, USDR and EURR, are
shutting down, so neither is fetched. A token that is not in the list counts as
done, as it does for every other unsupported token.
"""

import pytest

from ccdexplorer.dagster_nightrunner.nightrunner import update_historical_rates as mod


@pytest.fixture
def fetched(monkeypatch):
    """The tokens coingecko_historical was asked about; it finds no data."""
    asked = []

    async def fake(context, token):
        asked.append(token)
        return []

    monkeypatch.setattr(mod, "coingecko_historical", fake)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return asked


@pytest.mark.parametrize("token", ["USDR", "EURR"])
async def test_a_stablr_token_is_not_fetched_and_does_not_fail(fetched, token):
    assert await mod.perform_historical_rates_update(None, token, None) is True
    assert fetched == []


async def test_a_supported_token_is_still_fetched(fetched):
    # no data back -> not materialized: the failure this partition used to give
    assert await mod.perform_historical_rates_update(None, "ETH", None) is False
    assert fetched == ["ETH"]
