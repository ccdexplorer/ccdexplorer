from __future__ import annotations

import asyncio
from contextvars import ContextVar
from contextlib import contextmanager
import base64
import datetime as dt
import io
import json
import math
import re
import ipaddress
import typing
from datetime import timedelta
from enum import Enum
from functools import lru_cache
from collections.abc import Mapping
from typing import Any, Optional

import base58
import cachetools
import cbor2
import dateutil
import dateutil.parser
import httpx2 as httpx
import markupsafe
import plotly.graph_objects as go

# from urllib import request
import plotly.io as pio

# og_cards imports nothing from this module (only PIL and the stdlib), so
# this direction is safe; the cards and the chart images want the same
# bounded store of finished PNGs.
from ccdexplorer.ccdexplorer_site.app.og_cards import PngCache
from ccdexplorer.cis.core import CIS
from ccdexplorer.domain.generic import NET
from ccdexplorer.domain.mongo import (
    MongoTypeLoggedEventV2,
    MongoTypeTokensTag,
    TokenMetaData,
    depositCIS2TokensEvent,
    transferCIS2TokensEvent,
    withdrawCIS2TokensEvent,
)

#
from ccdexplorer.domain.s7 import (
    SpaceSevenEvents,
    s7_contract_to_erc_version,
    s7_erc721_v1_AddTraderEvent,
    s7_erc721_v2_AddTraderEvent,
    s7_erc1155_v1_AddTraderEvent,
)
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_AccountAddress,
    CCD_AccountInfo,
    CCD_BlockInfo,
    CCD_ContractAddress,
    CCD_RejectReason,
    CCD_SponsorDetails,
    CCD_UpdatePayload,
)
from ccdexplorer.site_user import SiteUser
from ccdexplorer.schema_parser import Schema
from dateutil.relativedelta import relativedelta
from markupsafe import escape
from fastapi import FastAPI, HTTPException, Request, Response
from plotly.graph_objs.layout._template import Template
from pydantic import BaseModel, ConfigDict, ValidationError
from rich import print

# from ccdexplorer.ccdexplorer_site.app.classes.dressingroom import MakeUp

s7 = SpaceSevenEvents()

# --- Session cookie -------------------------------------------------------- #
ACCESS_TOKEN_COOKIE = "access-token"
ACCESS_TOKEN_MAX_AGE = 30 * 24 * 60 * 60  # 30 days, in seconds

#: The largest page any table offers (the last entry of its size selector),
#: and the api's own REQUEST_LIMIT. A larger page is not one a person asked for.
PAGE_SIZE_MAX = 500


def _access_cookie_secure(request: Request) -> bool:
    """Use Secure cookies whenever the site is served over https (not local dev)."""
    try:
        return str(request.app.env.get("SITE_URL") or "").startswith("https")
    except Exception:
        return False


def set_access_token_cookie(request: Request, response: Response, token: str) -> None:
    """Set the site session cookie with hardened attributes.

    ``HttpOnly`` keeps it out of JavaScript (so XSS can't steal the session),
    ``Secure`` restricts it to https in production, and ``SameSite=Lax`` still
    allows the top-level ``/token/{code}`` navigation from the bot's link while
    blocking cross-site subrequests (CSRF).
    """
    response.set_cookie(
        key=ACCESS_TOKEN_COOKIE,
        value=token,
        max_age=ACCESS_TOKEN_MAX_AGE,
        httponly=True,
        secure=_access_cookie_secure(request),
        samesite="lax",
        path="/",
    )


def clear_access_token_cookie(request: Request, response: Response) -> None:
    """Delete the session cookie using attributes that match how it was set."""
    response.delete_cookie(
        key=ACCESS_TOKEN_COOKIE,
        httponly=True,
        secure=_access_cookie_secure(request),
        samesite="lax",
        path="/",
    )


class TypeContentsCategories(Enum):
    transfer = "Transfers"
    smart_contract = "Smart Cts"
    data_registered = "Data"
    staking = "Staking"
    identity = "Identity"
    chain = "Chain"
    rejected = "Rejected"
    plt = "PLT"
    meta_update_effect = "PLT Lock"


class TypeContentsCategoryColors(Enum):
    transfer = ("#33C364",)
    smart_contract = ("#E87E90", "#7939BA", "#B37CDF")
    data_registered = ("#48A2AE",)
    staking = ("#8BE7AA",)
    identity = ("#F6DB9A",)
    chain = ("#FFFDE4",)
    rejected = ("#DC5050",)
    plt = ("#4A90E2",)
    meta_update_effect = ("#4A90E2",)


class TypeContents(BaseModel):
    display_str: str
    category: TypeContentsCategories
    color: str


tx_type_translation = {}
# smart contracts
tx_type_translation["module_deployed"] = TypeContents(
    display_str="new module",
    category=TypeContentsCategories.smart_contract,
    color=TypeContentsCategoryColors.smart_contract.value[0],
)
tx_type_translation["contract_initialized"] = TypeContents(
    display_str="new contract",
    category=TypeContentsCategories.smart_contract,
    color=TypeContentsCategoryColors.smart_contract.value[1],
)
tx_type_translation["contract_update_issued"] = TypeContents(
    display_str="contract updated",
    category=TypeContentsCategories.smart_contract,
    color=TypeContentsCategoryColors.smart_contract.value[2],
)

# account transfer
tx_type_translation["account_transfer"] = TypeContents(
    display_str="transfer",
    category=TypeContentsCategories.transfer,
    color=TypeContentsCategoryColors.transfer.value[0],
)
tx_type_translation["transferred_with_schedule"] = TypeContents(
    display_str="scheduled transfer",
    category=TypeContentsCategories.transfer,
    color=TypeContentsCategoryColors.transfer.value[0],
)
tx_type_translation["transferred_to_encrypted"] = TypeContents(
    display_str="transfer (encrypted)",
    category=TypeContentsCategories.transfer,
    color=TypeContentsCategoryColors.transfer.value[0],
)
tx_type_translation["encrypted_amount_transferred"] = TypeContents(
    display_str="transfer (encrypted)",
    category=TypeContentsCategories.transfer,
    color=TypeContentsCategoryColors.transfer.value[0],
)
tx_type_translation["transferred_to_public"] = TypeContents(
    display_str="transfer (encrypted)",
    category=TypeContentsCategories.transfer,
    color=TypeContentsCategoryColors.transfer.value[0],
)

# staking
tx_type_translation["baker_added"] = TypeContents(
    display_str="validator added",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_removed"] = TypeContents(
    display_str="validator removed",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_stake_updated"] = TypeContents(
    display_str="validator updated",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_restake_earnings_updated"] = TypeContents(
    display_str="validator updated",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_restake_earnings_updated"] = TypeContents(
    display_str="validator updated",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_keys_updated"] = TypeContents(
    display_str="validator updated",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

tx_type_translation["baker_configured"] = TypeContents(
    display_str="validator configured",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)

# tx_type_translation["validator_added"] = TypeContents(
#     display_str="validator added",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_removed"] = TypeContents(
#     display_str="validator removed",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_stake_updated"] = TypeContents(
#     display_str="validator updated",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_restake_earnings_updated"] = TypeContents(
#     display_str="validator updated",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_restake_earnings_updated"] = TypeContents(
#     display_str="validator updated",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_keys_updated"] = TypeContents(
#     display_str="validator updated",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )

# tx_type_translation["validator_configured"] = TypeContents(
#     display_str="validator configured",
#     category=TypeContentsCategories.staking,
#     color=TypeContentsCategoryColors.staking.value[0],
# )


tx_type_translation["create_plt"] = TypeContents(
    display_str="create PLT",
    category=TypeContentsCategories.plt,
    color=TypeContentsCategoryColors.plt.value[0],
)

tx_type_translation["token_update_effect"] = TypeContents(
    display_str="PLT - token update",
    category=TypeContentsCategories.plt,
    color=TypeContentsCategoryColors.plt.value[0],
)

tx_type_translation["meta_update_effect"] = TypeContents(
    display_str="PLT - lock update",
    category=TypeContentsCategories.meta_update_effect,
    color=TypeContentsCategoryColors.meta_update_effect.value[0],
)

for event_type in [
    "transfer",
    "mint",
    "burn",
    "add allow list",
    "remove allow list",
    "pause",
    "unpause",
]:
    tx_type_translation[f"token_update_effect-{event_type}"] = TypeContents(
        display_str=f"PLT - {event_type}",
        category=TypeContentsCategories.plt,
        color=TypeContentsCategoryColors.plt.value[0],
    )


tx_type_translation["delegation_configured"] = TypeContents(
    display_str="delegation configured",
    category=TypeContentsCategories.staking,
    color=TypeContentsCategoryColors.staking.value[0],
)
# credentials
tx_type_translation["credential_keys_updated"] = TypeContents(
    display_str="credentials updated",
    category=TypeContentsCategories.identity,
    color=TypeContentsCategoryColors.identity.value[0],
)

tx_type_translation["credentials_updated"] = TypeContents(
    display_str="credentials updated",
    category=TypeContentsCategories.identity,
    color=TypeContentsCategoryColors.identity.value[0],
)

tx_type_translation["credentials_updated"] = TypeContents(
    display_str="credentials updated",
    category=TypeContentsCategories.identity,
    color=TypeContentsCategoryColors.identity.value[0],
)
# data registered
tx_type_translation["data_registered"] = TypeContents(
    display_str="data registered",
    category=TypeContentsCategories.data_registered,
    color=TypeContentsCategoryColors.data_registered.value[0],
)

# rejected
for reason in CCD_RejectReason.model_fields:
    tx_type_translation[reason] = TypeContents(
        display_str=reason.replace("_", " "),
        category=TypeContentsCategories.rejected,
        color=TypeContentsCategoryColors.rejected.value[0],
    )

payload_translation = {}
payload_translation["protocol_update"] = "protocol"
payload_translation["election_difficulty_update"] = "election difficulty"
payload_translation["euro_per_energy_update"] = "EUR per NRG"
payload_translation["micro_ccd_per_euro_update"] = "CCD per EUR"
payload_translation["foundation_account_update"] = "foundation account"
payload_translation["mint_distribution_update"] = "mint distribution"
payload_translation["transaction_fee_distribution_update"] = "tx fee distribution"
payload_translation["baker_stake_threshold_update"] = "validator stake threshold"
payload_translation["root_update"] = "root"
payload_translation["level_1_update"] = "level 1"
payload_translation["add_anonymity_revoker_update"] = "add anonymity revoker"
payload_translation["add_identity_provider_update"] = "add identity provider"
payload_translation["cooldown_parameters_cpv_1_update"] = "cooldown parameters"
payload_translation["pool_parameters_cpv_1_update"] = "pool parameters"
payload_translation["time_parameters_cpv_1_update"] = "time parameters"
payload_translation["mint_distribution_cpv_1_update"] = "mint distribution"
payload_translation["validator_score_parameters_update"] = "validator score parameters"
payload_translation["mint_distribution_cpv_1_update"] = "mint distribution"
payload_translation["finalization_committee_parameters_update"] = (
    "finalization committee parameters"
)
payload_translation["gas_rewards_update"] = "GAS rewards"
payload_translation["gas_rewards_cpv_2_update"] = "GAS rewards"
payload_translation["timeout_parameters_update"] = "timeout parameters"
payload_translation["min_block_time_update"] = "min block time"
payload_translation["block_energy_limit_update"] = "block energy limit"
# payload_translation["create_plt_update"] = "create PLT"


# update
for payload in CCD_UpdatePayload.model_fields:
    if payload == "create_plt_update":
        # covered as an account transaction
        continue
    tx_type_translation[payload] = TypeContents(
        display_str=payload_translation[payload],
        category=TypeContentsCategories.chain,
        color=TypeContentsCategoryColors.chain.value[0],
    )

# identity
tx_type_translation["normal"] = TypeContents(
    display_str="account creation",
    category=TypeContentsCategories.identity,
    color=TypeContentsCategoryColors.identity.value[0],
)

tx_type_translation["initial"] = TypeContents(
    display_str="account creation",
    category=TypeContentsCategories.identity,
    color=TypeContentsCategoryColors.identity.value[0],
)

UTC = dt.timezone.utc


# The recurring job refreshes the CoinMarketCap document every ten minutes
# (`*/10 * * * *`), so thirty is three missed runs -- late enough to mean
# something is broken rather than a run being slow.
PRICE_STALE_AFTER = dt.timedelta(minutes=30)


class PriceFreshness(BaseModel):
    """Whether the cached price is current, and how to say how old it is.

    The front page reads the price from a Mongo document that dagster's
    recurring job keeps warm. When that job stops, the page keeps rendering
    the last number it wrote with nothing to say it is old -- which is worse
    than showing nothing, because a stale price looks exactly like a current
    one. On 2026-10-26 it sat eighteen hours out of date that way.
    """

    is_stale: bool
    as_of: dt.datetime | None = None
    age: dt.timedelta | None = None
    age_text: str = "unknown"


def _age_text(age: dt.timedelta) -> str:
    """Minutes and hours, because the threshold is half an hour.

    `humanize_age` is the general helper, but it works in calendar days and
    calls anything under one "today" -- so an eighteen-hour-old price would
    read as current, which is the whole thing being reported here.
    """
    minutes = int(age.total_seconds() // 60)
    if minutes < 1:
        return "just now"
    if minutes < 120:
        return f"{minutes} minute{'s' if minutes != 1 else ''} ago"
    hours = minutes // 60
    if hours < 48:
        return f"{hours} hour{'s' if hours != 1 else ''} ago"
    days = hours // 24
    return f"{days} day{'s' if days != 1 else ''} ago"


def price_freshness(
    last_updated: dt.datetime | str | None,
    now: dt.datetime | None = None,
    stale_after: dt.timedelta = PRICE_STALE_AFTER,
) -> PriceFreshness:
    """Read the timestamp CoinMarketCap stamped on the cached price.

    An absent or unreadable timestamp counts as stale. The number on the page
    came from somewhere, and if we cannot say when, a reader must not be told
    it is current -- the zeroed fallback the route builds when the api cannot
    be reached has no timestamp at all, and a price of 0 is certainly not now.

    A timestamp in the future is treated as current rather than as an error:
    clock skew between here and CoinMarketCap is not something to warn a
    reader about.
    """
    if now is None:
        now = dt.datetime.now(UTC)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=UTC)

    as_of = last_updated
    if isinstance(as_of, str):
        try:
            as_of = dt.datetime.fromisoformat(as_of.replace("Z", "+00:00"))
        except ValueError:
            as_of = None
    if not isinstance(as_of, dt.datetime):
        return PriceFreshness(is_stale=True)

    if as_of.tzinfo is None:
        as_of = as_of.replace(tzinfo=UTC)
    age = now - as_of
    if age < dt.timedelta(0):
        age = dt.timedelta(0)
    return PriceFreshness(
        is_stale=age > stale_after,
        as_of=as_of,
        age=age,
        age_text=_age_text(age),
    )


def humanize_age(timestamp: dt.datetime, now: dt.datetime | None = None) -> str:
    """
    Turn a datetime into:
      today / yesterday / 2 days ago / 3 weeks ago / 5 months ago / 2 years ago
    Falls back to YYYY-MM-DD for future datetimes.

    Rules:
      - < 7 days: "today", "yesterday", "N days ago"
      - < 28 days: "N week(s) ago"
      - >= 28 days: months/years via relativedelta on dates
    """

    # Normalize timezone
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    if now is None:
        now = dt.datetime.now(UTC)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=UTC)

    ts = timestamp.astimezone(UTC)
    ref = now.astimezone(UTC)

    # Future -> show date
    if ts > ref:
        return ts.strftime("%Y-%m-%d")

    # Work in calendar days for short ranges
    day_diff = (ref.date() - ts.date()).days

    if day_diff == 0:
        return "today"
    if day_diff == 1:
        return "yesterday"
    if day_diff < 7:
        return f"{day_diff} days ago"

    if day_diff < 28:
        weeks = day_diff // 7
        return f"{weeks} week{'s' if weeks != 1 else ''} ago"

    # Months / years: use relativedelta on dates (avoids residual-day confusion)
    rd = relativedelta(ref.date(), ts.date())

    if rd.years >= 1:
        return f"{rd.years} year{'s' if rd.years != 1 else ''} ago"

    # rd.years == 0 here
    months = rd.months if rd.months > 0 else 1  # safety: treat 0 months (>=28 days) as 1 month
    return f"{months} month{'s' if months != 1 else ''} ago"


def tx_type_translation_for_js():
    js_map = {
        k: {
            "display_str": v.display_str,
            "category": v.category.name,
            "color": v.color,
        }
        for k, v in tx_type_translation.items()
    }

    return js_map


def tx_type_translator(
    tx_type_contents: str,
    request_type: str,
    sponsor: CCD_SponsorDetails | None = None,
    x402: "X402 | None" = None,
) -> str | None:
    result = tx_type_translation.get(tx_type_contents, None)
    if result is None and "-" in tx_type_contents:
        # Unregistered event subtype (e.g. a PLT module event like "assign
        # admin roles" that isn't in the hardcoded transfer/mint/burn/...
        # list) -- fall back to the base type instead of showing nothing.
        result = tx_type_translation.get(tx_type_contents.split("-")[0], None)
    if result:
        result: TypeContents
        if request_type == "icon":
            if result.category == TypeContentsCategories.smart_contract:
                icon = f'<i style="color:{result.color};" class="bi bi-card-checklist"></i>'
            elif result.category == TypeContentsCategories.transfer:
                icon = f'<i style="color:{result.color};" class="bi bi-arrow-left-right" text-transfer"></i>'
            elif result.category == TypeContentsCategories.data_registered:
                icon = f'<i style="color:{result.color};" class="bi bi-clipboard-pulse"></i>'
            elif result.category == TypeContentsCategories.identity:
                icon = f'<i  style="color:{result.color};" class="bi bi-bag-plus"></i>'
            elif result.category == TypeContentsCategories.staking:
                icon = f'<i  style="color:{result.color};" class="bi bi-bar-chart-line-fill"></i>'
            elif result.category == TypeContentsCategories.rejected:
                icon = f'<i  style="color:{result.color};" class="bi bi-ban"></i>'
            elif result.category == TypeContentsCategories.plt:
                icon = (
                    f'<i  style="color:{result.color};" class="bi bi-wrench-adjustable-circle"></i>'
                )
            elif result.category == TypeContentsCategories.meta_update_effect:
                icon = f'<i  style="color:{result.color};" class="bi bi-lock-fill"></i>'
            elif result.category == TypeContentsCategories.chain:
                icon = '<img class="tiny-logo" src="/static/logos/small-logo-grey.png" alt="small-logo" height="16px" width="16px">'

            if sponsor and result.category != TypeContentsCategories.chain:
                icon = (
                    '<i title="Sponsored Account Transaction" style="color:#F6DB9A;" class="bi bi-people-fill"></i> '
                    + icon
                )
            if x402:
                icon = f"{x402.icon} {icon}"
            return icon
        else:
            return result.display_str


class ProcessEventRequest(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    contract_address: CCD_ContractAddress
    token_metadata: Optional[TokenMetaData] = None
    event: str
    entrypoint: Optional[str] = None
    net: str
    user: Optional[SiteUser] = None
    tags: Optional[dict] = None
    logged_event_from_collection: Optional[MongoTypeLoggedEventV2] = None
    httpx_client: httpx.AsyncClient
    token_information: Optional[MongoTypeTokensTag] = None
    token_addresses_with_markup: Optional[dict] = None
    app: typing.Any = None


def add_watermark_to_plot(fig: go.Figure, request: Request) -> go.Figure:
    if request.method == "GET":
        fig.add_annotation(
            text="<b>CCDExplorer.io</b>",
            x=0.5,
            y=0.5,
            xref="paper",
            yref="paper",
            showarrow=False,
            xanchor="center",
            yanchor="middle",
            textangle=0,
            font=dict(
                family="Inter, DejaVu Sans, Liberation Sans, Arial, sans-serif",
                size=48,
                color="rgba(220, 220, 220, 0.12)",
            ),
        )
    return fig


plot_info = {
    "ccd_kraken_1m": {
        "description": "CCD/USD 1-minute candles and volume from Kraken. Thinly traded at this resolution -- many candles have no trades at all.",
    },
    "ccd_kraken_5m": {
        "description": "CCD/USD 5-minute candles and volume from Kraken. Thinly traded at this resolution -- many candles have no trades at all.",
    },
    "ccd_kraken_15m": {
        "description": "CCD/USD 15-minute candles and volume from Kraken. Thinly traded at this resolution -- many candles have no trades at all.",
    },
    "ccd_kraken_30m": {
        "description": "CCD/USD 30-minute candles and volume from Kraken. Thinly traded at this resolution -- many candles have no trades at all.",
    },
    "ccd_kraken_1h": {
        "description": "CCD/USD 1-hour candles and volume from Kraken, the order book rather than the chain's fee rate.",
    },
    "ccd_kraken_4h": {
        "description": "CCD/USD 4-hour candles and volume from Kraken, the order book rather than the chain's fee rate.",
    },
    "ccd_kraken_1d": {
        "description": "CCD/USD daily candles and volume from Kraken, the order book rather than the chain's fee rate.",
    },
    "ccd_price_24h": {
        "description": "The CCD price over the last 24 hours, from the chain's own CCD/EUR rate, ending on the current spot price.",
    },
    "ccd_price_90d": {
        "description": "The CCD price over the last 90 days, from the chain's own CCD/EUR rate, ending on the current spot price.",
    },
    "ccd_price_1y": {
        "description": "The CCD price over the last year, from the chain's own CCD/EUR rate, ending on the current spot price.",
    },
    "accounts_per_day": {
        "description": "Number of new accounts created per day on the Concordium blockchain.",
    },
    "daily_limits": {
        "description": "How many CCD do you need to hold to reach the top 100/250?",
    },
    "realized_prices": {
        "description": "Realized Price is a valuation metric showing the average price at which all existing coins were last moved or purchased on-chain, acting as the network's collective cost basis.",
    },
    "network_activity_tps": {
        "description": "This chart displays both a measure for activity as measured as CCD transferred per day, as well as the traditional TPS (transactions per second) metric.",
    },
    "transaction_types": {
        "description": "This chart displays different high level transaction types.",
    },
    "fee_stabilization": {
        "description": "This chart measures the cost for a regular transfer on the blockchain, highlighting the fee stabilization mechanism.",
    },
    "transaction_fees": {
        "description": "This chart shows how much transaction fees have been paid on the Concordium blockchain over time.",
    },
    "ccd_on_exchanges": {
        "description": "This chart shows the balance of CCD held on various exchanges over time.",
    },
    "exchange_wallets": {
        "description": "This chart shows the count of exchange wallets (=aliases) over time.",
    },
    "staking_open_pool_count": {
        "description": "This chart shows the count of open pools for staking over time.",
    },
    "staking_delegator_count": {
        "description": "This chart shows the count of delegators over time.",
    },
    "staking_avg_delegator_per_pool_count": {
        "description": "This chart shows the average count of delegators per pool over time.",
    },
    "staking_avg_delegator_stake": {
        "description": "This chart shows the average stake of delegators over time.",
    },
    "staking_restaked_rewards": {
        "description": "This chart shows the percentage of daily rewards restaked over time.",
    },
    "staking_distribution_of_rewards": {
        "description": "This chart shows the daily breakdown of rewards over time.",
    },
    "staking_percentage_staked": {
        "description": "This chart shows the daily percentage of all outstanding CCD that is staked over time.",
    },
    "staking_validator_count": {
        "description": "This chart shows the count of validators over time.",
    },
    "staking_validator_staked_amounts": {
        "description": "This chart shows the amounts validators have staked and their (delegated) pool sizes over time.",
    },
    "ccd_balance_usd_value": {
        "description": "This chart shows the USD value of an account's CCD balance over time.",
        "page_url": "https://ccdexplorer.io/mainnet/account/",
    },
}


# The app's lifespan starts kaleido's persistent server (one headless Chromium,
# reused for every render) instead of the default of launching a fresh
# Chromium subprocess per pio.to_image() call. Its task queue
# (kaleido/_sync_server.py) processes one render at a time and hands results
# back via a separate queue matched up purely by call order -- concurrent
# callers can each end up with the *other* caller's image. Our own lock keeps
# exactly one render in flight at a time, which also matches the server's
# actual (serial) throughput, so there's no concurrency to give up.
_KALEIDO_RENDER_LOCK = asyncio.Lock()

# Measured against production: ~0.9s per chart image, every single time, and
# the lock above means concurrent callers queue behind each other. That is fine
# for one person sharing one link and bad for a link going around a group,
# where the tenth crawler waits nine seconds and ten identical Chromium renders
# have been paid for.
#
# The figures behind these only move when the nightly statistics do, and the
# image branch is a GET with no body, so `get_theme_from_request` always
# returns "dark" and `add_watermark_to_plot` always adds the watermark. The
# path is therefore the whole of the input, which makes it the whole of the
# cache key.
# Its own bound rather than the shared 256: that was comfortable at about
# eighty plot keys, and window and grouping combinations push well past it.
# Overflowing evicts the warmed defaults first, which is the worst thing it
# could drop.
_PLOT_IMAGES = PngCache(max_entries=512)
PLOT_IMAGE_TTL = 3600

#: Charts whose png must expire sooner than the default hour, keyed by chart
#: name. Each of these draws 120 candles of its own interval, so ccd_kraken_1m
#: covers two hours and an hour-old image of it has missed half of what it
#: claims to show. The chart bot buckets its image urls on these same numbers,
#: so Telegram refetches exactly when there is something new to fetch -- keep
#: the two in step.
PLOT_IMAGE_TTL_BY_CHART = {
    "ccd_kraken_1m": 60,
    "ccd_kraken_5m": 300,
    "ccd_kraken_15m": 900,
    "ccd_kraken_30m": 1800,
}


def plot_image_ttl(path: str) -> int:
    """How long this chart's rendered png may be served for."""
    parts = path.rstrip("/").split("/")
    name = parts[-2] if len(parts) >= 2 and parts[-1] == "image.png" else ""
    return PLOT_IMAGE_TTL_BY_CHART.get(name, PLOT_IMAGE_TTL)


#: Refreshed a little before they expire, so nobody ever waits on a cold
#: render. Every chart on this list is redrawn on this interval whether or not
#: anyone asked, which costs about eighteen seconds of kaleido an hour and
#: saves the first visitor after each expiry from paying all of it at once.
PLOT_WARM_INTERVAL_MINUTES = 50


#: /plots/<net>/<name>/image.png, with the net still a placeholder.
_PLOT_IMAGE_ROUTE = re.compile(r"^/plots/\{net\}/([a-z0-9_]+)/image\.png$")


def plot_image_paths(app, net: str = "mainnet") -> list[str]:
    """Every chart image this app serves, as concrete paths.

    Read off the app's own routes rather than from a list, so a chart added to
    the site is warmed without anyone remembering to add it anywhere. Reading
    plot_info instead would be wrong: it carries an entry for
    ccd_balance_usd_value, which is per-account and has no plots/ route, so
    warming it would just 404 once an hour forever.
    """
    names = set()
    for route in app.routes:
        match = _PLOT_IMAGE_ROUTE.match(getattr(route, "path", "") or "")
        if match:
            names.add(match.group(1))
    return [f"/plots/{net}/{name}/image.png" for name in sorted(names)]


#: Set only while the warmer is refreshing a chart. A ContextVar and not a query
#: parameter on purpose: the warmer reaches the route in-process through
#: ASGITransport, so the context carries into the handler, while a visitor has
#: no way to set it. A refresh anyone could request is a way to make the site
#: redraw forty charts on demand.
_FORCE_PLOT_RENDER: ContextVar[bool] = ContextVar("force_plot_render", default=False)


@contextmanager
def forcing_plot_render():
    """Redraw the chart inside this block even though it is cached.

    The warmer used to evict the entry and then re-request the path, which left
    the chart with no entry at all while it was being drawn -- and the render
    lock is global, so a reader arriving then waited for a render they did not
    ask for. Rendering first and overwriting means the entry is never absent.
    """
    token = _FORCE_PLOT_RENDER.set(True)
    try:
        yield
    finally:
        _FORCE_PLOT_RENDER.reset(token)


def empty_chart_figure(theme: str, message: str = "No data for this range") -> go.Figure:
    """A chart with nothing to draw, that says so.

    Returning a bare Figure drew an empty pair of axes, which a reader takes
    for a flat line at zero -- a claim about the data rather than an absence
    of it. Several handlers did exactly that on an empty API result.
    """
    fig = go.Figure(layout={"template": ccdexplorer_plotly_template(theme), "height": 400})
    fig.add_annotation(
        text=message,
        xref="paper",
        yref="paper",
        x=0.5,
        y=0.5,
        showarrow=False,
        font=dict(size=16, color="#8A8F98"),
    )
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return fig


def plot_warm_targets(app, net: str = "mainnet") -> list[tuple[str, dict]]:
    """Every chart image to redraw on a sweep, with the parameters to draw it at.

    A chart with a spec is warmed in the state it opens in and no other.
    Warming every window and grouping would be 25 charts x 4 windows x 3
    groupings x 2 themes = 600 renders a sweep at roughly two seconds each --
    twenty minutes of kaleido per fifty-minute cycle, almost all of it for
    pictures nobody asked for. A tap on a non-default button pays one render
    and then caches for the hour.

    A spec-backed chart is warmed at two urls, because it is asked for at
    two and they are separate cache entries:

    * the path form, which the bot's buttons ask for;
    * the stateless /image.png, which is the og:image of the shareable plot
      page and so what Telegram fetches for every link shared so far.

    The state goes in the path and not the query. Asked as
    `?grouping=weekly`, the stateless route answers 308 to the path that
    means the same thing, and the warmer's client does not follow
    redirects: every spec-backed chart recorded a 308 and warmed nothing.
    """
    from ccdexplorer.charts import ChartState
    from ccdexplorer.charts.paths import format_month
    from ccdexplorer.charts.registry import BY_NAME

    targets = []
    for path in plot_image_paths(app, net):
        name = path.split("/")[-2]
        spec = BY_NAME.get(name)
        if spec is None or not spec.groupings:
            # Not migrated yet, or intraday: no window or grouping to pass.
            targets.append((path, {}))
            continue
        state = ChartState.from_query(spec, {})
        targets.append(
            (
                f"/plots/{net}/{name}/{state.grouping.value}"
                f"/{format_month(state.start)}/{format_month(state.end)}/image.png",
                {},
            )
        )
        targets.append((path, {}))
    return targets


def evict_plot_image(path: str) -> None:
    """Drop a rendered chart, so the next request for it redraws."""
    _PLOT_IMAGES.discard(path)


#: A cover is the chart without its chrome, at thumbnail size. The index
#: carries the category name beside it and a legend is unreadable this
#: small, so both come off.
COVER_WIDTH = 520
COVER_HEIGHT = 260


def as_cover(fig: go.Figure) -> go.Figure:
    """The same figure, stripped to what reads at 520x260."""
    fig.update_layout(
        title=None,
        showlegend=False,
        margin=dict(l=4, r=4, t=4, b=4),
        height=COVER_HEIGHT,
    )
    return fig


#: Charts served under /plots that are not in the chart registry, and the
#: gallery category that shows them. Only one so far: the top-50 validator
#: stake chart is a live snapshot of the current payday rather than a
#: date-keyed series, so it has no spec -- and so it was the one chart whose
#: "View chart on CCDExplorer.io" still fell back to a /statistics tab.
#:
#: ccd_balance_usd_value is deliberately absent: it is per-account, and its
#: link belongs to the account rather than to any chart category.
CATEGORY_FOR_SPECLESS_PLOT = {
    "staking_validator_staked_amounts": "staking",
}


def chart_page_url(name: str, request: Request) -> str:
    """Where "View chart on CCDExplorer.io" should lead, or "" if unknown.

    plot_info carries a page_url per chart, written when the charts lived
    under /statistics tabs and hardcoded to mainnet. They do not live there
    any more: the Kraken plot page offered a link to
    /mainnet/statistics/exchanges, which is not a page showing that chart.

    Read off the registry instead -- the chart's own page where it has one,
    and otherwise the category it sits in, which is the nearest thing that
    does show it.

    Through chart_path rather than built from the slug, because a page is not
    always at its chart's own slug: the seven Kraken intervals share one, and
    /mainnet/charts/ccd-kraken-4h is a 404.
    """
    from ccdexplorer.charts import chart_path
    from ccdexplorer.charts.registry import spec_for_plot

    segments = request.url.path.strip("/").split("/")
    net = segments[1] if len(segments) > 1 else "mainnet"

    spec = spec_for_plot(name)
    if spec is None:
        category = CATEGORY_FOR_SPECLESS_PLOT.get(name)
        return f"/{net}/charts/category/{category}" if category else ""
    if spec.has_page:
        return chart_path(spec, None, net)
    return f"/{net}/charts/category/{spec.category}"


async def return_plot_response(fig: go.Figure, request: Request, title: str):
    figure_key = request.url.path.split("/")[-1]
    fig = add_watermark_to_plot(fig, request)
    if "image.png" in request.url.path:
        # ?cover=1 asks for the index thumbnail. Handled here rather than in
        # the cover generator so that every chart can be a cover, including
        # the ones the generic builder cannot draw -- the Kraken candles and
        # PLT's TVL both have their own handler, and this reaches them the
        # same way a reader does.
        cover = request.query_params.get("cover")
        if cover:
            fig = as_cover(fig)
        # Resolved here rather than passed in, so none of the twenty-odd call
        # sites has to change. From the query string only: this branch is a
        # GET, and reading a body it does not have blocks.
        theme = theme_from_query(request)
        cache_key = plot_cache_key(request.url.path, theme, dict(request.query_params))
        ttl = plot_image_ttl(request.url.path)
        refreshing = _FORCE_PLOT_RENDER.get()
        # A refresh ignores the cache on the way in, but does not clear it: the
        # old image keeps being served until the new one is ready.
        cached = None if refreshing else _PLOT_IMAGES.get(cache_key)
        if cached is None:
            async with _KALEIDO_RENDER_LOCK:
                # Checked again under the lock. A burst of crawlers for the
                # same link all miss together, and without this each would go
                # on to render the identical figure in turn. A refresh skips
                # the re-check, or it would find the entry it is replacing.
                cached = None if refreshing else _PLOT_IMAGES.get(cache_key)
                if cached is None:
                    width = COVER_WIDTH if cover else 720
                    height = COVER_HEIGHT if cover else None
                    img_bytes = await asyncio.get_running_loop().run_in_executor(
                        None,
                        lambda: pio.to_image(fig, format="png", width=width, height=height),
                    )
                    _PLOT_IMAGES.put(cache_key, img_bytes, ttl)
                    cached = (img_bytes, ttl)
        img_bytes, max_age = cached
        return Response(
            content=img_bytes,
            media_type="image/png",
            headers={
                "Cache-Control": f"public, max-age={max_age}",
                # A url with no theme parameter answers light or dark
                # depending on bsTheme, so a shared cache that keys on the
                # url alone will hand one reader's theme to the next. The
                # browser already did it to a single reader: tiles cached
                # in dark were served to a page that had switched to light.
                "Vary": "Cookie, Accept-Encoding",
            },
        )

    else:
        if request.method == "POST":
            return fig.to_html(
                config={"responsive": True, "displayModeBar": False},
                full_html=False,
                include_plotlyjs=False,
            )
        else:
            # include_plotlyjs=True embeds the whole plotly bundle, producing a
            # ~5MB string (measured ~9ms, vs ~0.8ms for the POST branch above).
            # Small, but it's pure CPU on the event loop for no reason -- the
            # PNG branch already hands its render to an executor.
            fig_html = await asyncio.get_running_loop().run_in_executor(
                None,
                lambda: fig.to_html(
                    config={"responsive": True, "displayModeBar": False},
                    full_html=True,
                    include_plotlyjs=True,
                ),
            )

            page_url = plot_info.get(figure_key, {}).get("page_url", "")
            if figure_key == "ccd_balance_usd_value":
                page_url += request.url.path.split("/")[-2]
            else:
                page_url = chart_page_url(figure_key, request) or page_url
            return request.app.templates.TemplateResponse(
                request,
                "base/plots_og.html",
                {
                    "request": request,
                    "plot_title": title,
                    "plot_url": "https://ccdexplorer.io" + request.url.path + "/image.png",
                    "og_url": str(request.url),
                    "canonical_page_url": page_url,
                    "page_url": page_url,
                    "plot_description": plot_info.get(figure_key, {}).get("description", ""),
                    "plot_html": fig_html,
                    # The page used to hardcode dark while the figure drawn
                    # into it followed the cookie. They agreed only while
                    # the fallback was also dark; once a request that says
                    # nothing got light -- which is what Telegram's in-app
                    # browser sends -- the caption link opened a dark page
                    # around a light chart.
                    "theme": theme_from_query(request),
                    "env": request.app.env,
                },
            )

            return


def ccdexplorer_plotly_template(theme: str) -> Template:
    rng = [
        "#EE9B54",
        "#F7D30A",
        "#6E97F7",
        "#F36F85",
        "#AE7CF7",
        "#508A86",
        "#005B58",
        # "#0E2625",
    ]
    primary_font = "sans-serif, Arial Black"
    ccdexplorer_template = go.layout.Template()
    if theme == "dark":
        paper_bgcolor = "#0A0A0A"
        font_color = "white"
    else:
        paper_bgcolor = "#fff"
        font_color = "black"
    ccdexplorer_template.layout = go.Layout(
        paper_bgcolor=paper_bgcolor,
        plot_bgcolor=paper_bgcolor,
        colorway=rng,
        font_color=font_color,
        font_family=primary_font,
        font_size=18,
        title_font_family=primary_font,
        title_font_size=14,
        title_font_color="grey",
        title_xref="container",
        title_yref="container",
        title_x=0.5,
        title_y=0.96,
        title_xanchor="center",
        title_yanchor="top",
        title_pad_l=0,
        title_pad_r=0,
        title_pad_t=6,
        title_pad_b=0,
        showlegend=True,
        legend_font_family=primary_font,
        legend_font_size=12,
        legend_orientation="v",
        legend_y=-0.52,
        legend_x=0.0,
        legend_title_font_family=primary_font,
        legend_title_font_size=12,
        legend_title_text="",
        legend_bgcolor="rgba(0,0,0,0)",
        margin_l=24,
        margin_r=24,
        margin_t=64,
        margin_b=64,
        margin_pad=0,
        margin_autoexpand=True,
        coloraxis_autocolorscale=False,  # Set to False as otherwise users cannot customize via `color_continous_scale`
        coloraxis_colorbar_outlinewidth=0,
        coloraxis_colorbar_thickness=20,
        coloraxis_colorbar_showticklabels=True,
        coloraxis_colorbar_ticks="outside",
        coloraxis_colorbar_tickwidth=1,
        coloraxis_colorbar_ticklen=8,
        coloraxis_colorbar_tickfont_family=primary_font,
        coloraxis_colorbar_tickfont_size=14,
        coloraxis_colorbar_ticklabelposition="outside",
        coloraxis_colorbar_title_font_family=primary_font,
        coloraxis_colorbar_title_font_size=14,
        bargroupgap=0.1,
        uniformtext_minsize=12,
        uniformtext_mode="hide",
        # X AXIS
        xaxis_visible=True,
        xaxis_title_font_family=primary_font,
        xaxis_title_font_size=12,
        xaxis_title_standoff=8,
        xaxis_ticklabelposition="outside",
        xaxis_ticks="outside",
        xaxis_ticklen=8,
        xaxis_tickwidth=1,
        xaxis_showticklabels=True,
        xaxis_automargin=True,
        xaxis_tickfont_family=primary_font,
        xaxis_tickfont_size=12,
        xaxis_showline=True,
        xaxis_layer="below traces",
        xaxis_linewidth=1,
        xaxis_zeroline=False,
        xaxis_mirror=True,
        # Y AXIS
        yaxis_visible=True,
        yaxis_title_font_family=primary_font,
        yaxis_title_font_size=12,
        yaxis_title_standoff=8,
        yaxis_ticklabelposition="outside",
        yaxis_ticks="outside",
        yaxis_ticklen=8,
        yaxis_tickwidth=1,
        yaxis_showticklabels=True,
        yaxis_automargin=True,
        yaxis_tickfont_family=primary_font,
        yaxis_tickfont_size=12,
        yaxis_showline=True,
        yaxis_layer="below traces",
        yaxis_linewidth=1,
        yaxis_zeroline=False,
        yaxis_mirror=True,
    )

    return ccdexplorer_template


def expectation_view(expectation):
    if expectation < 5:
        expectation_string = f"{expectation:,.2f}"
    else:
        expectation_string = f"{expectation:,.0f}"

    return expectation_string


def generate_dates_from_start_until_end(start: str, end: str):
    start_date = dateutil.parser.parse(start)
    end_date = dateutil.parser.parse(end)
    date_range = []

    current_date = start_date
    while current_date <= end_date:
        date_range.append(current_date.strftime("%Y-%m-%d"))
        current_date += timedelta(days=1)

    return date_range


def millify(n):
    millnames = ["", "K", "M", "B", " Tr"]
    if not n:
        return ""

    n = float(n)
    millidx = max(
        0,
        min(len(millnames) - 1, int(math.floor(0 if n == 0 else math.log10(abs(n)) / 3))),
    )

    return "{:.0f}{}".format(n / 10 ** (3 * millidx), millnames[millidx])


def none(value):
    return value is None


def contract_tag(
    value: CCD_ContractAddress,
    user: SiteUser | None = None,
    community_labels=None,
    header=False,
):
    """ """

    tag_label = None
    tag_found = False

    if not tag_label:
        if community_labels:
            tag_found = value.to_str() in community_labels["labels_melt"]
            if tag_found:
                tag = community_labels["labels_melt"][value.to_str()]
                tag_label = tag["label"]

        # if tags:
        #     tag_found = False
        #     # for label_group in tags["labels"].keys():
        #     label_group = "contracts"
        #     label_group_color = tags["colors"][label_group]
        #     for _id, tag in tags["labels"][label_group].items():
        #         if CCD_ContractAddress.from_str(_id) == value:
        #             tag_label = (
        #                 f"{tag}"
        #                 if not header
        #                 else f'<span style="background-color: {label_group_color}" class="badge rounded-pill ms-5 mt-1"><small>{tag}</small></span>'
        #             )
        #             tag_found = True
        # else:
        #     tag_found = False
        #     tag_label = None

    return tag_found, tag_label


def module_link(value, net: str = "mainnet", user=None, tags=None):
    return f'<a href="/{net}/module/{value}">{value[:4]}</a>'


def instance_link_v2(value: CCD_ContractAddress, user=None, tags=None, net: str = "mainnet"):
    if isinstance(user, dict):
        user = SiteUser(**user)
    tag_found, tag_label = contract_tag(value, user, tags)
    if not tag_found:
        tag_label = f"<cpan class='ccd'>{(value.to_str())}</span>"
    return f'<a class="" href="/{net}/contract/{value.index}/{value.subindex}"><i class="bi bi-card-checklist"></i> {tag_label}</a>'


def micro_ccd_display(value: str):
    try:
        amount = int(value) / 1_000_000
    except:  # noqa: E722
        amount = 0
    ccd_amount_str = f"{amount:,.6f}"
    splits = ccd_amount_str.split(".")
    return f'<span class="ccd">Ͼ{splits[0]}</span>.<span class="ccd_decimals">{splits[1]}</span>'


def instance_link_from_str(value: str, net: str, user=None, tags=None):
    if isinstance(user, dict):
        user = SiteUser(**user)
    return instance_link_v2(CCD_ContractAddress.from_str(value), user, tags, net)


def uptime(value):
    days = value / (60 * 60 * 24 * 1000)
    if days < 1:
        hours = value / (60 * 60 * 1000)
        if hours < 1:
            min = value / (60 * 1000)
            return f"{min:.0f}m"
        else:
            return f"{hours:.0f}h"
    else:
        return f"{days:.0f}d"


def cost_html(value, energy):
    if energy:
        return f'<small><b>Energy: </b><span class="ccd">{int(value):,.0f}</span> NRG</small>'
    else:
        return f"<small><b>Cost: </b>{micro_ccd_display(value)}</small>"


def token_value_no_decimals(value: str, token: str):
    try:
        amount = int(value)
    except:  # noqa: E722
        amount = 0
    return f'<span class="ccd">{amount:,.0f} {token}</span>'


def datetime_delta_format_schedule_node(value):
    if value:
        delta = dt.datetime.now() - dt.datetime.fromtimestamp(value / 1000)
        return verbose_timedelta(delta)
    else:
        return ""


def datetime_delta_format_uptime(value: int):
    if value:
        delta = timedelta(milliseconds=value)
        return verbose_timedelta(delta)
    else:
        return ""


def datetime_regular(value: dt.datetime):
    return f"{value:%Y-%m-%d %H:%M:%S}"


def datetime_regular_parse(value: str):
    value_parsed = dateutil.parser.parse(value)
    return f"{value_parsed:%Y-%m-%d %H:%M:%S}"


def cooldown_string(value: str):
    value = value.replace("_", " ").lower()
    return value.capitalize()


def datetime_delta_format_since(value: dt.datetime):
    if value:
        if isinstance(value, str):
            value = dateutil.parser.parse(value).astimezone(dt.timezone.utc)
        delta = dt.datetime.now(dt.timezone.utc) - value.astimezone(dt.timezone.utc)
        return verbose_timedelta(delta)
    else:
        return ""


def datetime_delta_format_between_dates(date1: dt.datetime, date2: dt.datetime | None = None):
    """Always outputs a positive delta."""
    if isinstance(date1, str):
        date1 = dateutil.parser.parse(date1).astimezone(dt.timezone.utc)
    if date2 and isinstance(date2, str):
        date2 = dateutil.parser.parse(date2).astimezone(dt.timezone.utc)

    if not date2:
        date2 = dt.datetime.now(dt.timezone.utc)
    if date1 > date2:
        date1, date2 = date2, date1
    delta = date2.astimezone(dt.timezone.utc) - date1.astimezone(dt.timezone.utc)
    return verbose_timedelta(delta)


def datetime_delta_format_since_parse(value: str):
    value_parsed: dt.datetime = dateutil.parser.parse(value)
    if value_parsed:
        delta = dt.datetime.now(dt.timezone.utc) - value_parsed.astimezone(dt.timezone.utc)
        return verbose_timedelta(delta)
    else:
        return ""


def datetime_delta_format_until(source_value: dt.datetime | str):
    value: dt.datetime = (
        dateutil.parser.parse(source_value) if isinstance(source_value, str) else source_value
    )

    if value:
        delta = value.astimezone(dt.timezone.utc) - dt.datetime.now(dt.timezone.utc)
        return verbose_timedelta(delta)
    else:
        return ""


def is_past_datetime(value: str | dt.datetime | None) -> bool:
    if not value:
        return False
    value_parsed = dateutil.parser.parse(value) if isinstance(value, str) else value
    if value_parsed.tzinfo is None:
        value_parsed = value_parsed.replace(tzinfo=dt.timezone.utc)
    return value_parsed < dt.datetime.now(dt.timezone.utc)


def tx_hash_link(value: str, net: str):
    value_string = f'<a class="ccd sm-text" href="/{net}/transaction/{value}">{value[:4]}</a>'

    return value_string


def block_hash_link(value: str, net: str):
    value_string = f'<a class="ccd sm-text" href="/{net}/block/{value}">{value[:4]}</a>'

    return value_string


def block_height_link(value: int, net: str):
    value_string = f'<a class="ccd sm-text" href="/{net}/block/{value}">{round_x_decimal_with_comma(value, 0)}</a>'

    return value_string


def micro_ccd_no_decimals(value: str):
    try:
        amount = round(int(value) / 1_000_000)
    except:  # noqa: E722
        amount = 0
    ccd_amount_str = f"{amount:,.6f}"
    splits = ccd_amount_str.split(".")
    return f'<span class="ccd">Ͼ{splits[0]}</span>'


def account_label_on_index_for_label(
    account_index: int,
    user: SiteUser | None = None,
    community_labels=None,
    net=None,
    app=None,
    header=False,
    sankey=False,
):
    found, label = account_label_on_index(
        account_index,
        user,
        community_labels,
        net,
        app,
        header,
        sankey,
    )
    return label


def _sanitize_for_plotly_text(value: str) -> str:
    """
    Plotly.js parses a small whitelist of pseudo-HTML tags (<br>, <b>, <a href=...>, etc.)
    in text/label fields, so raw user text can still inject markup there even though it's
    not rendered through Jinja/the DOM as HTML. Unlike markupsafe.escape(), we only strip
    the tag delimiters and leave everything else (including '&') untouched, since Plotly
    doesn't decode HTML entities in plain text and '&amp;' would otherwise show up literally.
    """
    return value.replace("<", "").replace(">", "")


def account_label_on_index(
    account_index: int,
    user: SiteUser | None = None,
    community_labels=None,
    net=None,
    app=None,
    header=False,
    sankey=False,
):
    """
    If it finds a match, it will, depending on whether we are requesting a header pill,
    or a regular account name, display the tag.
    Note that a user label always takes precedence.
    """

    account_label = None
    account_labeled = False
    if isinstance(user, dict):
        user = SiteUser(**user)
    if user:
        if user.accounts:
            account_index_to_label = {
                x["account_index"]: x["label"] for x in user.accounts.values()
            }
            user_label = account_index_to_label.get(account_index, None)

            if user_label:
                escaped_user_label = markupsafe.escape(user_label)
                account_label = (
                    f'<i style="color:#7939BA;" class="bi bi-person-bounding-box pe-1"></i><span style="font-family: monospace, monospace;" class="small">{escaped_user_label}</span'
                    if not header
                    else f'<span style="margin-top: 12px;" class="badge rounded-pill bg-warning  ms-5 mt-1"><small>{escaped_user_label}</small></span>'
                )
                if sankey:
                    account_label = _sanitize_for_plotly_text(user_label)
                account_labeled = True

    if not account_label:
        # community_labels is always sourced from mainnet (see factory.py's
        # repeated_task_get_community_labeled_accounts) and keyed by plain
        # integer account index, which collides across nets -- e.g. mainnet's
        # "First-Day-64" label would otherwise bleed onto testnet/devnet
        # account index 64. Only apply it when actually viewing mainnet.
        if community_labels and net == "mainnet":
            account_labeled = str(account_index) in community_labels["labels_melt"]
            if account_labeled:
                account_label = f'<i class="bi bi-person-bounding-box pe-1"></i><span style="font-family: monospace, monospace;" class="small">{community_labels["labels_melt"][str(account_index)]["label"]}</span>'
                account_labeled = True
        else:
            account_labeled = False
            account_label = None

    return account_labeled, account_label


def hex_to_rgba(hex: str, opacity: float):
    h = hex.lstrip("#")
    rgb = tuple(int(h[i : i + 2], 16) for i in (0, 2, 4))
    rgba = rgb + (opacity,)
    return rgba


def from_address_to_index(account_address: str | int, net: str, app):
    """Translate account_address to index. ."""
    if "." in net:
        net = net.split(".")[1].lower()
    try:
        int_value = int(account_address)
        return int_value
    except:  # noqa: E722
        canonical = account_address[:29]  # ty:ignore[non-subscriptable]
        if canonical not in app.addresses_to_indexes[net]:
            return account_address
        else:
            account_index = app.addresses_to_indexes[net][canonical]
            return int(account_index)


def address_maps_from_rows(rows) -> tuple[dict[str, int], dict[str, str]]:
    """The two maps the site holds, from the api's [[address, index], ...].

    Keyed on the canonical 29-character prefix, which is what identifies an
    account across its aliases and what the collection's _id already is --
    so the api does not send the key and this derives it.

    Two flat maps rather than one of whole documents. The document map was
    62MB of pickle rehydrating into a dict per account with a nested
    credentials list, and its only reader wanted one field off it. Flat,
    they cost 37MB and 5,188 objects instead of 437MB and 427,000, which is
    what made the gc pause worth working around.

    A bad row costs that account rather than the map: without the maps every
    account link on the site renders as an address instead of an index, so
    one malformed entry is not worth that.
    """
    indexes: dict[str, int] = {}
    canonical: dict[str, str] = {}
    for row in rows or ():
        try:
            address, index = row
            key = address[:29]
        except (TypeError, ValueError):
            continue
        indexes[key] = index
        canonical[key] = address
    return indexes, canonical


def account_address_is_alias(account_address: str, net: str, app) -> bool:
    """Whether this is an alias rather than the account's own address.

    Aliases share the canonical 29-character prefix and differ after it, so
    the question is only answerable against the account's real address --
    which is the whole reason the site keeps a map of them.

    False for an account the map has never heard of, which now includes any
    created since boot: "alias" would be a claim about it, and not knowing
    is the truth. add_account_info_to_cache fills it in as those are seen.
    """
    if len(account_address) == 29:
        return False
    canonical = app.canonical_addresses[net].get(account_address[:29])  # type: ignore
    if not canonical:
        return False
    return canonical != account_address


#: The characters of a base58 string; anything else cannot be an address.
_BASE58 = re.compile(r"[1-9A-HJ-NP-Za-km-z]+")


def alias_account_id(canonical_address: str, alias_portion: str) -> str | None:
    """The alias of this account that `alias_portion` names, or None.

    The account page takes the tail of an address from its url and appends it
    to the account's 29-character prefix, then prints the result into HTML and
    JavaScript. So only an actual alias is let through: a checksummed account
    address (version 1, 32 bytes) whose first 29 bytes are the account's own,
    which is what makes it an alias. The base58 check comes first, so a long
    or foreign string is refused before it is decoded.
    """
    candidate = f"{canonical_address[:29]}{alias_portion}"
    if len(candidate) > 64 or not _BASE58.fullmatch(candidate):
        return None
    try:
        own = base58.b58decode_check(canonical_address)
        alias = base58.b58decode_check(candidate)
    except ValueError:
        return None
    if len(alias) != 33 or alias[0] != 1 or alias[1:30] != own[1:30]:
        return None
    return candidate


def account_alias_link(
    value: str | int,
    net: str,
    user=None,
    tags=None,
    app=None,
):
    alias_portion = ""
    is_alias = False
    if isinstance(value, str):
        is_alias = account_address_is_alias(value, net, app)
        index_if_found = from_address_to_index(value, net, app)
        if is_alias and isinstance(index_if_found, int):
            alias_portion = f"{index_if_found}/alias/{value[29:]}"
    if isinstance(value, str):
        value = from_address_to_index(value, net, app)
    if not is_alias:
        return ""
    return (
        f' <a href="/{net}/account/{alias_portion}">'
        f'(<i style="color:#A6AB9A;" class="bi bi-stack pe-1"></i>)'
        f"</a>"
    )


def account_link(
    value: str | int,
    net: str,
    user=None,
    tags=None,
    app=None,
    wallet_contract_address: CCD_ContractAddress | None = None,
):
    tag_label = ""
    tag_found = False
    if isinstance(user, dict):
        user = SiteUser(**user)
    alias_portion = ""
    is_alias = False
    # account_address = value if isinstance(value, str) else None
    if isinstance(value, str):
        is_alias = account_address_is_alias(value, net, app)
        index_if_found = from_address_to_index(value, net, app)
        if is_alias and isinstance(index_if_found, int):
            alias_portion = f"{index_if_found}/alias/{value[29:]}"
    # check if this is a contract address
    key_like = False
    short = ""
    if isinstance(value, str):
        if "<" in value:
            try:
                return instance_link_from_str(value, net, user, tags)
            except ValueError:
                # "<" is how a contract address starts, and also how markup
                # does. This is reached with values out of a contract's own
                # schema, so one that does not parse is shown as the text it
                # is rather than raised into a 500 for the whole page.
                return h(value)

        value = from_address_to_index(value, net, app)

    if isinstance(value, str):
        # Still a string: an address the map has not heard of, or a key, or
        # nothing of the kind. It goes into an href and a label below, so it
        # is escaped once here. The label is cut from the raw value first --
        # cutting the escaped one could end in the middle of an entity.
        key_like = len(value) == 64
        short = h(value[:6] if key_like and net != "testnet" else value[:4])
        value = h(value)

    if net == "testnet":
        if isinstance(value, str):
            tag_label = f'<i class="bi bi-person-bounding-box pe-1"></i>{short}'
        else:
            tag_label = (
                f'<i class="bi bi-person-bounding-box pe-1"></i><span class="ccd">{value}</span>'
            )

        return f'<a class="" href="/{net}/account/{value}">{tag_label}</a>'

    if isinstance(value, int):
        tag_found, tag_label = account_label_on_index(value, user, tags, net, app)
    if not tag_found:
        if isinstance(value, str):
            if key_like:
                tag_label = f'<i style="color:#F6DB9A;" class="bi bi-filetype-key pe-1"></i><span style="font-family: monospace, monospace;" class="small">{short}</span>'
            else:
                tag_label = f'<i class="bi bi-person-bounding-box pe-1"></i><span style="font-family: monospace, monospace;" class="small">{short}</span>'
        else:
            tag_label = (
                f'<i class="bi bi-person-bounding-box pe-1"></i><span class="ccd">{value}</span>'
            )

    if wallet_contract_address:
        return_string = f'<a class="" href="/{net}/smart-wallet/{wallet_contract_address.index}/{wallet_contract_address.subindex}/{value}">{tag_label}</a>'
    else:
        if is_alias:
            return_string = (
                f'<a href="/{net}/account/{value}">{tag_label}</a>'
                f' <a href="/{net}/account/{alias_portion}">'
                f'(<i style="color:#A6AB9A;" class="bi bi-stack pe-1"></i>)'
                f"</a>"
            )
        else:
            return_string = f'<a href="/{net}/account/{value}">{tag_label}</a>'

    return return_string


def round_x_decimal_with_comma(value, dec: int):
    if value:
        return f"{value:,.{dec}f}"
    elif value is None:
        # An absent value (a pre-P6 block has no epoch, say) would otherwise be
        # interpolated into the template as the string "None".
        return ""
    else:
        return value


def round_x_decimal_no_comma(value, dec: int):
    if value:
        return f"{value:.{dec}f}"
    else:
        return value


def lottery_power(value):
    return f"{100 * value:,.3f}"


def verbose_timedelta(delta: timedelta, days_only=False):
    hours, remainder = divmod(delta.seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    dstr = "%s day%s" % (delta.days, "s"[delta.days == 1 :])
    hstr = "%s hr%s" % (hours, ""[hours == 1 :])
    mstr = "%s min%s" % (minutes, ""[minutes == 1 :])
    sstr = "%s sec%s" % (seconds, ""[seconds == 1 :])
    total_minutes = delta.days * 24 * 60 + hours * 60 + minutes

    if total_minutes < 2:
        dhms = [dstr, hstr, mstr, sstr] if total_minutes < 2 else [dstr, hstr, mstr]
    elif total_minutes < 120:
        dhms = [dstr, hstr, mstr] if total_minutes < 120 else [dstr, hstr]
    else:
        dhms = [dstr, hstr] if total_minutes < 1440 else [dstr]

    dhms = [dstr] if days_only else dhms

    for x in range(len(dhms)):
        if not dhms[x].startswith("0"):
            dhms = dhms[x:]
            break
    dhms.reverse()
    for x in range(len(dhms)):
        if not dhms[x].startswith("0"):
            dhms = dhms[x:]
            break
    dhms.reverse()
    if (seconds < 5) and (total_minutes < 1):
        return "< 5 sec"
    else:
        return " ".join(dhms)


class EventType:
    def __init__(self, event, update, emit, logged_events: list | None = None):
        self.event = event
        self.update = update
        self.emit = emit
        self.logged_events: list[EventType] = logged_events  # type: ignore

    def __repr__(self):
        return f"{self.event}, {self.update}, {self.emit}"


def shorten_address(value, address=None) -> markupsafe.Markup:
    """A value in the site's monospace wrapper, or shortened to its two ends.

    What it wraps is a contract parameter, a metadata url, registered data --
    all of it written by whoever sent the transaction -- and most callers print
    the result with |safe. So the value is escaped here, and the result is
    Markup: the callers that use |safe get the wrapper intact, and the ones
    that do not are no longer escaped a second time by the template.
    """
    if not value:
        return markupsafe.Markup("<div class='ccd'>No metadata url found</div>")
    text = str(value)
    if isinstance(value, int) or len(text) < 17:
        return markupsafe.Markup(f"<div class='ccd'>{escape(text)}</div>")
    if address:
        return escape(f"{text[:8]}...{text[-8:]}")
    return markupsafe.Markup(f'<br/><div class="ccd">{escape(text)}</div>')


def json_safe(value):
    """The same data, in the shapes json can hold.

    CBOR is a wider format than JSON: a map key may be any type at all, values
    may be tags or raw bytes, and cbor2 decodes tag 258 to a set. None of that
    survives `json.dumps`, and Jinja's `tojson` passes `sort_keys=True`, so a map
    with two differently-typed keys is sorted -- and raises comparing them --
    before json even gets as far as rejecting the key type. Since anyone can
    register data on chain, anyone could otherwise mint a transaction whose page
    will not render.

    Keys become strings (all of them, not just the ones json refuses: sorting
    mixed str and int keys fails just as sorting int and tag keys does). Bytes
    become hex, which is how the site shows bytes everywhere else. A tag is
    replaced by its content, which is the part worth reading. Values that json
    already holds are left exactly as they are.
    """
    if isinstance(value, cbor2.CBORTag):
        return json_safe(value.value)
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, dict):
        return {str(json_safe(key)): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return [json_safe(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    # A type this does not know about: show it rather than break the page.
    return str(value)


def decode_registered_data(hex: str) -> dict | None:
    """A Data Registered payload, ready for a template.

    CBOR first, then JSON, which is what the two encoders anything registering
    data in practice uses produce. Returns None for anything else -- the caller
    shows the raw hex in that case, which is honest and always works.

    The result is put through json_safe because its only consumer renders it with
    `tojson`, and the bytes it was decoded from are a stranger's to choose.
    """
    decoded = None
    try:
        decoded = cbor2.loads(bytes.fromhex(hex))
    except Exception:  # noqa: BLE001 -- arbitrary on-chain bytes
        try:
            decoded = json.loads(bytes.fromhex(hex).decode("utf-8"))
        except Exception:  # noqa: BLE001
            return None

    if not isinstance(decoded, dict):
        return None

    return json_safe(decoded)


def _unwrap_embedded_cbor(value):
    """CBOR tag 24 means "these bytes are another CBOR item"; open it once.

    Printed as it comes, the memo is the repr of the wrapper. Only one layer,
    and only if the inside decodes: a memo is a stranger's bytes, so anything
    else is returned as it was.
    """
    if isinstance(value, cbor2.CBORTag) and value.tag == 24 and isinstance(value.value, bytes):
        try:
            inner = cbor2.loads(value.value)
        except Exception:  # noqa: BLE001 -- arbitrary on-chain bytes
            return value
        # a lone 0xff does not raise in the C extension: it hands back its break
        # sentinel. The pure-python cbor2 has no such name, so ask for it
        # rather than assume it is there.
        if inner is not getattr(cbor2, "break_marker", object()):
            return inner
    return value


def decode_memo(hex: str):
    raw = bytes.fromhex(hex)

    # 1. Try CBOR
    try:
        return _unwrap_embedded_cbor(cbor2.loads(raw))
    except Exception:
        pass

    # 2. Try JSON
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception:
        pass

    # 3. Try to extract ASCII tail
    # Find the longest ASCII suffix
    i = len(raw)
    while i > 0 and 32 <= raw[i - 1] <= 126:
        i -= 1
    ascii_tail = raw[i:].decode("ascii", errors="ignore")

    if ascii_tail:
        return ascii_tail

    # 4. Fallback: return raw bytes
    return raw


#: A payment receipt reference in the x402 protocol, which is what a memo of
#: this shape carries. All of it or none of it: a memo that merely mentions
#: x402r is somebody's free text.
#: A receipt of either kind: a payment's, or a refund's naming the payment.
X402_RECEIPT = re.compile(r"(x402r|x402refund):([0-9a-f]{64})")

X402_EXPLAINER_URL = "https://www.concordium.com/article/x402-explained-agentic-payments-identity"

#: Fizzl, the x402 facilitator on mainnet. Its checkout page knows only the
#: transactions this account sponsored and answers 404 for any other, so the
#: link is offered on its sponsorship and nothing else.
FIZZL_SPONSOR = "4HxSuKYFJw4wZaDFt3buyTTX7kogz3SxWTnXwvBDAHbq9poqQJ"
FIZZL_CHECKOUT_URL = "https://checkout.fizzl.eu/transactions/"
#: Fizzl's rule for which payments have a delivery proof: successful, paid to
#: Fizzl Pay, from the moment the proof went live. Fizzl publishes the same
#: rule as delivery.payTo / delivery.since at checkout.fizzl.eu/supported.
#: A failed delivery is refunded and its proof page answers 404, which Fizzl
#: words as "no delivery recorded" -- still the right page to send people to.
FIZZL_PAY = "3h5FxEBUs4x14GbB7MJDyQ1An12Lr7d74EkqAGsnUmpkh2vcaG"
FIZZL_DELIVERY_SINCE = dt.datetime(2026, 12, 17, 8, tzinfo=dt.UTC)
FIZZL_DELIVERY_URL = "https://checkout.fizzl.eu/delivery/"
#: Anyone can register an "FZTI" or "FZDL" payload; only this account's count.
FIZZL_ANCHOR = "3t4YnWTTYwqLNQHcrYvE5bQWtgkfx8gMNwwm1dRbi61ofFURpp"
#: The first Trust Index anchors were raw bytes starting "FZTI".
FZTI_HEX = b"FZTI".hex()
#: Since then each anchor is one CBOR text string of JSON, keyed by its kind:
#: {"FZTI": 3, ...} the daily Trust Index, {"FZDL": 1, ...} the daily
#: deliveries (from 2026-12-17).
FIZZL_ANCHOR_KEYS = {"FZTI": "anchor", "FZDL": "delivery"}

#: What each kind is called, and the icon it gets beside the transaction type.
#: txTypeFormatter in tabulator-custom-formatters.html keeps the same map.
X402_KINDS = {
    "payment": ("x402 payment", "bi-receipt"),
    "refund": ("x402 refund", "bi-arrow-counterclockwise"),
    "anchor": ("x402 Trust Index anchor", "bi-patch-check"),
    "delivery": ("x402 delivery anchor", "bi-box-seam"),
}
X402_COLOR = "#9D7CF7"


class X402(BaseModel):
    kind: typing.Literal["payment", "refund", "anchor", "delivery"]
    checkout_url: Optional[str] = None

    @property
    def label(self) -> str:
        return X402_KINDS[self.kind][0]

    @property
    def icon(self) -> str:
        label, icon = X402_KINDS[self.kind]
        return f'<i title="{label}" style="color:{X402_COLOR};" class="bi {icon}"></i>'


def _memo_fields(decoded) -> dict | None:
    """A memo that is a flat JSON object, as that object; None otherwise.

    Flat because each field becomes a line of text; a memo with anything
    nested in it is shown the way every other memo is.
    """
    if isinstance(decoded, str) and decoded.lstrip().startswith("{"):
        try:
            decoded = json.loads(decoded)
        except ValueError:
            return None
    if not isinstance(decoded, dict) or not decoded:
        return None
    if not all(isinstance(v, (str, int, float, bool)) or v is None for v in decoded.values()):
        return None
    return decoded


def x402_receipt(decoded) -> re.Match | None:
    """The receipt a decoded memo carries, whole, or None.

    All of it or none of it: either the memo is the receipt, or it is a JSON
    object whose `receipt` field is. A memo that merely mentions one is
    somebody's free text.
    """
    if isinstance(decoded, str) and (match := X402_RECEIPT.fullmatch(decoded)):
        return match
    fields = _memo_fields(decoded)
    receipt = fields.get("receipt") if fields else None
    return X402_RECEIPT.fullmatch(receipt) if isinstance(receipt, str) else None


def x402_checkout_url(tx) -> str | None:
    """Fizzl's page for this transaction, if Fizzl sponsored it: the delivery
    proof for a Fizzl Pay payment that has one, the checkout page otherwise."""
    at = getattr(tx, "account_transaction", None)
    if at is None or at.sponsor is None or at.sponsor.sponsor != FIZZL_SPONSOR:
        return None
    if _has_fizzl_delivery(tx):
        return f"{FIZZL_DELIVERY_URL}{tx.hash}"
    return f"{FIZZL_CHECKOUT_URL}{tx.hash}"


def _has_fizzl_delivery(tx) -> bool:
    at = tx.account_transaction
    block_info = getattr(tx, "block_info", None)
    if at.outcome != "success" or at.effects is None or block_info is None:
        return False
    slot_time = block_info.slot_time
    if slot_time.tzinfo is None:
        slot_time = slot_time.replace(tzinfo=dt.UTC)
    return slot_time >= FIZZL_DELIVERY_SINCE and FIZZL_PAY in _receivers(at.effects)


def _receivers(effects):
    if effects.account_transfer:
        yield effects.account_transfer.receiver
    if effects.transferred_with_schedule:
        yield effects.transferred_with_schedule.receiver
    if effects.token_update_effect:
        for event in effects.token_update_effect.events:
            if event.transfer_event and event.transfer_event.to:
                yield event.transfer_event.to.account


def _memos(effects):
    if effects.account_transfer and effects.account_transfer.memo:
        yield effects.account_transfer.memo
    if effects.transferred_with_schedule and effects.transferred_with_schedule.memo:
        yield effects.transferred_with_schedule.memo
    if effects.token_update_effect:
        for event in effects.token_update_effect.events:
            if event.transfer_event and event.transfer_event.memo:
                yield event.transfer_event.memo


def _fizzl_anchor_kind(data_hex: str) -> str | None:
    """Which of Fizzl's anchors a RegisterData payload is, if any."""
    if data_hex.lower().startswith(FZTI_HEX):
        return "anchor"
    try:
        fields = json.loads(cbor2.loads(bytes.fromhex(data_hex)))
    except Exception:
        return None
    if not isinstance(fields, dict):
        return None
    return next((kind for key, kind in FIZZL_ANCHOR_KEYS.items() if key in fields), None)


def x402_for_tx(tx) -> X402 | None:
    """Whether this transaction is an x402 payment, refund, or one of Fizzl's
    anchors, and where Fizzl shows it; None for everything else."""
    at = getattr(tx, "account_transaction", None)
    if at is None or at.effects is None:
        return None
    effects = at.effects
    if effects.data_registered is not None:
        kind = _fizzl_anchor_kind(effects.data_registered) if at.sender == FIZZL_ANCHOR else None
        return X402(kind=kind) if kind else None
    for memo in _memos(effects):
        receipt = x402_receipt(decode_memo(memo))
        if receipt:
            return X402(
                kind="refund" if receipt.group(1) == "x402refund" else "payment",
                checkout_url=x402_checkout_url(tx),
            )
    return None


def _receipt_markup(receipt: re.Match, checkout_url: str | None) -> str:
    # The only markup that is not escaped text, and none of it is the
    # sender's: the urls are ours, and the prefix and the 64 hex characters
    # have just been matched.
    prefix, digest = receipt.group(1), receipt.group(2)
    if checkout_url:
        digest = f'<a href="{escape(checkout_url)}" target="_blank" rel="noopener">{digest}</a>'
    return f'<a href="{X402_EXPLAINER_URL}" target="_blank" rel="noopener">{prefix}</a>:{digest}'


def memo_for_display(memo_hex: str | None, checkout_url: str | None = None) -> str | None:
    """The memo line as the transaction page prints it, or None without one.

    A memo is free bytes from whoever sent the transfer, and the page prints
    this line with |safe. Only this line is escaped: the same memo is kept
    unescaped for the CSV export, where an entity would be corruption.

    `checkout_url`, from x402_checkout_url, makes an x402 receipt a link to
    the facilitator's own page for the transaction.
    """
    if not memo_hex:
        return None
    decoded = decode_memo(memo_hex)
    if isinstance(decoded, str) and (receipt := X402_RECEIPT.fullmatch(decoded)):
        return f"Memo: {_receipt_markup(receipt, checkout_url)}"
    fields = _memo_fields(decoded)
    if fields:
        lines = []
        for key, value in fields.items():
            receipt = X402_RECEIPT.fullmatch(value) if isinstance(value, str) else None
            shown = _receipt_markup(receipt, checkout_url) if receipt else _as_text(value)
            lines.append(f"{_as_text(key)}: {shown}")
        return "Memo:<br>" + "<br>".join(lines)
    return f"Memo: {_as_text(decoded)}"


def _as_text(value) -> str:
    """Anything, as escaped text. None prints as it always did, as "None"."""
    return str(escape(str(value)))


def link_or_text(url, label=None) -> str:
    """A link when the url is one we would link to, and its text when not.

    Escaping keeps a url inside its attribute; it does nothing about
    href="javascript:...", which needs no quote to do its damage. safe_url
    decides whether there is a link at all.
    """
    text = _as_text(url) if label is None else label
    href = safe_url(url) if isinstance(url, str) else ""
    return f"<a href='{h(href)}'>{text}</a>" if href else text


#: What a hostile or merely unexpected shape raises on its way through the
#: branches below: a missing key, an empty list, a string where a mapping was
#: expected, an index that is no number.
_NOT_THE_EXPECTED_SHAPE = (KeyError, IndexError, TypeError, ValueError)


def parse_account_or_contract(key, value, net, user, tags, app):
    """One line of a schema-parsed parameter or event, as markup.

    The schema is embedded in the module by whoever deployed it, so both the
    key and the value are theirs to choose. Everything that is not markup
    built here is escaped, and a value that does not have the shape its branch
    expects is printed as text instead of raised.
    """
    key = _as_text(key)
    out = ""
    if isinstance(value, dict) and value:
        try:
            out = _structured_schema_value(key, value, net, user, tags, app)
        except _NOT_THE_EXPECTED_SHAPE:
            out = ""

    if isinstance(value, str):
        if len(value) < 29:
            out = f"{key}: {_as_text(value)}<br/>"
        elif key == "tokens":
            out += f"{key}: <span class='text-break'>{_as_text(value[:8])}</span><br/>"
        elif value.isalnum():
            # Long and nothing but letters and digits: an address or a key.
            account_ = account_link(
                value,
                net,
                user=user,
                tags=tags,
                app=app,
            )
            out += f"{key}: {account_}<br/>"

    if out == "":
        out = f"{key}: {_as_text(value)}<br/>"
    return out


def _structured_schema_value(key, value: dict, net, user, tags, app) -> str:
    """The shapes of mapping a schema commonly yields. `key` is escaped."""
    sec_key = next(iter(value))
    if sec_key == "Account":
        account_id = value[sec_key][0]
        if not (isinstance(account_id, int) or str(account_id).isalnum()):
            return ""
        account_ = account_link(
            account_id,
            net,
            user=user,
            tags=tags,
            app=app,
        )
        return f"{key}: {account_}<br/>"

    if sec_key == "Contract":
        contract_id = value[sec_key][0]
        contract = CCD_ContractAddress.from_index(contract_id["index"], contract_id["subindex"])
        contract_ = instance_link_v2(contract, net)
        return f"{key}: {contract_}<br/>"

    if list(value.keys()) == ["index", "subindex"]:
        contract = CCD_ContractAddress.from_index(value["index"], value["subindex"])
        contract_ = instance_link_v2(contract, net)
        return f"{key}: {contract_}<br/>"

    if sec_key == "metadata_url":
        if "url" in value[sec_key]:
            return f"{key}: {link_or_text(value[sec_key]['url'])}<br/>"
        return ""

    if "url" in value:
        return f"{key}: {link_or_text(value['url'])}<br/>"
    return ""


def print_schema_dict(schema_dict, net, user, tags, app):
    """A schema-parsed parameter or event as the transaction page prints it.

    The result is printed with |safe, so nothing reaches it unescaped except
    the markup written out below.
    """
    if isinstance(schema_dict, list) and schema_dict:
        schema_dict = schema_dict[0]
    if isinstance(schema_dict, dict):
        out = '<div class="text-secondary-emphasis parameter  ps-4 pe-2">'
        for key, value in schema_dict.items():
            if isinstance(value, dict):
                out += parse_account_or_contract(key, value, net, user, tags, app)
            elif isinstance(value, list) and len(value) > 0:
                out += parse_account_or_contract(key, value[0], net, user, tags, app)
            elif key in [
                "owner",
                "from",
                "to",
                "winner",
                "account",
                "signer",
                "witness",
            ]:
                out += parse_account_or_contract(key, value, net, user, tags, app)
            elif key == "amount":
                if value != "":
                    out += f"{key}: <span class='ccd'>{_as_text(value)}</span><br/>"
            elif key == "data":
                if value != "":
                    out += f"{key}: {shorten_address(value)}"
            elif key == "url":
                if value != "":
                    out += f"{key}: {link_or_text(value, shorten_address(value))}"
            elif key == "tokens":
                if value != "":
                    out += f"{key}: <a href='/{net}/token'>{_as_text(value)}</a>"
            else:
                if value != "":
                    out += f"{_as_text(key)}: {_as_text(value)}<br/>"

        out += "</div>"
    else:
        out = (
            '<div class="text-secondary-emphasis parameter  ps-4 pe-2">'
            + _as_text(schema_dict)
            + "</div>"
        )
    return out


def datetime_format_day_only_from_ms_timestamp(value):
    ddt = dt.datetime.fromtimestamp(value / 1000)
    return f"{ddt:%Y-%m-%d}"


def datetime_format_day_only(value):
    ddt = dateutil.parser.parse(value)
    return f"{ddt:%Y-%m-%d}"


def datetime_format_normal_from_ms_timestamp(value):
    ddt = dt.datetime.fromtimestamp(value / 1000)
    return f"{ddt:%Y-%m-%d %H:%M:%S}"


def is_account_address(value: CCD_AccountAddress | CCD_ContractAddress):
    return isinstance(value, CCD_AccountAddress)


def token_amount_using_decimals(value: int, decimals: int | None = None):
    if not decimals:
        return f"{value}"

    return f"{(int(value) * (math.pow(10, -decimals))):,.6f}"


def token_amount_using_decimals_rounded(
    value: int, decimals: int | None = None, rounded_decimals: int | None = None
):
    if not decimals:
        return f"{int(value):,.0f}"
    if rounded_decimals is None:
        rounded_decimals = decimals
    return (
        f"<span class='ccd'>{(int(value) * (math.pow(10, -decimals))):,.{rounded_decimals}f}</span>"
    )


async def process_event_for_makeup(req: ProcessEventRequest):
    # cis = CIS()
    if isinstance(req.user, dict):
        req.user = SiteUser(**req.user)

    result = req.logged_event_from_collection.recognized_event  # type: ignore
    event_info = req.logged_event_from_collection.event_info  # type: ignore
    event_type = req.logged_event_from_collection.event_info.event_type  # type: ignore
    standard = req.logged_event_from_collection.event_info.standard  # type: ignore
    if result:
        if standard == "CIS-2":
            token_address_as_class = await get_token_info_from_collection(
                req,
                CCD_ContractAddress.from_str(event_info.contract),  # type: ignore
            )
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/cis-2.html").render(
                    {
                        "result": result,
                        "token_address_as_class": token_address_as_class,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
        elif standard == "CIS-3":
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/cis-3.html").render(
                    {
                        "result": result,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
        elif standard == "CIS-4":
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/cis-4.html").render(
                    {
                        "result": result,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
        elif standard == "CIS-8004":
            token_address_as_class = await get_token_info_from_collection(
                req,
                CCD_ContractAddress.from_str(event_info.contract),  # type: ignore
            )
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/cis-8004.html").render(
                    {
                        "result": result,
                        "request": req,
                        "token_address_as_class": token_address_as_class,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
        elif standard == "CIS-5":
            if isinstance(
                result,
                depositCIS2TokensEvent | withdrawCIS2TokensEvent | transferCIS2TokensEvent,
            ):
                token_address_as_class = await get_token_info_from_collection(
                    req,
                    CCD_ContractAddress.from_str(result.cis2_token_contract_address),  # type: ignore
                )
            else:
                token_address_as_class = None
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/cis-5.html").render(
                    {
                        "result": result,
                        "token_address_as_class": token_address_as_class,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )

        else:
            return EventType(
                f"{event_type}",
                req.app.templates.get_template("tx/logged_events/custom_event.html").render(
                    {
                        "result": result,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
    else:
        s7_event = None
        cis_instance = CIS(
            None,
            req.contract_address.index,
            req.contract_address.subindex,
            req.entrypoint,
            NET(req.net),
        )
        contract_version = s7_contract_to_erc_version.get(req.contract_address.index)
        if contract_version is None:
            return EventType(
                "Non CIS event",
                req.app.templates.get_template("tx/logged_events/unrecognized_event.html").render(
                    {"logged_event": req.logged_event_from_collection}
                ),
                None,
            )
        bs = io.BytesIO(bytes.fromhex(event_info.logged_event))
        tag_ = int.from_bytes(bs.read(1), byteorder="little")

        try:
            if contract_version == "erc721_v1":
                if tag_ == 0:
                    event_type = "Add Trader"
                    s7_event = s7.s7_erc721_v1_inventory_add_trader_event(cis_instance, req.event)
                if tag_ == 1:
                    event_type = "Transfer"
                    s7_event = s7.s7_erc721_v1_inventory_transfer_event(cis_instance, req.event)
                if tag_ == 4:
                    event_type = "OnSale"
                    s7_event = s7.s7_erc721_v1_inventory_on_sale_event(cis_instance, req.event)
                if tag_ == 5:
                    event_type = "Buying"
                    s7_event = s7.s7_erc721_v1_inventory_buying_event(cis_instance, req.event)

            if contract_version == "erc721_v2":
                if tag_ == 0:
                    event_type = "Add Trader"
                    s7_event = s7.s7_erc721_v2_inventory_add_trader_event(cis_instance, req.event)
                if tag_ == 1:
                    event_type = "Transfer"
                    s7_event = s7.s7_erc721_v2_inventory_transfer_event(cis_instance, req.event)
                if tag_ == 4:
                    event_type = "OnSale"
                    s7_event = s7.s7_erc721_v2_inventory_on_sale_event(cis_instance, req.event)
                if tag_ == 5:
                    event_type = "Buying"
                    s7_event = s7.s7_erc721_v2_inventory_buying_event(cis_instance, req.event)
                if tag_ == 6:
                    event_type = "Pause"
                    s7_event = s7.s7_erc721_v2_inventory_pause_event(cis_instance, req.event)
                if tag_ == 7:
                    event_type = "Closed"
                    s7_event = s7.s7_erc721_v2_inventory_closed_event(cis_instance, req.event)
                if tag_ == 8:
                    event_type = "Created"
                    s7_event = s7.s7_erc721_v2_inventory_created_event(cis_instance, req.event)
            if contract_version == "erc1155_v1":
                if tag_ == 0:
                    event_type = "Add Trader"
                    s7_event = s7.s7_erc1155_v1_inventory_add_trader_event(cis_instance, req.event)
                if tag_ == 1:
                    event_type = "Transfer"
                    s7_event = s7.s7_erc1155_v1_inventory_transfer_event(cis_instance, req.event)
                if tag_ == 4:
                    event_type = "OnSale"
                    s7_event = s7.s7_erc1155_v1_inventory_on_sale_event(cis_instance, req.event)
                if tag_ == 5:
                    event_type = "Buying"
                    s7_event = s7.s7_erc1155_v1_inventory_buying_event(cis_instance, req.event)
                if tag_ == 6:
                    event_type = "Pause"
                    s7_event = s7.s7_erc1155_v1_inventory_pause_event(cis_instance, req.event)
                if tag_ == 7:
                    event_type = "Closed"
                    s7_event = s7.s7_erc1155_v1_inventory_closed_event(cis_instance, req.event)
                if tag_ == 8:
                    event_type = "Created"
                    s7_event = s7.s7_erc1155_v1_inventory_create_event(cis_instance, req.event)
        except (ValidationError, ValueError, IndexError):
            # a SpaceSeven event that doesn't decode into the expected shape
            # (unexpected byte layout, truncated parameter, ...) -- fall back
            # to the "Non CIS event" rendering below instead of crashing the
            # transaction page
            s7_event = None

        if s7_event:
            if (
                not isinstance(s7_event, s7_erc1155_v1_AddTraderEvent)
                and not isinstance(s7_event, s7_erc721_v1_AddTraderEvent)
                and not isinstance(s7_event, s7_erc721_v2_AddTraderEvent)
            ):
                token_address_as_class = await get_s7_token_info_from_collection(
                    req, req.contract_address, str(s7_event.custom_token_id)
                )
            else:
                token_address_as_class = None
            event_name = f"SpaceSeven {event_type} Event"  # type: ignore
            return EventType(
                f"{event_name}",
                req.app.templates.get_template("tx/logged_events/spaceseven.html").render(
                    {
                        "result": s7_event,
                        "token_address_as_class": token_address_as_class,
                        "request": req,
                        "net": req.net,
                        "tags": req.tags,
                        "user": req.user,
                    },
                ),
                None,
            )
        else:
            return EventType(
                "Non CIS event",
                req.app.templates.get_template("tx/logged_events/unrecognized_event.html").render(
                    {"logged_event": req.logged_event_from_collection}
                ),
                None,
            )


# The transaction page renders every logged event in a transaction, and each
# one used to ask the api for its token's metadata with no cache at all --
# one sequential round trip per event. Measured on production 2026-11-08:
# ~81.5s for a single page load against an api averaging 37ms, i.e. roughly
# 2,200 calls in series. The events in one transaction overwhelmingly concern
# the same few tokens, so the answer is reused instead.
#
# 60s matches the sibling caches in factory.py, and is a ceiling rather than a
# preference: this endpoint returns a holder count alongside the immutable
# metadata, so entries have to expire. maxsize bounds a key space that is
# unbounded for an explorer -- see the same reasoning in factory.py.
TOKEN_INFO_CACHE_TTL_SECONDS = 60
TOKEN_INFO_CACHE_MAXSIZE = 2_000
_TOKEN_INFO_CACHE_MISS = object()


def token_info_cache_for(app, net: str) -> cachetools.TTLCache:
    """The per-net token-info cache, created on first use.

    Self-installing rather than read from the app: forgetting to declare it
    would silently restore one api call per event, which is the whole defect.
    Creating buckets on demand also means an unfamiliar net serves a page
    instead of raising KeyError, which indexing a fixed dict by net does.
    """
    cache = getattr(app, "token_address_info_cache", None)
    if cache is None:
        cache = {}
        app.token_address_info_cache = cache
    bucket = cache.get(net)
    if bucket is None:
        bucket = cachetools.TTLCache(
            maxsize=TOKEN_INFO_CACHE_MAXSIZE, ttl=TOKEN_INFO_CACHE_TTL_SECONDS
        )
        cache[net] = bucket
    return bucket


async def token_info_for_token_id(
    req: ProcessEventRequest, contract_address: CCD_ContractAddress, token_id: str
):
    """Token metadata for one token address, fetched at most once per ttl.

    A failed lookup is cached too. Without that, a token the api cannot
    answer for costs a round trip on every event -- and a failing call can be
    slower than a good one, up to the client's 30s read timeout. The cost of
    caching it is that a transient api fault shows no metadata for up to the
    ttl, which is bounded; the cost of not caching it is unbounded.
    """
    bucket = token_info_cache_for(req.app, req.net)
    # The api looks this endpoint up by exactly this key, so it is the one
    # that cannot collide: contract address plus token id.
    key = f"<{contract_address.index},{contract_address.subindex}>-{token_id}"
    cached = bucket.get(key, _TOKEN_INFO_CACHE_MISS)
    if cached is not _TOKEN_INFO_CACHE_MISS:
        return cached

    api_result = await get_url_from_api(
        f"{req.app.api_url}/v2/{req.net}/token/{contract_address.index}/{contract_address.subindex}/{token_id}/info",
        req.httpx_client,
    )
    token_address_as_class = api_result.return_value if api_result.ok else None
    bucket[key] = token_address_as_class

    return token_address_as_class


async def get_token_info_from_collection(
    req: ProcessEventRequest, contract_address: CCD_ContractAddress
):
    if not req.logged_event_from_collection.recognized_event:  # type: ignore
        return None

    recognized_event = req.logged_event_from_collection.recognized_event  # type: ignore
    fields = recognized_event.model_fields_set
    if "token_id" in fields:
        raw_token_id = recognized_event.token_id  # type: ignore
    elif "agent_token_id" in fields:
        raw_token_id = recognized_event.agent_token_id  # type: ignore
    else:
        return None

    token_id = "_" if raw_token_id == "" else raw_token_id

    return await token_info_for_token_id(req, contract_address, token_id)


async def get_s7_token_info_from_collection(
    req: ProcessEventRequest, contract_address: CCD_ContractAddress, token_id: str
):
    return await token_info_for_token_id(req, contract_address, token_id)


def address_link(value, net, user, tags, app):
    if isinstance(user, dict):
        user = SiteUser(**user)
    return (
        account_link(value, net, user=user, tags=tags, app=app)
        if len(value) == 50
        else instance_link_v2(CCD_ContractAddress.from_str(value), user, tags, net)
    )


class PaginationRequest(BaseModel):
    total_txs: int
    requested_page: int
    word: str
    action_string: str
    limit: Optional[int] = 20
    returned_rows: Optional[int] = None


class PaginationResponse(BaseModel):
    total_txs: int
    requested_page: int
    num_of_pages: int
    start_: bool
    prev_: bool
    next_: bool
    prev_page_request: int
    next_page_request: int
    end_: bool
    from_: int
    to_: int
    word_: str
    action_string_: str
    no_totals: Optional[bool] = False
    returned_rows: Optional[int] = None


def pagination_calculator(req: PaginationRequest) -> PaginationResponse:
    if req.returned_rows:
        # only filled if we do not show totals
        start_ = True
        prev_ = True
        next_ = True
        end_ = False
        action_string = req.action_string
        word_ = (
            req.word.replace("-", " ")
            if req.returned_rows == 1
            else f"{req.word.replace('-', ' ')}s"
        )

        from_ = req.requested_page * int(req.limit) + 1  # type: ignore
        to_ = (req.requested_page + 1) * int(req.limit)  # type: ignore
        next_ = False if (req.returned_rows < req.limit) else True  # type: ignore
        start_ = False if (req.returned_rows < req.limit) and (req.requested_page == 0) else True  # type: ignore
        prev_ = False if (req.returned_rows < req.limit) and (req.requested_page == 0) else True  # type: ignore
        if req.requested_page == 0:
            prev_ = False
            start_ = False

        response = PaginationResponse(
            total_txs=req.total_txs,
            requested_page=req.requested_page,
            num_of_pages=0,
            start_=start_,
            prev_=prev_,
            next_=next_,
            prev_page_request=req.requested_page - 1,
            next_page_request=req.requested_page + 1,
            end_=end_,
            from_=from_,
            to_=to_,
            word_=word_,
            action_string_=action_string,
            no_totals=True,
            returned_rows=req.returned_rows,
        )
        return response

    else:
        num_of_pages = int(math.ceil(req.total_txs / req.limit))  # type: ignore

        # requested page = 0 indicated the first page
        # requested page = -1 indicates the last page

        if req.requested_page == -1:
            req.requested_page = num_of_pages - 1

        if req.requested_page > 0:
            prev_ = True
        elif req.requested_page == -1:
            prev_ = True
        else:
            prev_ = False
        if req.requested_page == -1:
            next_ = False
        elif req.requested_page < (num_of_pages - 1):
            next_ = True
        else:
            next_ = False

        start_ = False if req.requested_page == 0 else True
        end_ = False if (req.requested_page == num_of_pages - 1) else True

        action_string = req.action_string
        word_ = (
            req.word.replace("-", " ") if req.total_txs == 1 else f"{req.word.replace('-', ' ')}s"
        )

        from_ = req.requested_page * int(req.limit) + 1  # type: ignore
        to_ = min(req.total_txs, (req.requested_page + 1) * int(req.limit))  # type: ignore

        response = PaginationResponse(
            total_txs=req.total_txs,
            requested_page=req.requested_page,
            num_of_pages=num_of_pages,
            start_=start_,
            prev_=prev_,
            next_=next_,
            prev_page_request=req.requested_page - 1,
            next_page_request=req.requested_page + 1,
            end_=end_,
            from_=from_,
            to_=to_,
            word_=word_,
            action_string_=action_string,
        )
        return response


def calculate_skip(requested_page, total_rows, limit):
    if requested_page > -1:
        skip = requested_page * limit
    else:
        nr_of_pages, _ = divmod(total_rows, limit)
        skip = nr_of_pages * limit
        # special case if total_rows equals a limit multiple
        if skip == total_rows:
            skip = (nr_of_pages - 1) * limit
    return skip


class APIResponseResult(BaseModel):
    return_value: Optional[Any] = None
    status_code: int
    ok: bool
    message: Optional[str] = None
    duration_in_sec: float

    def get_value_if_ok_or_none(self):
        return


async def get_url_from_api(url: str, httpx_client: httpx.AsyncClient) -> APIResponseResult:
    api_response = APIResponseResult(status_code=-1, duration_in_sec=-1, ok=False)
    response = None
    now = dt.datetime.now().astimezone(dt.UTC)
    try:
        response = await httpx_client.get(url)
        try:
            api_response.return_value = response.json()
        except:  # noqa: E722
            # if the response happens to be empty, json decoder gives an error.
            api_response.return_value = None
        api_response.status_code = response.status_code
        api_response.ok = True if response.status_code == 200 else False
    except httpx.HTTPError:
        api_response.return_value = None
        if response:
            api_response.status_code = response.status_code
            api_response.return_value = response.json()
    except asyncio.CancelledError:
        api_response.return_value = None
        if response:
            api_response.status_code = response.status_code
            api_response.return_value = response.json()
    except RuntimeError:
        # httpx raises a bare RuntimeError (not httpx.HTTPError) when the
        # client has already been closed -- expected when a scheduled task
        # fires during app shutdown, so treat it like any other failed call
        api_response.return_value = None

    end = dt.datetime.now().astimezone(dt.UTC)

    api_response.duration_in_sec = (end - now).total_seconds()
    if not api_response:
        api_response = APIResponseResult(status_code=-1, duration_in_sec=-1, ok=False)
    # print(
    #     f"GET: {api_response.duration_in_sec:2,.4f}s | {api_response.status_code} | {url}"
    # )
    return api_response


async def refresh_consensus_cache(app, net: str):
    """Fetch consensus-detailed-status for `net` and update
    app.consensus_cache / app.finalized_history / app.new_block_hashes.

    Shared by factory.py's repeated_task_get_consensus (the steady-state
    0.5s poll while someone's watching) and the consensus ajax routes in
    home.py (an on-demand call the moment a net's cache is still the empty
    startup placeholder, so the very first request after a net goes from
    idle to watched doesn't race the next scheduled tick and render an
    empty-dict validation error).
    """
    try:
        api_result = await get_url_from_api(
            f"{app.api_url}/v2/{net}/misc/consensus-detailed-status", app.httpx_client
        )
        app.consensus_cache[net] = api_result.return_value if api_result.ok else None
        if api_result.ok:
            # track which branch blocks are brand new since the last tick, so the
            # visual page can distinguish "a new block appeared" from "an existing
            # slot's occupant silently changed"
            current_branch_hashes = {
                block_hash
                for branch in api_result.return_value.get("branches", [])
                for block_hash in branch.get("blocks_at_branch_height", [])
            }
            app.new_block_hashes[net] = current_branch_hashes - app.consensus_prev_branches[net]
            app.consensus_prev_branches[net] = current_branch_hashes

            genesis = api_result.return_value.get("genesis_block")
            if app.consensus_genesis[net] is not None and app.consensus_genesis[net] != genesis:
                # the network was reset (new genesis) - old finalized heights no
                # longer belong to the same chain, so drop them instead of mixing
                # pre-restart and post-restart heights in the same stack
                app.finalized_history[net].clear()
            app.consensus_genesis[net] = genesis

            # last_finalized_block_height is relative to the current protocol
            # era's genesis - add genesis_block_height for the absolute height
            genesis_height = api_result.return_value.get("genesis_block_height", 0) or 0
            height = genesis_height + api_result.return_value.get("last_finalized_block_height", 0)
            block_hash = api_result.return_value.get("last_finalized_block")
            history = app.finalized_history[net]

            if block_hash and (not history or history[0]["height"] != height):
                gap = height - history[0]["height"] if history else 1
                if gap > 1:
                    # more than one block finalized since the last tick (bursty
                    # finalization, or a slow response) - GetConsensusDetailedStatus
                    # only ever exposes the single current last-finalized block, so
                    # backfill the missing ones from the gapless indexed blocks list
                    # instead of just skipping straight to the newest one
                    backfill = await get_url_from_api(
                        f"{app.api_url}/v2/{net}/blocks/last/{min(gap, 50)}", app.httpx_client
                    )
                    known_height = history[0]["height"]
                    if backfill.ok:
                        missing = [
                            entry
                            for entry in backfill.return_value
                            if entry["height"] > known_height
                        ]
                        for entry in reversed(missing):  # oldest-of-the-gap first
                            history.appendleft({"hash": entry["hash"], "height": entry["height"]})
                    else:
                        history.appendleft({"hash": block_hash, "height": height})
                else:
                    history.appendleft({"hash": block_hash, "height": height})
    except Exception as error:
        print(f"ERROR getting consensus detailed status for {net}: {error}")


async def gather_from_api(
    urls: Mapping[str, str], httpx_client: httpx.AsyncClient, limit: int | None = None
) -> dict[str, "APIResponseResult"]:
    """Several api routes at once, keyed by whatever the caller calls them.

    A page that awaits its calls one after another pays the sum of their
    round trips for no reason when they do not depend on each other. The
    account page awaited eighteen in a row, which is what Sentry's
    consecutive-http detector kept reporting -- 22 events in the week to
    2026-10-24 on that route alone.

    Named rather than positional because the alternative is unpacking a
    list by index, and a url inserted in the middle then silently hands
    every value after it to the wrong variable. gather preserves order, so
    zipping the keys back on is safe.

    No return_exceptions: get_url_from_api already answers a dead route
    with a not-ok result instead of raising, so an exception here is a real
    fault and should surface exactly as it does today.

    `limit` caps how many are in flight at once, for a caller whose number
    of urls grows with its input.
    """
    if not urls:
        return {}
    names = list(urls)
    gate = asyncio.Semaphore(limit) if limit else None

    async def one(name: str):
        if gate is None:
            return await get_url_from_api(urls[name], httpx_client)
        async with gate:
            return await get_url_from_api(urls[name], httpx_client)

    results = await asyncio.gather(*(one(name) for name in names))
    return dict(zip(names, results))


async def post_url_from_api(
    url: str,
    httpx_client: httpx.AsyncClient,
    json_post_content: Any,
    headers: dict[str, str] | None = None,
):
    """POST to the API. `headers` carries anything the API cannot work out itself.

    The only use so far is the end user's IP on the auth routes: every call
    reaches the API from this one host under one shared key, so the API's own
    view of the peer is always the site and useless for throttling.
    """
    api_response = APIResponseResult(status_code=-1, duration_in_sec=-1, ok=False)
    response = None
    now = dt.datetime.now().astimezone(dt.UTC)
    try:
        response = await httpx_client.post(url, json=json_post_content, headers=headers)
        try:
            api_response.return_value = response.json()
        except:  # noqa: E722
            # if the response happens to be empty, json decoder gives an error.
            api_response.return_value = None
        api_response.status_code = response.status_code
        api_response.ok = True if response.status_code == 200 else False
    except httpx.HTTPError:
        api_response.return_value = None
        if response:
            api_response.status_code = response.status_code
            api_response.return_value = response.json()

    end = dt.datetime.now().astimezone(dt.UTC)

    api_response.duration_in_sec = (end - now).total_seconds()
    # print(
    #     f"POST: {api_response.duration_in_sec:2,.4f}s | {api_response.status_code} | {url}"
    # )
    return api_response


async def put_url_from_api(url: str, httpx_client: httpx.AsyncClient, json_put_content: list):
    api_response = APIResponseResult(status_code=-1, duration_in_sec=-1, ok=False)
    response = None
    now = dt.datetime.now().astimezone(dt.UTC)
    try:
        response = await httpx_client.put(url, json=json_put_content)
        try:
            api_response.return_value = response.json()
        except:  # noqa: E722
            # if the response happens to be empty, json decoder gives an error.
            api_response.return_value = None
        api_response.status_code = response.status_code
        api_response.ok = True if response.status_code == 200 else False
    except httpx.HTTPError:
        api_response.return_value = None
        if response:
            api_response.status_code = response.status_code
            api_response.return_value = response.json()

    end = dt.datetime.now().astimezone(dt.UTC)

    api_response.duration_in_sec = (end - now).total_seconds()
    print(f"PUT: {api_response.duration_in_sec:2,.4f}s for {url}")
    return api_response


async def delete_url_from_api(url: str, httpx_client: httpx.AsyncClient) -> APIResponseResult:
    api_response = APIResponseResult(status_code=-1, duration_in_sec=-1, ok=False)
    response = None
    now = dt.datetime.now().astimezone(dt.UTC)
    try:
        response = await httpx_client.delete(url)
        try:
            api_response.return_value = response.json()
        except:  # noqa: E722
            # if the response happens to be empty, json decoder gives an error.
            api_response.return_value = None
        api_response.status_code = response.status_code
        api_response.ok = True if response.status_code == 200 else False
    except httpx.HTTPError:
        api_response.return_value = None
        if response:
            api_response.status_code = response.status_code
            api_response.return_value = response.json()

    end = dt.datetime.now().astimezone(dt.UTC)

    api_response.duration_in_sec = (end - now).total_seconds()
    print(f"DELETE: {api_response.duration_in_sec:2,.4f}s for {url}")
    return api_response


def format_preference_key(value: str):
    value = value.replace("_", " ")
    return value.capitalize()


def user_string(user: SiteUser):
    if isinstance(user, dict):
        user = SiteUser(**user)
    return user.username if user else "A user"


#: The only two a caller may ask for. Validated rather than passed through,
#: because the theme becomes part of a cache key: an unchecked value would let
#: anyone mint unlimited entries in an in-process store by varying a query
#: string, which is a memory leak with a public trigger.
PLOT_THEMES = ("dark", "light")


async def get_theme_from_request(request: Request):
    """The theme to draw in: query string, then the posted form, then the
    same fallback a GET with nothing to say gets anywhere else.

    The query string exists for the image routes. Those are GETs, so they have
    no body, so every chart image rendered dark no matter who asked -- fine on
    the site, which is dark, and wrong in a Telegram chat that is not.

    Ending at a hardcoded dark was the other half of that. It left two
    resolvers disagreeing about the same request: the generated chart routes
    use theme_from_query and answered light, these answered dark, and which
    one a chart got came down to which router happened to register its path
    first. Eight of the charts the bot offers landed in chats as black
    rectangles. A reader on the dark site still gets dark, out of the
    bsTheme cookie below -- which is what that cookie is for.
    """
    requested = request.query_params.get("theme")
    if requested in PLOT_THEMES:
        return requested

    body = await request.body()
    if body:
        posted = body.decode("utf-8").split("=")[1]
        if posted in PLOT_THEMES:
            return posted

    chosen = request.cookies.get(THEME_COOKIE)
    return chosen if chosen in PLOT_THEMES else DEFAULT_PLOT_THEME


#: Mirrors the localStorage key the theme toggle writes. A cookie as well,
#: because localStorage is invisible to an <img src> -- which is why the
#: site's own chart thumbnails were drawn dark whatever theme the reader had
#: chosen.
THEME_COOKIE = "bsTheme"

#: What a request that says nothing gets. Telegram sends no cookie and the
#: bot no longer sends a parameter, and these land in somebody else's chat --
#: mostly a light one, where a dark chart reads as a black rectangle rather
#: than a graph.
DEFAULT_PLOT_THEME = "light"


#: What a *page* assumes before anyone has chosen. base/base.html's head
#: script reads `localStorage.getItem('bsTheme') || 'dark'`, so a first-time
#: visitor is looking at a dark page -- and anything the server renders into
#: it has to agree, or the index opens with light tiles on a dark page and
#: only corrects itself when the reader toggles.
#:
#: Deliberately not DEFAULT_PLOT_THEME. That one is light because its
#: callers are Telegram and link unfurlers, which land in other people's
#: chats; this one is the site's own appearance.
DEFAULT_PAGE_THEME = "dark"


def page_theme(request: Request) -> str:
    """The theme the page this request renders into is already showing."""
    chosen = request.cookies.get(THEME_COOKIE)
    return chosen if chosen in PLOT_THEMES else DEFAULT_PAGE_THEME


def theme_from_query(request: Request) -> str:
    """The theme to draw in, without touching the body.

    Query first, because the warmer asks for each theme by name. Then the
    cookie, which is the only way a GET can carry what the reader chose.

    Never the body: the image routes are GETs, and awaiting a body that will
    never arrive is a good way to hang -- doing it here took the test suite
    from ten seconds to six and a half minutes, because a Request built
    without a receive channel simply waits.
    """
    requested = request.query_params.get("theme")
    if requested in PLOT_THEMES:
        return requested
    chosen = request.cookies.get(THEME_COOKIE)
    return chosen if chosen in PLOT_THEMES else DEFAULT_PLOT_THEME


#: Query parameters that change the picture. Everything else -- Telegram's
#: cache-busting `t`, anything a crawler appends -- is ignored, or the cache
#: would hold one entry per hour per chart and never be hit.
#: `from` and `to` are here because the image routes honour them: without
#: them in the key, two requests for different years resolve to one entry --
#: and it is the same entry the warmer repopulates, so one shared link with a
#: date range serves its picture to everyone asking for the default.
def parse_slider_date(value: str, field: str) -> dt.datetime:
    """The date a slider sent, or a 422.

    The sliders post a date, and until now every handler parsed it with a
    bare dateutil.parser.parse. Nothing stops a caller sending anything
    else, and something did: production received
    `{"start_date": "Juin 2021", "end_date": "Septembre 2026"}` from a
    French Chrome and raised an unhandled ParserError. The slider writes
    English month names, so the French came from Chrome's page translation
    rewriting the hidden span the value was read out of.

    The client sends a machine-readable value in an attribute now, which is
    the actual fix. This is the other half: a bot, a stale cached page or a
    hand-rolled request can still send anything, and a string the caller got
    wrong is a bad request rather than a server error.
    """
    try:
        return dateutil.parser.parse(value)
    except (ValueError, OverflowError, TypeError) as error:
        # ParserError subclasses ValueError; OverflowError is what a date far
        # outside the representable range raises; TypeError is a non-string.
        raise HTTPException(
            status_code=422, detail=f"Could not read {field} as a date: {value!r}"
        ) from error


PLOT_CACHE_PARAMS = ("window", "grouping", "traces", "from", "to", "cover")


def plot_cache_key(path: str, theme: str, params=None) -> str:
    """Charts differ by theme, window and grouping, so the key has to as well.

    Keyed on the path alone, the first render would win and everyone after it
    would get the wrong colours -- and now the wrong window too.

    Sorted, so two links that spell the same configuration differently do not
    cost two renders.
    """
    parts = [f"theme={theme}"]
    for name in PLOT_CACHE_PARAMS:
        value = (params or {}).get(name)
        if value:
            parts.append(f"{name}={value}")
    return f"{path}?{'&'.join(sorted(parts))}"


@lru_cache
async def get_schema_from_source_utils(app, net: str, contract_address_str: str):
    contract_address = CCD_ContractAddress.from_str(contract_address_str)
    api_result = await get_url_from_api(
        f"{app.api_url}/v2/{net}/contract/{contract_address.index}/{contract_address.subindex}/schema-from-source",
        app.httpx_client,
    )
    api_repsonse = api_result.return_value if api_result.ok else None
    if not api_repsonse:
        schema = None
        source_module_name = None
        return schema, source_module_name

    ms_bytes = base64.decodebytes(json.loads(api_repsonse["module_source"]).encode())

    schema = Schema(ms_bytes, 1) if api_repsonse["version"] == "v1" else Schema(ms_bytes, 0)
    source_module_name = api_repsonse["source_module_name"]
    return schema, source_module_name


def split_into_url_slug(token_address: str):
    try:
        contract = CCD_ContractAddress.from_str(token_address.split("-")[0])
        token_id = token_address.split("-")[1]
        return f"{contract.index}/{contract.subindex}/{token_id}"
    except:  # noqa: E722
        return None


def split_contract_into_url_slug_and_token_id(contract_str: str, token_id: str):
    try:
        contract = CCD_ContractAddress.from_str(contract_str)
        return f"{contract.index}/{contract.subindex}/{token_id}"
    except:  # noqa: E722
        return None


async def resolve_missing_indexes(values, net: str, app, httpx_client) -> None:
    """Teach the address map any account in `values` it has never heard of.

    The maps are a boot-time snapshot, so an account created since boot is
    absent from them -- and from_address_to_index answers a miss with the
    address it was handed, which account_link then renders as four characters
    of address where the index belongs. today-in is where that surfaces first,
    being the one page guaranteed to list the newest accounts on the chain.

    This is the round trip read_addresses_if_available has always described
    the maps as a cache in front of. get-indexes existed for exactly this and
    was never called from anywhere, so the miss had nowhere to go; one POST
    now resolves a whole page's worth.

    Canonical 29-character prefixes go over the wire because that is the
    collection's own _id. Contract addresses (`<index,subindex>`) and the
    64-character public keys are skipped: neither is an account, and asking
    after them would spend a request to be told so.

    Nothing here raises. A failure leaves the page rendering exactly as it
    does without this call, which is the behaviour being improved on, not a
    reason to take the page down.
    """
    if not app.api_url:
        return

    wanted = set()
    for value in values or ():
        if not isinstance(value, str) or value.startswith("<") or len(value) == 64:
            continue
        canonical = value[:29]
        if canonical not in app.addresses_to_indexes[net]:
            wanted.add(canonical)
    if not wanted:
        return

    api_result = await post_url_from_api(
        f"{app.api_url}/v2/{net}/accounts/get-indexes",
        httpx_client,
        sorted(wanted),
    )
    # get-indexes answers 404 when it matched nothing, which is a normal
    # answer for an address that is not an account rather than a fault.
    if not api_result.ok or not isinstance(api_result.return_value, dict):
        return

    for canonical, index in api_result.return_value.items():
        if not isinstance(index, int):
            continue
        app.addresses_to_indexes[net][canonical] = index
        if index > app.max_index_known[net]:
            app.max_index_known[net] = index


def add_account_info_to_cache(account_info: CCD_AccountInfo, app: FastAPI, net: str):
    """Remember an account the boot-time maps did not have.

    Both maps, because the alias check reads the second one: filling only
    the index map would make an account created since boot render as an
    alias of itself. The canonical address, not an AccountInfoStable --
    that field is all the alias check ever wanted, and building the model
    here is what made the map cost 62MB.
    """
    canonical = account_info.address[:29]
    app.addresses_to_indexes[net][canonical] = account_info.index  # type: ignore
    app.canonical_addresses[net][canonical] = account_info.address  # type: ignore

    if account_info.index > app.max_index_known[net]:  # type: ignore
        app.max_index_known[net] = account_info.index  # type: ignore


def apy_perc(value):
    if value:
        return f"{value * 100:.2f}%"
    else:
        return "--"


def human_readable_uptime(node: dict) -> str | None:
    if node is None:
        return None
    up = node.get("uptime")
    if node and isinstance(up, int):
        # total milliseconds
        ms = up

        # how many whole days?
        days, rem_ms = divmod(ms, 86_400_000)  # 1000 ms × 60 s × 60 m × 24 h
        # how many whole seconds in the remainder?
        secs, rem_ms2 = divmod(rem_ms, 1000)
        # leftover milliseconds → microseconds
        micros = rem_ms2 * 1000

        delta = dt.timedelta(days=days, seconds=secs, microseconds=micros)

        now = dt.datetime.now(dt.UTC)
        return (now - delta).isoformat()
    else:
        return None


def create_dict_for_tabulator_display_for_accounts(net, app, account_dict: dict):
    return {
        "address": f'<a class="" href="/{net}/account/{account_dict["address"]}"><i class="bi bi-person-bounding-box pe-1"></i><span style="font-family: monospace, monospace;" class="small">{account_dict["address"][:6]}</span></a>',
        "account_index": account_dict["account_index"],
        "available_balance": f"<span  >{micro_ccd_no_decimals(account_dict['available_balance'])}</span>",
        "sequence_number": f'<span class="ccd">{round_x_decimal_with_comma(account_dict["sequence_number"], 0)}</span>',
        "identity": account_dict.get("identity", ""),
        "staking": f"{account_dict['staking'] if account_dict.get('staking', None) else ''}</span>",
        "deployment_tx_slot_time": f"{humanize_age(dateutil.parser.parse(account_dict['deployment_tx_slot_time']))}",
    }


def create_dict_for_tabulator_display_for_business_accounts(
    net, app, account_dict: dict, account_made_up: str
):
    return {
        # "address": f'<a class="" href="/{net}/account/{account_dict["address"]}"><i class="bi bi-person-bounding-box pe-1"></i><span style="font-family: monospace, monospace;" class="small">{account_dict["address"][:6]}</span></a>',
        "address": account_made_up,
        "account_index": f'<span class="ccd">{account_dict["index"]}</span>',
        "available_balance": f"<span  >{micro_ccd_no_decimals(account_dict['available_balance'])}</span>",
        "sequence_number": f'<span class="ccd">{round_x_decimal_with_comma(account_dict["sequence_number"], 0)}</span>',
        "identity": account_dict.get("identity", ""),
        "staking": f"{account_dict['staking'] if account_dict.get('staking', None) else ''}</span>",
        # "deployment_tx_slot_time": f"{humanize_age(dateutil.parser.parse(account_dict['deployment_tx_slot_time']))}",
        "account_download": f"{account_dict['address']}",
        "account_index_download": f"{account_dict['index']}",
        "available_balance_download": f"{(account_dict['available_balance'] / 1_000_000):,.0f}",
        "sequence_number_download": f"{account_dict['sequence_number']:,.0f}",
    }


def create_dict_for_tabulator_display_for_contracts(net, app, tags: dict, contract_dict: dict):
    verified = contract_dict["module_info"].get("verification", {"verified": False})["verified"]
    return {
        "address": instance_link_from_str(contract_dict["_id"], net),
        "source_module": f"{'<i class="text-success bi bi-patch-check-fill"> </i>' if verified else ''}<span class='ccd'>{module_link(contract_dict.get('source_module', ''), net)}</span>",
        "creator": (
            account_link(contract_dict.get("v1")["owner"], net, app=app, tags=tags)  # type: ignore
            if contract_dict.get("v1")
            else account_link(contract_dict.get("v0")["owner"], net, app=app, tags=tags)  # type: ignore
        ),
        "name": f"<span class='ccd'>{h(contract_dict.get('v1')['name'][5:] if contract_dict.get('v1') else contract_dict.get('v0')['name'][5:])}</span>",  # type: ignore
        "address_download": f"{contract_dict['_id']}",
        "source_module_download": f"{contract_dict.get('source_module', '')}",
        "creator_download": f"{contract_dict.get('v1')['owner'] if contract_dict.get('v1') else contract_dict.get('v0')['owner']}",  # type: ignore
        "name_download": f"{contract_dict.get('v1')['name'][5:] if contract_dict.get('v1') else contract_dict.get('v0')['name'][5:]}",  # type: ignore
        "deployment_tx_slot_time": f"{humanize_age(dateutil.parser.parse(contract_dict['tx_deployed']['block_info']['slot_time']))}",
        "deployment_tx_slot_time_download": f"{contract_dict['tx_deployed']['block_info']['slot_time']}",
    }


def create_dict_for_tabulator_display_for_module_instances(net, tags: dict, contract: str):
    return {"address": instance_link_from_str(contract, net), "address_download": contract}


def create_dict_for_tabulator_display_for_plt_token(net, row: dict):
    ti = row["tag_information"]
    token_decimals = ti["decimals"]
    tm = ti.get("token_metadata")
    logo = (
        f'<img src="{tm.get("display", "")}"  style=" max-width: 16px;max-height: 16px;"  alt="">'
        if tm
        else ""
    )
    return {
        "token_display": f'{logo}<a href="/{net}/tokens/{ti["_id"]}"><span class="ccd text-secondary-emphasis">{ti["_id"]}</span></a><br/><span class="ccd_decimals text-secondary-emphasis">{round_x_decimal_with_comma(row["token_value"], token_decimals)} {ti["_id"]}</span>',
        "token_balance_usd": (
            f'<span class="ccd text-secondary-emphasis">${round_x_decimal_with_comma(row["token_value_USD"], 0)}</span><br/><span class="ccd_decimals text-secondary-emphasis">@{round_x_decimal_with_comma(row["exchange_rate"], 3)}</span>'
            if row["token_value_USD"] > 0.0
            else ""
        ),
        "token_display_download": f"{ti['_id']}",
        "token_balance_download": f"{row['token_value']}",
        "token_balance_usd_download": f"{row['token_value_USD']}",
    }


def create_dict_for_tabulator_display_for_plt_token_holders(
    net, user, app, tags: dict, row: dict, account_address: str, decimals: int
):
    return {
        "token_balance": f'<span class="text-secondary-emphasis">{token_amount_using_decimals_rounded(int(row["balance"]), decimals)}</span> <span class="ccd">{row["token_id"]}</span>',
        "account_address": account_address,
        "token_balance_download": f"{row['balance']}",
        "account_download": row["account_address"],
    }


def lock_status_badge(row: dict) -> str:
    status = row.get("status", "unknown")
    return {
        "open": '<span class="badge text-bg-success">Open</span>',
        "cancelled": '<span class="badge text-bg-secondary">Cancelled</span>',
    }.get(status, '<span class="badge text-bg-warning">Unknown</span>')


def lock_expiry_display(row: dict) -> str:
    expiry = row.get("expiry")
    if not expiry:
        return ""
    if is_past_datetime(expiry):
        return '<span class="badge text-bg-secondary">Expired</span>'
    return datetime_delta_format_until(expiry)


def lock_recipients_display(row: dict) -> str:
    recipients = row.get("recipients")
    return "Any" if recipients == "any" else str(len(recipients or []))


def create_dict_for_tabulator_display_for_plt_locks(
    net: str, row: dict, token_id: str, decimals: int
):
    lock_id_str = row.get("_id", "")

    balance = 0
    for fund in row.get("funds") or []:
        for amount in fund.get("amounts") or []:
            if amount.get("token") == token_id:
                balance += int(amount["amount"]["value"])

    return {
        "lock_id": f'<a href="/{net}/tokens/plt/lock/{lock_id_str}"><span class="ccd text-secondary-emphasis">{lock_id_str}</span></a>',
        "lock_id_download": lock_id_str,
        "status": lock_status_badge(row),
        "token_balance": f'<span class="text-secondary-emphasis">{token_amount_using_decimals_rounded(balance, decimals)}</span> <span class="ccd">{token_id}</span>',
        "token_balance_download": str(balance),
        "expiry": lock_expiry_display(row),
        "expiry_download": str(row.get("expiry") or ""),
        "recipients": lock_recipients_display(row),
        "controllers": str(len((row.get("controller") or {}).get("grants") or [])),
    }


def create_dict_for_tabulator_display_for_plt_locks_global(net: str, row: dict):
    lock_id_str = row.get("_id", "")
    token_ids = row.get("token_ids") or []
    tokens_display = ", ".join(
        f'<a href="/{net}/tokens/{token_id}"><span class="ccd">{token_id}</span></a>'
        for token_id in token_ids
    )

    return {
        "lock_id": f'<a href="/{net}/tokens/plt/lock/{lock_id_str}"><span class="ccd text-secondary-emphasis">{lock_id_str}</span></a>',
        "lock_id_download": lock_id_str,
        "status": lock_status_badge(row),
        "tokens": tokens_display,
        "tokens_download": ", ".join(token_ids),
        "expiry": lock_expiry_display(row),
        "expiry_download": str(row.get("expiry") or ""),
        "recipients": lock_recipients_display(row),
        "controllers": str(len((row.get("controller") or {}).get("grants") or [])),
    }


def create_dict_for_tabulator_display_for_account_plt_locks(net: str, row: dict):
    lock_id_str = row.get("lock_id", "")
    token_ids = row.get("token_ids") or []
    tokens_display = ", ".join(
        f'<a href="/{net}/tokens/{token_id}"><span class="ccd">{token_id}</span></a>'
        for token_id in token_ids
    )
    role_badge_colors = {
        "creator": "text-bg-primary",
        "controller": "text-bg-info",
        "funder": "text-bg-success",
        "recipient": "text-bg-warning text-dark",
    }
    roles_display = "".join(
        f'<span class="badge {role_badge_colors.get(role, "text-bg-secondary")} me-1">{role}</span>'
        for role in row.get("account_roles") or []
    )

    return {
        "roles": roles_display,
        "roles_download": ", ".join(row.get("account_roles") or []),
        "lock_id": f'<a href="/{net}/tokens/plt/lock/{lock_id_str}"><span class="ccd text-secondary-emphasis">{lock_id_str}</span></a>',
        "lock_id_download": lock_id_str,
        "status": lock_status_badge(row),
        "tokens": tokens_display,
        "tokens_download": ", ".join(token_ids),
        "expiry": lock_expiry_display(row),
        "expiry_download": str(row.get("expiry") or ""),
    }


def create_dict_for_tabulator_display_for_plt_lock_transactions(
    net: str, classified_tx, description: str
):
    tx_hash = classified_tx.transaction.hash
    block_height = classified_tx.transaction.block_info.height
    return {
        "hash": tx_hash_link(tx_hash, net),
        "hash_download": tx_hash,
        "block_height": block_height_link(block_height, net),
        "block_height_download": block_height,
        "description": description,
    }


def create_dict_for_tabulator_display_for_cis2_token_holders(
    net,
    user,
    app,
    tags: dict,
    row: dict,
    account_address: str,
    decimals: int,
    stored_token_address: dict | None,
):
    stored_token_address = stored_token_address or {}
    token_label = ""
    if stored_token_address.get("verified_information") is not None:
        if (
            stored_token_address.get("verified_information").get("token_type")  # type: ignore
            == "fungible"
        ):
            token_label = f"{stored_token_address['verified_information']['_id']}"

    return {
        "token_balance": f'<span class="text-secondary-emphasis">{token_amount_using_decimals_rounded(int(row["token_holding"]["token_amount"]), decimals)}</span> <span class="ccd">{token_label}</span>',
        "sender": account_address,
        "token_balance_download": f"{row['token_holding']['token_amount']}",
        "account_download": row["account_index"],
    }


def create_dict_for_tabulator_display_for_nft_tokens(
    net,
    user,
    app,
    tags: dict,
    row: dict,
):
    # `row` is the token document itself here, so the name may be in its CIS-2
    # metadata or in the agent card a registry published. Was
    # row["token_metadata"]["name"], which raises on metadata with a
    # description and no name, and showed the token id for every agent.
    display_name = token_display_name(row, row["token_id"])
    slug = split_contract_into_url_slug_and_token_id(row["contract"], row["token_id"])
    token_id = (
        f'<a href="/{net}/token/{slug}">'
        f'<span class="ccd text-secondary-emphasis">{h(display_name)}</span></a>'
    )
    return {
        "contract": f"<span class='ccd text-secondary-emphasis'>{h(row['contract'])}</span>",
        "token_id": token_id,
        "token_id_download": display_name,
        "last_height_processed": f'<a href="/{net}/block/{row["last_height_processed"]}"><span class="ccd">{round_x_decimal_with_comma(row["last_height_processed"], 0)}</span></a>',
        "last_height_processed_download": row["last_height_processed"],
    }


def create_dict_for_tabulator_display_for_fungible_token(net, row: dict):
    ai = row["address_information"]
    vi = row["verified_information"]
    token_decimals = 0
    if vi:
        token_decimals = vi["decimals"]
    else:
        if ai:
            token_decimals = ai["decimals"]

    return {
        "token_display": (
            f'<img src="{h(vi["logo_url"])}" style="max-width: 16px;max-height: 16px;" alt="">'
            f'<a href="/{net}/tokens/{h(vi["_id"])}">'
            f'<span class="ccd text-secondary-emphasis">{h(vi["_id"])}</span></a><br/>'
            f'<span class="ccd_decimals text-secondary-emphasis">'
            f"{round_x_decimal_with_comma(row['token_value'], token_decimals)} {h(vi['_id'])}</span>"
        ),
        "token_balance_usd": (
            f'<span class="ccd text-secondary-emphasis">${round_x_decimal_with_comma(row["token_value_USD"], 0)}</span><br/><span class="ccd_decimals text-secondary-emphasis">@{round_x_decimal_with_comma(ai["exchange_rate"], 3)}</span>'
            if row["token_value_USD"] > 0.0
            else ""
        ),
        "token_display_download": f"{vi['_id']}",
        "token_balance_download": f"{row['token_value']}",
        "token_balance_usd_download": f"{row['token_value_USD']}",
    }


def create_dict_for_tabulator_display_for_non_fungible_token(
    net, row: dict, sender: str, holder_link: str
):
    ai = row["address_information"]
    vi = row["verified_information"]

    if ai.get("special_type"):
        contract_index = CCD_ContractAddress.from_str(row["contract"]).index
        contract_subindex = CCD_ContractAddress.from_str(row["contract"]).subindex
        token_link = (
            f'<a href="/{net}/token/{contract_index}/{contract_subindex}/'
            f'{h(row["token_id"])}">{h(ai["token_metadata"]["name"])}</a>'
        )
    else:
        token_link = (
            f'<a href="/{net}/tokens/{h(vi["_id"])}/{h(row["token_id"])}">'
            f"{h(ai['token_metadata']['name'])}</a>"
            if ai.get("token_metadata")
            else f'<a href="/{net}/tokens/{h(vi["_id"])}/{h(row["token_id"])}">'
            f"{h(row['token_id'])}</a>"
        )

    return {
        "issuer": (
            f'<img src="{h(vi["logo_url"])}" style="max-width: 16px;max-height: 16px;" alt="">'
            f'<span class="ccd text-secondary-emphasis">{h(vi["display_name"])}'
            f"{' (non-CIS)' if ai.get('special_type') else ''}</span>"
        ),
        "token": token_link,
        "balance": f'<span class="ccd_decimals  text-secondary-emphasis">{row["token_amount"]}</span>{holder_link}',
        "issuer_download": f"{vi['display_name']}",
        "sender": sender,
        "token_download": (
            f"{row['token_id']}"
            if not ai.get("token_metadata")
            else f"{ai['token_metadata']['name']}"
        ),
        "balance_download": f"{row['token_amount']}",
    }


#: Schemes a metadata URL may use in a link. Everything else -- javascript:,
#: data:, vbscript:, file: -- either runs code on this origin when clicked or
#: opens something the browser should not be opening on our say-so.
LINKABLE_URL_SCHEMES = frozenset({"http", "https"})


def safe_url(url: str | None) -> str:
    """A metadata URL that is safe to put in an href, or "" if it is not.

    metadata_url is whatever the contract returned, so it is attacker-supplied
    in the same way a token's name is. Escaping is not enough here: it stops
    the value breaking out of the attribute, but `href="javascript:..."` needs
    no quotes to break out of, and one click runs script on this origin.

    Browsers are lenient about what counts as a scheme -- leading whitespace,
    and tabs or newlines *inside* the word, are all ignored, so "java\tscript:"
    parses as javascript:. Those characters are stripped before the scheme is
    read rather than after, otherwise the check reads a different string than
    the browser will.

    Returns "" rather than raising: a token with an unusable metadata URL
    should still render, just without a live link.
    """
    raw = str(url or "").strip()
    if not raw:
        return ""
    cleaned = "".join(ch for ch in raw if ch >= " " and ch not in "\t\r\n")
    from urllib.parse import urlsplit

    try:
        scheme = urlsplit(cleaned).scheme.lower()
    except ValueError:
        return ""
    return cleaned if scheme in LINKABLE_URL_SCHEMES else ""


def short_url(url: str | None, tail: int = 24) -> str:
    """A URL short enough to sit in a table cell, still recognisable.

    Metadata URLs are long and unbroken -- an agentverse address is a 60-plus
    character path segment with nothing to wrap at -- so shown whole they push
    the box wider than its column. Keep the host, which says who publishes it,
    and the end of the path, which is what tells two tokens' URLs apart; the
    middle is what nobody reads. The full URL stays in the link itself.
    """
    if not url:
        return ""
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    if not parts.netloc:
        return url if len(url) <= tail * 2 else f"{url[:tail]}…{url[-tail:]}"
    host = parts.netloc
    # An S3 virtual-hosted bucket name alone can run past 50 characters, and
    # dots are not break points either. Keep both ends of the host: the start
    # names the bucket or service, the end names the provider.
    if len(host) > tail + 8:
        keep = (tail + 8) // 2
        host = f"{host[:keep]}…{host[-keep:]}"
    segments = [seg for seg in parts.path.split("/") if seg]
    last = segments[-1] if segments else ""
    if len(last) > tail:
        last = f"{last[: tail // 2]}…{last[-(tail // 2) :]}"
    if not last:
        return host
    middle = "/…/" if len(segments) > 1 else "/"
    return f"{host}{middle}{last}"


#: Addresses a hop between us and the visitor has. Spelled out rather than
#: `is_private`, which also covers the documentation ranges and says nothing
#: about which of them are ours.
_OWN_HOPS = [
    ipaddress.ip_network(n)
    for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8", "169.254.0.0/16")
    + ("::1/128", "fc00::/7", "fe80::/10")
]


def _is_our_own_hop(address) -> bool:
    return any(address.version == n.version and address in n for n in _OWN_HOPS)


def client_ip(request) -> str:
    """The end user's address, from the proxy header or the peer.

    Lives here rather than in factory because the auth router needs it too, to
    forward on to the API: importing it from factory made a cycle -- factory
    imports the routers at module level, so the router's import of factory ran
    against a half-built module and failed on startup.
    """
    peer = request.client.host if request.client else ""
    forwarded = request.headers.get("x-forwarded-for", "")
    if not forwarded:
        return peer
    # Read from the right: the entry nearest us was written by a proxy we run,
    # and everything further left is whatever the client chose to send. Hops
    # of our own (private, loopback) are skipped to reach the first public
    # address, which is the visitor. Each entry has to be an address: this
    # becomes a Redis key and a header on a call to the api.
    entries = []
    for part in forwarded.split(","):
        try:
            entries.append(ipaddress.ip_address(part.strip()))
        except ValueError:
            return peer
    for address in reversed(entries):
        if not _is_our_own_hop(address):
            return str(address)
    return str(entries[-1])


def h(value) -> str:
    """HTML-escape a value that came from outside this codebase.

    The functions below build HTML with f-strings and hand it to Tabulator
    columns declared `formatter: "html"`, which insert it as markup. Anything
    interpolated into that is executed if it contains a tag, and a token's
    metadata is written by whoever deployed the contract -- permissionless, and
    already carrying markup: token descriptions in production contain <p> tags
    today. A name is one `<img src=x onerror=...>` away from running script on
    this origin, which on a block explorer means rewriting the addresses and
    amounts a reader is trusting.

    Applied to the data going into the HTML, never to the markup around it, and
    never to the `_download` fields -- those are exported as CSV, where an
    escaped ampersand is corruption rather than safety.
    """
    return str(escape("" if value is None else value))


def token_display_name(address_information: dict | None, token_id: str | None = None) -> str:
    """What to call a token, in descending order of how much it tells you.

    CIS-2 `name` first, then the agent card a registry published -- where the
    name may be under `name`, or only as the agent's `address` -- and the token
    id last. The id is unique and useless: it distinguishes rows without saying
    anything about them, so it is the fallback rather than the default.

    Shared by the tabulator tables and the token heading. The two disagreeing
    about what a token is called is the kind of drift that starts with one of
    them being "just a small fix".
    """
    ai = address_information or {}
    metadata = ai.get("token_metadata") or {}
    card = ai.get("raw_metadata") or {}
    agent_metadata = card.get("agent_metadata") or {}
    name = (
        metadata.get("name")
        or card.get("name")
        # Some registries name the agent inside agent_metadata instead, and
        # agentverse publishes no name at all -- only the agent's address.
        or agent_metadata.get("label")
        or card.get("address")
    )
    return str(name or token_id or ai.get("token_id") or ai.get("_id") or "")


def create_dict_for_tabulator_display_for_unverified_token(net, row: dict):
    ai = row["address_information"] or {}
    token_address = ai.get("_id", row["token_address"])
    token_id = ai.get("token_id", row["token_id"])
    return {
        "issuer": f'<span class="ccd text-secondary-emphasis">{h(row["contract"])}</span>',
        # Was `ai["token_metadata"]["name"]` guarded only by the presence of
        # token_metadata -- which raises on metadata carrying a description but
        # no name, and showed nothing for an agent whose name is in its card.
        "token": (
            f'<a href="/{net}/token/{split_into_url_slug(token_address)}">'
            f"{h(token_display_name(ai, token_id))}</a>"
        ),
        "balance": f'<span class="ccd_decimals  text-secondary-emphasis">{row["token_amount"]}</span>',
        "issuer_download": f"{row['contract']}",
        "token_download": token_display_name(ai, token_id),
        "balance_download": f"{row['token_amount']}",
    }


def create_dict_for_tabulator_display_for_rewards(net, reward_source: dict):
    reward = reward_source["reward"]
    return {
        "sum_of_rewards": f"{micro_ccd_display(int(reward['transaction_fees'] + reward['baker_reward'] + reward['finalization_reward']))}</span>",  # type: ignore
        "date": f"{reward_source['date']}",
    }


def create_dict_for_tabulator_display_for_blocks(net, block: dict):
    # classified_tx.transaction.block_info.slot_time = (
    #     classified_tx.transaction.block_info.slot_time.isoformat()
    # )
    block_info = CCD_BlockInfo(**block)
    return {
        "transaction_block_info_slot_time": f'<span class="ccd">{block_info.slot_time:%H:%M:%S}</span>',
        "hash": f'<a href="/{net}/block/{block_info.hash}"><span class="ccd">{block_hash_link(block_info.hash, net)}</span></a>',
        "parent_block": f'<a href="/{net}/block/{block_info.parent_block}"><span class="ccd">{block_hash_link(block_info.parent_block, net)}</span></a>',
        "block_height": f'<span class="ccd">{round_x_decimal_with_comma(block_info.height, 0)}</span>',
        "validator": f'<a class="" href="/{net}/account/{block_info.baker}"><span class="ccd">{block_info.baker}</span></a>',
        "transaction_count": f'<span class="ccd">{round_x_decimal_with_comma(block_info.transaction_count, 0)}</span>',
        "epoch": f'<span class="ccd">{round_x_decimal_with_comma(block_info.epoch, 0)}</span>',
        "block_height_since": block_info.height,
    }


def create_dict_for_tabulator_display_for_pools(net, pool: dict):
    # classified_tx.transaction.block_info.slot_time = (
    #     classified_tx.transaction.block_info.slot_time.isoformat()
    # )

    return {
        "d180d": (
            f'<span class="ccd">{round_x_decimal_with_comma(100 * pool["d180"]["apy"], 2)}%</span>'
            if pool.get("d180")
            else "--"
        ),
        "d180d_download": (
            f"{round_x_decimal_with_comma(100 * pool['d180']['apy'], 2)}%"
            if pool.get("d180")
            else "--"
        ),
        "block_commission_rate_download": (
            f"{round_x_decimal_with_comma(100 * pool['block_commission_rate'], 2)}%"
        ),
        "tx_commission_rate_download": (
            f"{round_x_decimal_with_comma(100 * pool['tx_commission_rate'], 2)}%"
        ),
        "block_commission_rate": f'<span class="ccd">{round_x_decimal_with_comma(100 * pool["block_commission_rate"], 2)}%</span>',
        "tx_commission_rate": f'<span class="ccd">{round_x_decimal_with_comma(100 * pool["tx_commission_rate"], 2)}%</span>',
        # "transaction_block_info_slot_time": f'<span class="ccd">{pool.slot_time:%H:%M:%S}</span>',
        # "hash": f'<a href="/{net}/block/{pool.hash}"><span class="ccd">{block_hash_link(block_info.hash, net)}</span></a>',
        # "parent_block": f'<a href="/{net}/block/{block_info.parent_block}"><span class="ccd">{block_hash_link(block_info.parent_block, net)}</span></a>',
        # "block_height": f'<span class="ccd">{round_x_decimal_with_comma(block_info.height, 0)}</span>',
        "validator": f'<a class="" href="/{net}/account/{pool["baker_id"]}"><span class="ccd">{pool["baker_id"]}</span></a>',
        "validator_id": pool["baker_id"],
        "node_name": (f'<span class="ccd">{pool["node_name"]}</span>' if pool["node_name"] else ""),
        "node_name_download": (pool["node_name"] if pool["node_name"] else ""),
        "status": pool["status"],
        # cap and delegated are absent for a pool removed this reward period
        "pool_remaining": (
            f"<span  >{micro_ccd_no_decimals((pool['delegated_capital_cap'] or 0) - (pool['delegated_capital'] or 0))}</span>"
        ),
        "delegated_percentage": pool["delegated_percentage"],
        "delegated_percentage_remaining": pool["delegated_percentage_remaining"],
        "delegated_percentage_remaining_format": f'<span class="ccd">{round_x_decimal_with_comma(pool["delegated_percentage_remaining"], 2)}%</span>',
        "effective_stake": f"<span  >{micro_ccd_no_decimals(pool['effective_stake'])}</span>",
        "effective_stake_value": pool["effective_stake"] / 1_000_000,
        # "transaction_count": f'<span class="ccd">{round_x_decimal_with_comma(block_info.transaction_count, 0)}</span>',
        # "epoch": f'<span class="ccd">{round_x_decimal_with_comma(block_info.epoch, 0)}</span>',
        # "block_height_since": block_info.height,
    }


def create_dict_for_tabulator_display(
    net,
    classified_tx,
    type_additional_info: str,
    sender: str | None = None,
    app: FastAPI | None = None,
    tags: dict | None = None,
    wallet_contract_address: str | None = None,
    public_key: str | None = None,
):
    # classified_tx.transaction.block_info.slot_time = (
    #     classified_tx.transaction.block_info.slot_time.isoformat()
    # )
    cost = 0
    if classified_tx.transaction.account_transaction:
        cost = (
            classified_tx.transaction.account_transaction.cost
            if classified_tx.transaction.account_transaction
            else 0
        )
        cost = (
            classified_tx.transaction.account_transaction.sponsor.cost
            if classified_tx.transaction.account_transaction.sponsor
            else cost
        )
    x402 = x402_for_tx(classified_tx.transaction)
    return {
        "sponsored": classified_tx.transaction.account_transaction.sponsor is not None
        if classified_tx.transaction.account_transaction
        else False,
        "x402": x402.kind if x402 else None,
        "human_age": f"{humanize_age(classified_tx.transaction.block_info.slot_time)}",
        "timestamp": f'<span class="ccd">{classified_tx.transaction.block_info.slot_time:%H:%M:%S}</span>',
        "transaction_block_info_slot_time": classified_tx.transaction.block_info.slot_time.isoformat(),
        "transaction_account_transaction_cost": cost,
        "transaction_type_contents": f"{classified_tx.transaction.type.contents}{'-' + classified_tx.transaction.type.additional_data if classified_tx.transaction.type.additional_data else ''}",
        "plt_event": classified_tx.transaction.type.additional_data,
        # "transaction": classified_tx.transaction.model_dump(
        #     exclude_none=True, warnings=False
        # ),
        "hash": f'<a href="/{net}/transaction/{classified_tx.transaction.hash}"><span class="ccd">{tx_hash_link(classified_tx.transaction.hash, net)}</span></a>',
        "block_height": f'<a href="/{net}/block/{classified_tx.transaction.block_info.height}"><span class="ccd">{round_x_decimal_with_comma(classified_tx.transaction.block_info.height, 0)}</span></a>',
        "type_additional_info": type_additional_info,
        "sender": sender,
        "tx_index": classified_tx.transaction.index,
        "block_height_since": classified_tx.transaction.block_info.height,
        "public_key": account_link(public_key, net, app=app) if public_key else "",
        "wallet_contract_address": (
            instance_link_from_str(wallet_contract_address, net, tags=tags)
            if wallet_contract_address
            else ""
        ),
        # for downloads
        "hash_download": classified_tx.transaction.hash,
        "type_additional_info_download": (
            classified_tx.amount / 1000000 if classified_tx.amount else ""
        ),
        "block_height_download": classified_tx.transaction.block_info.height,
        "sender_download": (
            classified_tx.transaction.account_transaction.sender
            if classified_tx.transaction.account_transaction
            else "Chain"
        ),
        "transaction_block_info_slot_time_download": f"{dateutil.parser.parse(classified_tx.transaction.block_info.slot_time.isoformat()):%Y-%m-%d %H:%M:%S}",
    }


def create_dict_for_tabulator_display_plt_transactions(
    net,
    classified_tx,
    type_additional_info: str,
    sender: str | None = None,
    app: FastAPI | None = None,
    tags: dict | None = None,
):
    return {
        "human_age": f"{humanize_age(classified_tx.transaction.block_info.slot_time)}",
        "timestamp": f'<span class="ccd">{classified_tx.transaction.block_info.slot_time:%H:%M:%S}</span>',
        "transaction_block_info_slot_time": classified_tx.transaction.block_info.slot_time.isoformat(),
        "transaction_account_transaction_cost": (
            classified_tx.transaction.account_transaction.cost
            if classified_tx.transaction.account_transaction
            else 0
        ),
        "first_event_str": classified_tx.transaction.type.additional_data,
        "transaction_type_contents": f"{classified_tx.transaction.type.contents}{'-' + classified_tx.transaction.type.additional_data if classified_tx.transaction.type.additional_data else ''}",
        "hash": f'<a href="/{net}/transaction/{classified_tx.transaction.hash}"><span class="ccd">{tx_hash_link(classified_tx.transaction.hash, net)}</span></a>',
        "block_height": f'<a href="/{net}/block/{classified_tx.transaction.block_info.height}"><span class="ccd">{round_x_decimal_with_comma(classified_tx.transaction.block_info.height, 0)}</span></a>',
        "type_additional_info": type_additional_info,
        "sender": sender,
        "tx_index": classified_tx.transaction.index,
        "block_height_since": classified_tx.transaction.block_info.height,
        # for downloads
        "hash_download": classified_tx.transaction.hash,
        "type_additional_info_download": (
            classified_tx.amount / 1000000 if classified_tx.amount else ""
        ),
        "block_height_download": classified_tx.transaction.block_info.height,
        "sender_download": (
            classified_tx.transaction.account_transaction.sender
            if classified_tx.transaction.account_transaction
            else "Chain"
        ),
        "transaction_block_info_slot_time_download": f"{dateutil.parser.parse(classified_tx.transaction.block_info.slot_time.isoformat()):%Y-%m-%d %H:%M:%S}",
    }


def create_dict_for_tabulator_display_smart_wallet_events(
    net, event: dict, balances_all: dict, cis5_event_translations, public_key: str
):
    if "ccd_amount" not in event["recognized_event"]:
        token_address = f"{event['recognized_event']['cis2_token_contract_address']}-{event['recognized_event']['token_id']}"
        token_info = balances_all[token_address]
        if token_info:
            ai = token_info["address_information"]
            vi = token_info["verified_information"]
            token_decimals = 0

            if vi:
                token_decimals = vi.get("decimals", 0)
                token_name = vi["display_name"]
            else:
                token_name = event["recognized_event"]["cis2_token_contract_address"]
                if ai:
                    token_decimals = ai.get("decimals", 0)

            if ai:
                if ai.get("token_metadata"):
                    token_name = ai["token_metadata"]["name"]

    token_display = ""
    token_display_download = ""
    if "ccd" in event["event_info"]["event_type"]:
        token_display = "CCD"
        token_display_download = "CCD"
    else:
        if vi:
            token_display = (
                f'<img src="{h(vi["logo_url"])}" style="max-width: 16px;max-height: 16px;" alt="">'
            )
        token_display += (
            f'<a href="/{net}/token/{split_into_url_slug(token_address)}">{h(token_name)}</a>'
        )
        token_display_download = f"{split_into_url_slug(token_address)}-{token_name}"
    if "ccd_amount" in event["recognized_event"]:
        if event["from_address_canonical"] == public_key:
            amount = f"- {micro_ccd_display(event['recognized_event']['ccd_amount'])}"
        else:
            amount = f"{micro_ccd_display(event['recognized_event']['ccd_amount'])}"
    elif "token_amount" in event["recognized_event"]:
        unit = ""
        if vi:
            if vi["token_type"] == "fungible":
                unit = vi["_id"]

        amount = f"{
            token_amount_using_decimals_rounded(
                event['recognized_event']['token_amount'], token_decimals, token_decimals
            )
        } {unit}"
    return {
        "hash": f'<a href="/{net}/transaction/{event["tx_info"]["tx_hash"]}"><span class="ccd">{tx_hash_link(event["tx_info"]["tx_hash"], net)}</span></a>',
        "date": event["tx_info"]["date"],
        "action": cis5_event_translations[event["event_info"]["event_type"]],
        "ccd_token": token_display,
        "amount": amount,
        "hash_download": event["tx_info"]["tx_hash"],
        "date_download": event["tx_info"]["date"],
        "action_download": cis5_event_translations[event["event_info"]["event_type"]],
        "ccd_token_download": token_display_download,
        "amount_download": (
            event["recognized_event"]["ccd_amount"]
            if "ccd_amount" in event["recognized_event"]
            else event["recognized_event"]["token_amount"]
        ),
    }
