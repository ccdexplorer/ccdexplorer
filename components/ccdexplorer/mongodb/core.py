import inspect
from enum import Enum
from typing import Dict

from pymongo import AsyncMongoClient, MongoClient, ReadPreference
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.collection import Collection
from rich.console import Console

from ccdexplorer.env import MONGO_MAX_POOL_SIZE, MONGO_READ_PREFERENCE, MONGO_URI
from ccdexplorer.tooter import Tooter, TooterChannel, TooterType

console = Console()

_READ_PREFERENCE_BY_NAME = {
    "primary": ReadPreference.PRIMARY,
    "primaryPreferred": ReadPreference.PRIMARY_PREFERRED,
    "secondary": ReadPreference.SECONDARY,
    "secondaryPreferred": ReadPreference.SECONDARY_PREFERRED,
    "nearest": ReadPreference.NEAREST,
}


def _resolve_read_preference(nearest: bool):
    """Read preference for MongoDB()/MongoMotor(). `nearest=True` normally
    means PRIMARY (naming is historical, not a mistake to "fix" here); the
    MONGO_READ_PREFERENCE env var lets the test harness override that when
    pointed at a replica-set secondary that can't serve PRIMARY-affinity reads.
    """
    if MONGO_READ_PREFERENCE:
        override = _READ_PREFERENCE_BY_NAME.get(MONGO_READ_PREFERENCE)
        if override is not None:
            return override
    return ReadPreference.PRIMARY if nearest else None


def _resolve_caller_name(caller_name: str | None) -> str:
    if caller_name:
        return caller_name

    frame = inspect.currentframe()
    try:
        outer_frame = frame.f_back.f_back if frame and frame.f_back else None
        if outer_frame is None:
            return "<unknown>"
        return outer_frame.f_globals.get("__name__", "<unknown>")
    finally:
        del frame


#: How long a majority-acknowledged write waits before reporting a timeout.
#: Generous, because the replica set spans the WireGuard tunnel and a slow
#: secondary should not fail a write that is about to be acknowledged.
DURABLE_WRITE_TIMEOUT_MS = 30_000


def _client_kwargs(nearest: bool, caller_name: str, durable_writes: bool = False) -> dict:
    """Shared connection options for MongoDB()/MongoMotor().

    `appname` is what makes a connection attributable server-side: it shows up
    in mongod's logs and in db.currentOp(), so "which service opened these
    connections" is answerable without guessing. caller_name was previously
    only used for local error messages and never reached the driver.

    `maxPoolSize` bounds each client's pool -- see MONGO_MAX_POOL_SIZE.

    `durable_writes` asks for `w="majority"` on every write this client makes,
    rather than the default `w=1` acknowledgement from the primary alone. A
    w=1 write is acknowledged before any secondary has it, so an election
    discards it: on 2026-10-30 ccd-100 stopped answering replication
    heartbeats, lost the primary, and rolled back eleven seconds of writes
    that had all been reported successful. Opt-in rather than the default
    because majority costs a round trip to a secondary on every write, which
    the per-block ingest path does thousands of times and cannot afford --
    and which it does not need, since it recomputes from the chain. Jobs
    whose output is computed once and never revisited do need it.
    """
    kwargs: dict = {
        "appname": f"ccdexplorer:{caller_name}",
        "maxPoolSize": MONGO_MAX_POOL_SIZE,
    }
    read_pref = _resolve_read_preference(nearest)
    if read_pref is not None:
        kwargs["read_preference"] = read_pref
    if durable_writes:
        # wtimeoutms bounds the wait, and a write that times out is NOT rolled
        # back -- it may still commit afterwards. That ambiguity is acceptable
        # only where the caller can safely redo the write, which is why this
        # is documented on the parameter rather than hidden here.
        kwargs["w"] = "majority"
        kwargs["wtimeoutms"] = DURABLE_WRITE_TIMEOUT_MS
    return kwargs


def _build_connection_error_message(client_name: str, caller_name: str, error: Exception) -> str:
    return (
        "Cannot connect to MongoDB, "
        f"caller_name={caller_name}, client={client_name}, with error: {error}"
    )


class Collections(Enum):
    """
    Enum class representing various MongoDB collection names used in the application.

    Attributes:
        all_account_addresses: Collection for all account addresses.
        blocks: Collection for blocks.
        blocks_log: Collection for blocks log.
        transactions: Collection for transactions.
        special_events: Collection for special events.
        instances: Collection for instances.
        modules: Collection for modules.
        paydays: Collection for paydays.
        paydays_performance: Collection for paydays performance.
        paydays_rewards: Collection for paydays rewards.
        paydays_apy_intermediate: Collection for paydays APY intermediate.
        paydays_current_payday: Collection for current payday.
        paydays_helpers: Collection for payday helpers.
        involved_accounts_transfer: Collection for involved accounts transfer.
        nightly_accounts: Collection for nightly accounts.
        blocks_at_end_of_day: Collection for blocks at end of day.
        blocks_per_day: Collection for blocks per day.
        helpers: Collection for helpers.
        memo_transaction_hashes: Collection for memo transaction hashes.
        cns_domains: Collection for CNS domains.
        dashboard_nodes: Collection for dashboard nodes.
        tokens_accounts: Collection for token accounts.
        tokens_links_v2: Collection for token links version 2.
        tokens_links_v3: Collection for token links version 3.
        tokens_token_addresses_v2: Collection for token addresses version 2.
        tokens_tags: Collection for token tags.
        tokens_logged_events: Collection for token logged events.
        tokens_logged_events_v2: Collection for token logged events version 2.
        tokens_token_addresses: Collection for token addresses.
        memos_to_hashes: Collection for memos to hashes.
        credentials_issuers: Collection for credential issuers.
        impacted_addresses: Collection for impacted addresses.
        impacted_addresses_pre_payday: Collection for impacted addresses pre-payday.
        impacted_addresses_all_top_list: Collection for all top list of impacted addresses.
        pre_tokens_overview: Collection for pre-rendered tokens overview.
        pre_addresses_by_contract_count: Collection for pre-rendered addresses by contract count.
        pre_tokens_by_address: Collection for pre-rendered tokens by address.
        statistics: Collection for statistics.
        pre_render: Collection for pre-rendered data.
        cis5_public_keys_contracts: Collection for CIS5 public keys contracts.
        cis5_public_keys_info: Collection for CIS5 public keys info.
        projects: Collection for projects.
        usecases: Collection for use cases.
        tokens_impacted_addresses: Collection for tokens impacted addresses.
        tnt_logged_events: Collection for TNT logged events.
        queue_todo: Collection for queue to-do items.
        tx_types_count: Collection for transaction types count.
    """

    all_account_addresses = "all_account_addresses"
    blocks = "blocks"
    blocks_log = "blocks_log"
    transactions = "transactions"
    special_events = "special_events"
    instances = "instances"
    modules = "modules"
    paydays = "paydays"
    paydays_performance = "paydays_performance"
    paydays_rewards = "paydays_rewards"
    paydays_apy_intermediate = "paydays_apy_intermediate"
    paydays_current_payday = "paydays_current_payday"
    paydays_v2 = "paydays_v2"
    paydays_v2_performance = "paydays_v2_performance"
    paydays_v2_rewards = "paydays_v2_rewards"
    paydays_v2_apy = "paydays_v2_apy"
    paydays_v2_current_payday = "paydays_v2_current_payday"
    paydays_v2_validators_missed = "paydays_v2_validators_missed"
    paydays_helpers = "paydays_helpers"
    involved_accounts_transfer = "involved_accounts_transfer"
    nightly_accounts = "nightly_accounts"
    blocks_at_end_of_day = "blocks_at_end_of_day"
    blocks_per_day = "blocks_per_day"
    helpers = "helpers"
    memo_transaction_hashes = "memo_transaction_hashes"
    cns_domains = "cns_domains"
    dashboard_nodes = "dashboard_nodes"
    tokens_accounts = "tokens_accounts"
    tokens_links_v2 = "tokens_links_v2"
    tokens_links_v3 = "tokens_links_v3"
    tokens_token_addresses_v2 = "tokens_token_addresses_v2"
    tokens_tags = "tokens_tags"
    tokens_logged_events = "tokens_logged_events"
    tokens_logged_events_v2 = "tokens_logged_events_v2"
    tokens_token_addresses = "tokens_token_addresses"
    memos_to_hashes = "memos_to_hashes"
    credentials_issuers = "credentials_issuers"
    impacted_addresses = "impacted_addresses"
    impacted_addresses_pre_payday = "impacted_addresses_pre_payday"
    impacted_addresses_all_top_list = "impacted_addresses_all_top_list"
    # statistics and pre-renders
    pre_tokens_overview = "pre_tokens_overview"
    pre_addresses_by_contract_count = "pre_addresses_by_contract_count"
    pre_tokens_by_address = "pre_tokens_by_address"
    statistics = "statistics"
    pre_render = "pre_render"
    cis5_public_keys_contracts = "cis5_public_keys_contracts"
    cis5_public_keys_info = "cis5_public_keys_info"
    tx_types_count = "tx_types_count"
    # addresses and contracts per net per usecase
    projects = "projects"
    usecases = "usecases"
    tokens_impacted_addresses = "tokens_impacted_addresses"
    tnt_logged_events = "tnt_logged_events"
    queue_todo = "queue_todo"
    validator_logs = "validator_logs"
    blocks_with_only_chain_txs = "blocks_with_only_chain_txs"
    # PLT
    plts_links = "plts_links"
    plts_tags = "plts_tags"
    plts_locks = "plts_locks"
    plts_locks_links = "plts_locks_links"
    celery_taskmeta = "celery_taskmeta"
    stable_address_info = "stable_address_info"


class CollectionsUtilities(Enum):
    """
    Enum class representing various MongoDB collection names used in the application.

    Attributes:
        labeled_accounts (str): Collection name for labeled accounts.
        labeled_accounts_metadata (str): Collection name for labeled accounts metadata.
        exchange_rates (str): Collection name for exchange rates.
        exchange_rates_historical (str): Collection name for historical exchange rates.
        exchange_rates_intraday (str): Collection name for the intraday CCD price series.
        users_v2_prod (str): Collection name for production users (version 2).
        users_v2_dev (str): Collection name for development users (version 2).
        message_log (str): Collection name for message logs.
        preferences_explanations (str): Collection name for preferences explanations.
        release_notes (str): Collection name for release notes.
        token_api_translations (str): Collection name for token API translations.
        projects (str): Collection name for projects (use case management).
        usecases (str): Collection name for use cases (use case management).
        helpers (str): Collection name for helpers (use case management).
        api_api_keys (str): Collection name for API keys.
        api_users (str): Collection name for API users.
    """

    labeled_accounts = "labeled_accounts"
    labeled_accounts_metadata = "labeled_accounts_metadata"
    exchange_rates = "exchange_rates"
    exchange_rates_historical = "exchange_rates_historical"
    exchange_rates_intraday = "exchange_rates_intraday"
    users_v2_prod = "users_v2_prod"
    users_v2_dev = "users_v2_dev"
    user_sessions = "user_sessions"
    login_audit_log = "login_audit_log"
    login_codes = "login_codes"
    message_log = "message_log"
    preferences_explanations = "preferences_explanations"
    release_notes = "release_notes"
    token_api_translations = "token_api_translations"
    token_notices = "token_notices"
    # use case management
    projects = "projects"
    usecases = "usecases"
    helpers = "helpers"
    # api
    api_api_keys = "api_api_keys"
    # api
    api_users = "api_users"
    api_usage_daily = "api_usage_daily"


class MongoDB:
    def __init__(
        self,
        tooter: Tooter | None,
        nearest: bool = False,
        caller_name: str | None = None,
        durable_writes: bool = False,
    ):
        """`durable_writes=True` makes every write here wait for a majority of
        the replica set, so an election cannot discard it. Use it where losing
        an acknowledged write loses data for good -- a statistic computed once
        for a date and never revisited -- and where redoing a write is safe,
        because a majority write that times out leaves an ambiguous outcome.
        See _client_kwargs for the incident this exists for.
        """
        self.tooter = tooter
        self.caller_name = _resolve_caller_name(caller_name)
        try:
            con = MongoClient(
                MONGO_URI,
                **_client_kwargs(nearest, self.caller_name, durable_writes),
            )
            self.connection: MongoClient = con

            self.mainnet_db = con["concordium_mainnet"]
            self.mainnet: Dict[Collections, Collection] = {}
            for collection in Collections:
                self.mainnet[collection] = self.mainnet_db[collection.value]

            self.testnet_db = con["concordium_testnet"]
            self.testnet: Dict[Collections, Collection] = {}
            for collection in Collections:
                self.testnet[collection] = self.testnet_db[collection.value]

            self.devnet_db = con["concordium_devnet"]
            self.devnet: Dict[Collections, Collection] = {}
            for collection in Collections:
                self.devnet[collection] = self.devnet_db[collection.value]

            self.utilities_db = con["concordium_utilities"]
            self.utilities: Dict[CollectionsUtilities, Collection] = {}
            for collection in CollectionsUtilities:
                self.utilities[collection] = self.utilities_db[collection.value]

            console.log(con.server_info()["version"])
        except Exception as e:
            message = _build_connection_error_message("MongoDB", self.caller_name, e)
            print(message)
            if self.tooter is not None:
                self.tooter.send(
                    channel=TooterChannel.NOTIFIER,
                    message=message,
                    notifier_type=TooterType.MONGODB_ERROR,
                )


class MongoMotor:
    def __init__(
        self,
        tooter: Tooter | None,
        nearest: bool = False,
        caller_name: str | None = None,
    ):
        self.tooter = tooter
        self.caller_name = _resolve_caller_name(caller_name)
        try:
            con = AsyncMongoClient(MONGO_URI, **_client_kwargs(nearest, self.caller_name))
            self.connection = con

            self.mainnet_db = con["concordium_mainnet"]
            self.mainnet: Dict[Collections, AsyncCollection] = {}
            for collection in Collections:
                self.mainnet[collection] = self.mainnet_db[collection.value]

            self.testnet_db = con["concordium_testnet"]
            self.testnet: Dict[Collections, AsyncCollection] = {}
            for collection in Collections:
                self.testnet[collection] = self.testnet_db[collection.value]

            self.devnet_db = con["concordium_devnet"]
            self.devnet: Dict[Collections, AsyncCollection] = {}
            for collection in Collections:
                self.devnet[collection] = self.devnet_db[collection.value]

            self.utilities_db: AsyncDatabase = con["concordium_utilities"]
            self.utilities: Dict[CollectionsUtilities, AsyncCollection] = {}
            for collection in CollectionsUtilities:
                self.utilities[collection] = self.utilities_db[collection.value]
            # console.log(f'Motor: {con.server_info()["version"]}')
        except Exception as e:
            message = _build_connection_error_message("MongoMotor", self.caller_name, e)
            print(message)
            if self.tooter is not None:
                self.tooter.send(
                    channel=TooterChannel.NOTIFIER,
                    message=message,
                    notifier_type=TooterType.MONGODB_ERROR,
                )


def build_collection_identifier(namespace: str, collection: Collections):
    return f"{namespace}.{collection.value}"


def net_db(container, net):
    """Pick the per-network collection dict off a MongoDB/MongoMotor container.

    `net` may be a NET enum member or a plain "mainnet"/"testnet"/"devnet" string.
    """
    key = net.value if hasattr(net, "value") else net
    if key not in ("mainnet", "testnet", "devnet"):
        raise ValueError(f"Unknown net {net!r}")
    return getattr(container, key)


#: BSON's widest integer is a signed 64-bit one.
BSON_INT_MIN, BSON_INT_MAX = -(2**63), 2**63 - 1


def bson_safe(value):
    """A copy of `value` Mongo can store: every int BSON cannot hold, as text.

    A u64 off the chain -- a timestamp, a contract index -- can be wider than
    BSON's signed 64 bits, and pymongo then raises OverflowError while
    encoding, which fails the whole bulk_write the document is part of.
    Ints BSON can hold, bools included, are left exactly as they are.
    """
    if isinstance(value, dict):
        return {key: bson_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [bson_safe(item) for item in value]
    if isinstance(value, int) and not BSON_INT_MIN <= value <= BSON_INT_MAX:
        return str(value)
    return value
