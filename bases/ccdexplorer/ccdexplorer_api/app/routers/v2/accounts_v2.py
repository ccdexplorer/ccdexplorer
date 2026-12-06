"""Routes for paginating, searching, and summarizing account-level data."""

# pyright: reportOptionalMemberAccess=false
# pyright: reportOptionalSubscript=false
# pyright: reportAttributeAccessIssue=false
# pyright: reportAssignmentType=false
# pyright: reportPossiblyUnboundVariable=false
# pyright: reportArgumentType=false

import json
import asyncio
from typing import Any, AsyncIterator

from ccdexplorer.ccdexplorer_api.app.utils import (
    failure,
    SEARCH_LIMIT,
    SEARCH_MAX_TIME_MS,
    apply_docstring_router_wrappers,
    await_await,
    search_pattern,
)
import httpx2 as httpx
from ccdexplorer.ccdexplorer_api.app.state_getters import (
    get_blocks_per_day,
    get_grpcclient,
    get_httpx_client,
    get_mongo_motor,
)
from ccdexplorer.domain.credential import Identity
from ccdexplorer.domain.generic import NET
from ccdexplorer.domain.mongo import (
    MongoTypeBlockPerDay,
    MongoTypePaydaysPerformance,
    MongoTypePaydayV2,
)
from ccdexplorer.domain.node import ConcordiumNodeFromDashboard
from ccdexplorer.env import API_KEY_HEADER as API_KEY_HEADER_NAME
from fastapi.security.api_key import APIKeyHeader
from ccdexplorer.grpc_client import GRPCClient
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_AccountIndex,
    CCD_AccountPending,
    CCD_BlockItemSummary,
    CCD_IpInfo,
)
from ccdexplorer.mongodb import (
    Collections,
    CollectionsUtilities,
    MongoMotor,
    net_db,
)
from fastapi import APIRouter, Depends, HTTPException, Request, Security
from fastapi.responses import JSONResponse, StreamingResponse
from grpc._channel import _InactiveRpcError

router = APIRouter(tags=["Accounts"], prefix="/v2")
API_KEY_HEADER = APIKeyHeader(name=API_KEY_HEADER_NAME)
apply_docstring_router_wrappers(router)


@router.get("/{net}/accounts/newer/than/{since_index}", response_class=JSONResponse)
async def get_last_accounts_newer_than(
    request: Request,
    net: str,
    since_index: int,
    # tx_index: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list:
    """Return accounts created after the given index threshold.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        since_index: Minimum account index to include (exclusive).
        mongomotor: Mongo client dependency used to read ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Up to 100 account records ordered by index descending.

    Raises:
        HTTPException: If the network is unsupported or MongoDB query fails.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    response = await httpx_client.get(f"{request.app.api_url}/v2/{net}/misc/identity-providers")
    identity_providers = {}
    for id in response.json():
        id = CCD_IpInfo(**id)
        identity_providers[str(id.identity)] = {
            "ip_identity": id.identity,
            "ip_description": id.description.name,
        }

    async def process_account(x: dict) -> dict:
        # get_account_info is a blocking grpc call; run off the event loop so
        # up to 100 accounts can be resolved concurrently instead of serially.
        account_info = await asyncio.to_thread(
            grpcclient.get_account_info,
            "last_final",
            account_index=x["account_index"],
            net=NET(net),
        )
        response = await httpx_client.get(
            f"{request.app.api_url}/v2/{net}/account/{account_info.address}/deployed"
        )
        response.raise_for_status()
        deployment_tx = CCD_BlockItemSummary(**response.json())
        if account_info.stake:
            if account_info.stake.delegator:
                staking = "Delegator"
            elif account_info.stake.baker:
                staking = "Validator"
            else:
                staking = None
        else:
            staking = None
        return {
            "address": account_info.address,
            "account_index": account_info.index,
            "available_balance": account_info.available_balance,
            "sequence_number": account_info.sequence_number,
            "staking": staking,
            "identity": identity_providers[
                str(Identity(account_info).credentials[0]["ip_identity"])
            ]["ip_description"],
            "deployment_tx_slot_time": deployment_tx.block_info.slot_time,
        }

    try:
        accounts = await await_await(
            db_to_use,
            Collections.stable_address_info,
            [
                {"$match": {"account_index": {"$gt": since_index}}},
                {"$sort": {"account_index": -1}},
                {"$limit": 100},
            ],
        )
        rr = await asyncio.gather(*(process_account(x) for x in accounts))
        return list(rr) or []

    except Exception as error:
        raise failure(500, f"Error retrieving accounts on {net} newer than {since_index}.", error)


@router.get("/{net}/accounts/info/count", response_class=JSONResponse)
async def get_accounts_count_estimate(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> int:
    """Return the approximate number of accounts maintained on the network.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to read ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Estimated document count derived from the highest account index plus one.

    Raises:
        HTTPException: If the network is unsupported or the query fails.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    error_message = None
    try:
        result = await await_await(
            db_to_use,
            Collections.stable_address_info,
            [
                {"$sort": {"account_index": -1}},
            ],
            1,
        )
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return int(result[0]["account_index"]) + 1
    else:
        raise failure(404, f"Error retrieving accounts count on {net}.", error_message)


@router.post("/{net}/accounts/get-indexes", response_class=JSONResponse)
async def get_account_indexes(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Resolve canonical account ids to their on-chain account indexes.

    Args:
        request: FastAPI request containing a JSON array of ids.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to read ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Mapping from canonical account id to index.

    Raises:
        HTTPException: If the network is unsupported or the query fails.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    body = await request.body()
    if body and body != b"{}":
        account_ids = json.loads(body.decode("utf-8"))

    else:
        account_ids = []
    db_to_use = net_db(mongomotor, net)
    error_message = None
    try:
        result = await await_await(
            db_to_use,
            Collections.stable_address_info,
            [{"$match": {"_id": {"$in": account_ids}}}],
        )
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return {x["_id"]: x["account_index"] for x in result}
    else:
        raise failure(404, f"Error retrieving accounts list on {net}.", error_message)


#: How many accounts go out per chunk. Large enough that the per-chunk
#: overhead is noise, small enough that the api never holds the whole map:
#: mainnet is 105,000 accounts and 6.6MB assembled, per caller.
ADDRESS_MAP_CHUNK = 2_000


def address_map_row(doc: dict) -> list:
    """One account, as [address, index].

    The key the caller builds its map on is account_address[:29], which is
    exactly what _id is -- AccountInfoStable.to_collection sets it that way
    -- so sending the key as well would be three megabytes of data the
    caller can slice off the address it already has.
    """
    return [doc["account_address"], doc["account_index"]]


async def address_map_chunks(docs) -> AsyncIterator[str]:
    """The rows as one json array, a batch of them at a time.

    Hand-assembled rather than handed to a json encoder whole, because the
    whole point is not to hold every account at once. The array stays valid
    json: the separator goes before each row except the first, so an empty
    collection -- a fresh devnet -- is "[]" and not a truncated "[".

    Async because the only real caller is a motor cursor. Written once and
    used by the route directly: a sync twin for the tests to check would be
    a second implementation, and the one that ships would be the untested
    one.
    """
    yield "["
    batch: list[str] = []
    first = True
    async for doc in docs:
        batch.append(("" if first else ",") + json.dumps(address_map_row(doc)))
        first = False
        if len(batch) >= ADDRESS_MAP_CHUNK:
            yield "".join(batch)
            batch = []
    if batch:
        yield "".join(batch)
    yield "]"


@router.get("/{net}/accounts/address-index-map", response_class=StreamingResponse)
async def get_address_index_map(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
):
    """Every account's address and index, as [[address, index], ...].

    For a caller that wants the whole map rather than a lookup: the site
    holds it in memory to turn an address into an index without a round trip
    per link it renders. get-indexes above answers for a known list, which
    is the wrong shape when the list is every account there is.

    Streamed, because mainnet is 105,000 accounts and 6.6MB assembled.

    Args:
        request: FastAPI request.
        net: Network identifier, must be ``mainnet``, ``testnet`` or ``devnet``.
        mongomotor: Mongo client dependency used to read ``stable_address_info``.
        api_key: API key extracted from the request headers.

    Returns:
        A json array of [address, index] pairs, streamed.

    Raises:
        HTTPException: If the network is unsupported.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    cursor = db_to_use[Collections.stable_address_info].find(
        {}, {"_id": 0, "account_address": 1, "account_index": 1}
    )
    return StreamingResponse(address_map_chunks(cursor), media_type="application/json")


@router.get("/{net}/accounts/search/{value}", response_class=JSONResponse)
async def search_accounts(
    request: Request,
    net: str,
    value: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> list[dict]:
    """Return account documents for a provided list of canonical ids.

    Args:
        request: FastAPI request containing a JSON array of ids.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to query ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Matching account documents.

    Raises:
        HTTPException: If the network is unsupported or the query fails.
    """
    """Perform a case-insensitive search of accounts by hash, alias, or index.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        value: Partial string to match.
        mongomotor: Mongo client dependency used to read ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Account records that satisfy the regex search.

    Raises:
        HTTPException: If the network is unsupported.
    """
    search_str = str(value)
    regex = search_pattern(search_str)
    regex_canonical = search_pattern(search_str[:29])
    db_to_use = net_db(mongomotor, net)

    pipeline = [
        {"$addFields": {"account_index_str": {"$toString": "$account_index"}}},
        {
            "$match": {
                "$or": [
                    {"_id": {"$regex": regex_canonical}},
                    {"account_address": {"$regex": regex}},
                    {"account_index_str": {"$regex": regex}},
                ]
            }
        },
        {"$limit": SEARCH_LIMIT},
    ]
    result = await await_await(
        db_to_use, Collections.stable_address_info, pipeline, maxTimeMS=SEARCH_MAX_TIME_MS
    )
    return result


@router.post("/{net}/accounts/get-addresses", response_class=JSONResponse)
async def get_account_addresses(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Resolve account indexes to canonical account addresses.

    Args:
        request: FastAPI request containing a JSON array of indexes.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to read ``all_account_addresses``.
        api_key: API key extracted from the request headers.

    Returns:
        Mapping from account index to canonical id.

    Raises:
        HTTPException: If the network is unsupported or the lookup fails.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    body = await request.body()
    if body and body != b"{}":
        try:
            account_indexes = json.loads(body.decode("utf-8"))
        except ValueError:
            raise HTTPException(status_code=400, detail="Send a JSON list of account indexes.")
    else:
        account_indexes = []
    # Straight into $in: anything but plain indexes would be read as an operator.
    cap = request.app.REQUEST_LIMIT
    if (
        not isinstance(account_indexes, list)
        or len(account_indexes) > cap
        or not all(type(i) is int and i >= 0 for i in account_indexes)
    ):
        raise HTTPException(
            status_code=400,
            detail=f"Send a JSON list of at most {cap} account indexes.",
        )
    db_to_use = net_db(mongomotor, net)
    error_message = None
    try:
        result = await await_await(
            db_to_use,
            Collections.stable_address_info,
            [{"$match": {"account_index": {"$in": account_indexes}}}],
        )
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return {x["account_index"]: x["_id"] for x in result}
    else:
        raise failure(404, f"Error retrieving accounts list on {net}.", error_message)


@router.get("/{net}/accounts/current-payday/info", response_class=JSONResponse)
async def get_current_payday_info(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> list[dict]:
    """Return summary information for the current payday window.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to query payday collections.
        api_key: API key extracted from the request headers.

    Returns:
        List of payday info dictionaries ordered by date descending.

    Raises:
        HTTPException: If the network is unsupported.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    error_message = None
    try:
        result = (
            await db_to_use[Collections.paydays_v2_current_payday].find({}).to_list(length=None)
        )
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return result
    else:
        raise failure(404, "Error retrieving current payday info.", error_message)


@router.get("/{net}/accounts/last-payday-block/info", response_class=JSONResponse)
async def get_last_payday_info(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get the last payday block info.

    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    result = await db_to_use[Collections.paydays_v2].find_one(sort=[("date", -1)])
    if result:
        return result
    else:
        raise HTTPException(
            status_code=404,
            detail="Error retrieving last payday block info.",
        )


@router.get("/{net}/accounts/last/{count}", response_class=JSONResponse)
async def get_last_accounts(
    request: Request,
    net: str,
    count: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list[dict]:
    """
    Endpoint to get the last X accounts. Maxes out at 50.

    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    count = min(50, max(count, 1))
    error_message = None
    accounts = None
    try:
        account_indexes = [
            x["account_index"]
            for x in await db_to_use[Collections.stable_address_info]
            .find({}, {"account_index": 1, "_id": 0})
            .sort({"account_index": -1})
            .to_list(count)
        ]

        # get_account_info is a blocking grpc call; run it off the event loop
        # so all `count` accounts resolve concurrently instead of serially.
        # Previously this loop did `count` blocking grpc calls plus `count`
        # separate Mongo aggregations in sequence, which pinned an API worker
        # for ~850ms per request -- and the site polls this endpoint for
        # every net once a minute, so it was the single largest consumer of
        # API time. Same fix as get_last_accounts_newer_than (0fef2d1).
        account_infos = await asyncio.gather(
            *(
                asyncio.to_thread(
                    grpcclient.get_account_info,
                    "last_final",
                    account_index=account_index,
                    net=NET(net),
                )
                for account_index in account_indexes
            )
        )

        # one query for every creation tx rather than one per account
        creation_txs = await await_await(
            db_to_use,
            Collections.transactions,
            [
                {
                    "$match": {
                        "account_creation.address": {"$in": [ai.address for ai in account_infos]}
                    }
                },
            ],
        )
        deployment_tx_by_address: dict[str, dict] = {}
        for tx in creation_txs:
            # first match wins, matching the old per-account `result[0]`
            deployment_tx_by_address.setdefault(tx["account_creation"]["address"], tx)

        accounts = []
        for account_info in account_infos:
            deployment_tx = deployment_tx_by_address.get(account_info.address)
            accounts.append(
                {
                    "account_info": account_info,
                    "deployment_tx": (
                        CCD_BlockItemSummary(**deployment_tx) if deployment_tx else None
                    ),
                }
            )

    except Exception as error:  # noqa: F811
        print(error)
        error_message = str(error)
        accounts = None

    # this used to test the last account's deployment_tx (the loop reused
    # `result` for both the index list and the per-account tx), so a final
    # account with no creation tx 404'd an otherwise complete response
    if accounts:
        return accounts
    else:
        raise failure(404, f"Error retrieving last {count} accounts on {net}.", error_message)


@router.get(
    "/{net}/accounts/business/{skip}/{limit}/{sort_key}/{direction}", response_class=JSONResponse
)
async def get_business_accounts(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    sort_key: str,
    direction: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get the accounts registered through Global Finreg. Maxes out at 50.

    """
    if net not in ["mainnet"]:
        raise HTTPException(
            status_code=422,
            detail="This endpoint only supports mainnet.",
        )

    db_to_use = net_db(mongomotor, net)
    error = None
    if sort_key:
        sort_key = "nonce" if sort_key == "sequence_number" else sort_key
        sort_key = "account_index" if sort_key == "index" else sort_key
        # sort_key = "nonce" if sort_key == "available_balance" else sort_key
    try:
        pipeline = [{"$match": {"credentials.ip_identity": 3}}]
        if sort_key:
            pipeline.append({"$sort": {sort_key: 1 if direction == "asc" else -1}})
        pipeline.extend(
            [
                {
                    "$facet": {
                        "results": [
                            {"$skip": skip},
                            {"$limit": limit},
                        ],
                        "totalCount": [
                            {"$count": "count"},
                        ],
                    }
                },
                {"$limit": 1},
            ]
        )
        agg = await await_await(db_to_use, Collections.stable_address_info, pipeline)
        if agg:
            facet = agg[0]
            result = facet.get("results", [])
            total_rows = facet.get("totalCount", [{"count": 0}])[0]["count"]
        else:
            result = []
            total_rows = 0

    except Exception as error:  # noqa: F811
        print(error)
        result = None

    if result:
        enriched_results = []
        for account in result:
            account_info = grpcclient.get_account_info(
                "last_final", account_index=account["account_index"], net=NET(net)
            )
            enriched_results.append({"account_info": account_info})

        return {"results": enriched_results, "total_rows": total_rows}
    else:
        return {"results": [], "total_rows": 0}


@router.get("/{net}/accounts/nodes-validators", response_class=JSONResponse)
async def get_nodes_and_validators(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get nodes and validators. Note: validator information is updated once a day at the payday moment.

    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)

    all_nodes = await db_to_use[Collections.dashboard_nodes].find({}).to_list(length=None)
    all_nodes_by_node_id = {x["nodeId"]: x for x in all_nodes}

    if net == "mainnet":
        all_validators = [
            x
            for x in await db_to_use[Collections.paydays_v2_current_payday]
            .find({})
            .to_list(length=None)
        ]

        all_validators_by_validator_id = {x["baker_id"]: x for x in all_validators}

        validator_nodes_by_validator_id = {
            x["consensusBakerId"]: {
                "node": ConcordiumNodeFromDashboard(**x),
                "validator": all_validators_by_validator_id[str(x["consensusBakerId"])],
            }
            for x in all_nodes
            if x["consensusBakerId"] is not None
            if str(x["consensusBakerId"]) in all_validators_by_validator_id.keys()
        }

        validator_nodes_by_account_id = {
            all_validators_by_validator_id[str(x["consensusBakerId"])]["pool_status"]["address"]: {
                "node": ConcordiumNodeFromDashboard(**x),
                "validator": all_validators_by_validator_id[str(x["consensusBakerId"])],
            }
            for x in all_nodes
            if x["consensusBakerId"] is not None
            if str(x["consensusBakerId"]) in all_validators_by_validator_id.keys()
        }

        non_validator_nodes_by_node_id = {
            x["nodeId"]: {"node": ConcordiumNodeFromDashboard(**x), "validator": None}
            for x in all_nodes
            if x["consensusBakerId"] is None
        }

        non_reporting_validators_by_validator_id = {
            x["baker_id"]: {
                "node": None,
                "validator": all_validators_by_validator_id[str(x["baker_id"])],
            }
            for x in all_validators
            if x["baker_id"] not in validator_nodes_by_validator_id.keys()
        }

        non_reporting_validators_by_account_id = {
            all_validators_by_validator_id[x["baker_id"]]["pool_status"]["address"]: {
                "node": None,
                "validator": all_validators_by_validator_id[str(x["baker_id"])],
            }
            for x in all_validators
            if x["baker_id"] not in validator_nodes_by_validator_id.keys()
        }

    result_dict = {"all_nodes_by_node_id": all_nodes_by_node_id}
    if net == "mainnet":
        result_dict.update(
            {
                "all_validators_by_validator_id": all_validators_by_validator_id,
                "validator_nodes_by_account_id": validator_nodes_by_account_id,
                "non_validator_nodes_by_node_id": non_validator_nodes_by_node_id,
                "non_reporting_validators_by_validator_id": non_reporting_validators_by_validator_id,
                "non_reporting_validators_by_account_id": non_reporting_validators_by_account_id,
            }
        )
    return result_dict


@router.get("/{net}/accounts/validators/primed-suspended", response_class=JSONResponse)
async def get_validator_primed_suspended_information(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get validator primed suspended information.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)

    pipeline = [
        {"$match": {"action": "suspended"}},
        {
            "$group": {
                "_id": "$baker_id",
                "dates": {"$push": "$date"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "baker_id": "$_id",
                "dates": {"$sortArray": {"input": "$dates", "sortBy": -1}},
            }
        },
    ]
    suspended_validators_source = await await_await(db_to_use, Collections.validator_logs, pipeline)

    pipeline = [
        {"$match": {"action": "primed"}},
        {
            "$group": {
                "_id": "$baker_id",
                "dates": {"$push": "$date"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "baker_id": "$_id",
                "dates": {"$sortArray": {"input": "$dates", "sortBy": -1}},
            }
        },
    ]

    primed_validators_source = await await_await(db_to_use, Collections.validator_logs, pipeline)

    # get_account_info is a blocking grpc call; run it off the event loop so
    # every candidate validator resolves concurrently. This used to be a
    # serial loop with an asyncio.sleep(0.01) between calls, which averaged
    # ~2.4s per request -- the site polls this every 5 minutes per container,
    # so it was one of the largest consumers of API time.
    account_infos = await asyncio.gather(
        *(
            asyncio.to_thread(
                grpcclient.get_account_info,
                "last_final",
                account_index=v["baker_id"],
                net=NET(net),
            )
            for v in suspended_validators_source
        )
    )

    suspended_validators = []
    for v, ai in zip(suspended_validators_source, account_infos):
        if ai.stake:
            if ai.stake.baker:
                if ai.stake.baker.is_suspended:
                    suspended_validators.append(
                        {
                            "baker_id": v["baker_id"],
                            "dates": v["dates"],
                        }
                    )

    suspended_validators = sorted(suspended_validators, key=lambda x: x["baker_id"])
    suspended_validators = {v["baker_id"]: v["dates"] for v in suspended_validators}
    primed_validators = {v["baker_id"]: v["dates"] for v in primed_validators_source}
    return {
        "suspended_validators": suspended_validators,
        "primed_validators": primed_validators,
    }


@router.get("/{net}/accounts/paydays/pools/{status}", response_class=JSONResponse)
async def get_payday_pools(
    request: Request,
    net: str,
    status: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get payday pools.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    #### get dashboard nodes to get node name
    db_to_use = net_db(mongomotor, net)

    all_nodes = await await_await(db_to_use, Collections.dashboard_nodes, [])
    pools_for_status: dict[str, list] = {}
    if net == "mainnet":
        all_validators = [
            x for x in await await_await(db_to_use, Collections.paydays_v2_current_payday, [])
        ]

        all_validators_by_validator_id = {x["baker_id"]: x for x in all_validators}

        validator_nodes_by_validator_id = {
            x["consensusBakerId"]: {
                "node": ConcordiumNodeFromDashboard(**x),
                "validator": all_validators_by_validator_id[str(x["consensusBakerId"])],
            }
            for x in all_nodes
            if x["consensusBakerId"] is not None
            if str(x["consensusBakerId"]) in all_validators_by_validator_id.keys()
        }

        # get_pool_info_for_pool is a blocking grpc call; run it off the event
        # loop so every validator resolves concurrently rather than serially.
        # This loop averaged ~1s per request across several hundred
        # validators, and the site polls this endpoint for all three statuses
        # every 5 minutes per container.
        async def _pool_info(validator_id):
            try:
                return await asyncio.to_thread(
                    grpcclient.get_pool_info_for_pool, int(validator_id), "last_final"
                )
            except _InactiveRpcError:
                return None

        validator_ids = list(all_validators_by_validator_id.keys())
        pools = await asyncio.gather(*(_pool_info(vid) for vid in validator_ids))

        suspended_validators = {}
        # iterate in the original order so pools_for_status lists keep the
        # same ordering they had when this was a serial loop
        for validator_id, pool in zip(validator_ids, pools):
            if pool:
                if pool.pool_info:
                    if pool.pool_info.open_status not in pools_for_status.keys():
                        pools_for_status[pool.pool_info.open_status] = []
                    pools_for_status[pool.pool_info.open_status].append(int(validator_id))
                if pool.is_suspended:
                    suspended_validators[validator_id] = True

    last_payday = MongoTypePaydayV2(
        **await db_to_use[Collections.paydays_v2].find_one(sort=[("date", -1)])  # type: ignore
    )
    pools_for_status = pools_for_status.get(status, [])  # type: ignore

    result = await mongomotor.mainnet[Collections.paydays_v2_current_payday].find().to_list(100_000)
    last_payday_performance = {
        x["baker_id"]: MongoTypePaydaysPerformance(**x)
        for x in result
        if ((str(x["baker_id"]).isnumeric()) and (int(x["baker_id"]) in pools_for_status))
    }

    pipeline = [
        {
            "$match": {
                "validator_id": {"$exists": True},
                "days_in_average": {"$gt": 1},
                "date": last_payday.date,
                "type": "delegator",
            }
        },
    ]
    result = await await_await(mongomotor.mainnet, Collections.paydays_v2_apy, pipeline, 100_000)

    last_payday_apy_objects = {f"{x['validator_id']}-{x['days_in_average']}": x for x in result}

    dd = {}
    for baker_id in last_payday_performance.keys():
        node_name = None
        if baker_id in validator_nodes_by_validator_id:
            if "node" in validator_nodes_by_validator_id[baker_id]:
                node_name = validator_nodes_by_validator_id[baker_id].get("node").nodeName

        delegated_percentage = (
            (
                last_payday_performance[baker_id].pool_status.delegated_capital
                / last_payday_performance[baker_id].pool_status.delegated_capital_cap
            )  # type: ignore
            * 100
            if (last_payday_performance[baker_id].pool_status.delegated_capital_cap or 0) > 0
            else 0
        )

        delegated_percentage_remaining = 100 - delegated_percentage
        pie = (
            f"<style> .pie_{baker_id} {{\n"
            f"width: 20px;\nheight: 20px;\n"
            f"background-image: conic-gradient(#AE7CF7 0%, #AE7CF7 {delegated_percentage}%, #70B785 0%, #70B785 {delegated_percentage_remaining}%);\n"
            f" border-radius: 50%\n"
            f"}}\n</style>\n"
        )
        assert last_payday_performance[baker_id].pool_status.pool_info is not None
        d = {
            "baker_id": baker_id,
            "node_name": node_name,
            "is_suspended": baker_id in suspended_validators,
            "block_commission_rate": last_payday_performance[
                baker_id
            ].pool_status.pool_info.commission_rates.baking,
            "tx_commission_rate": last_payday_performance[
                baker_id
            ].pool_status.pool_info.commission_rates.transaction,
            "expectation": last_payday_performance[baker_id].expectation,
            "lottery_power": last_payday_performance[
                baker_id
            ].pool_status.current_payday_info.lottery_power,
            "url": last_payday_performance[baker_id].pool_status.pool_info.url,
            "effective_stake": last_payday_performance[
                baker_id
            ].pool_status.current_payday_info.effective_stake,
            "delegated_capital": last_payday_performance[baker_id].pool_status.delegated_capital,
            "delegated_capital_cap": last_payday_performance[
                baker_id
            ].pool_status.delegated_capital_cap,
            "baker_equity_capital": last_payday_performance[
                baker_id
            ].pool_status.current_payday_info.baker_equity_capital,
            "delegated_percentage": delegated_percentage,
            "delegated_percentage_remaining": delegated_percentage_remaining,
            "pie": pie,
            "d30": (
                last_payday_apy_objects.get(
                    f"{baker_id}-30",
                    {"apy": 0.0, "sum_of_rewards": 0, "count_of_days": 0},
                )
            ),
            "d90": (
                last_payday_apy_objects.get(
                    f"{baker_id}-90",
                    {"apy": 0.0, "sum_of_rewards": 0, "count_of_days": 0},
                )
            ),
            "d180": (
                last_payday_apy_objects.get(
                    f"{baker_id}-180",
                    {"apy": 0.0, "sum_of_rewards": 0, "count_of_days": 0},
                )
            ),
        }
        dd[baker_id] = d

    return dd


async def _rounds_per_payday(db_to_use, paydays: list[dict]) -> dict[str, dict]:
    """Chain-wide round counts for each payday, keyed by payday date.

    Each payday records its first and last block; the blocks collection carries
    the epoch and genesis index for those hashes, which is what
    paydays_v2_validators_missed is keyed on. A document there is labelled with
    the epoch it holds the rounds of, so a payday spanning E1..E2 is covered by
    exactly those labels.

    Every round produces a block unless its leader missed it, so the missed
    count returned here is also the difference between a payday's round count
    and its block count -- which is what makes it meaningful next to the block
    count the paydays table already shows.

    `epochs_covered` is reported alongside so a caller can tell a real zero from
    a payday the job has not finished recording.
    """
    boundary_hashes = [
        h
        for payday in paydays
        for h in (payday.get("hash_for_first_block"), payday.get("hash_for_last_block"))
        if h
    ]
    if not boundary_hashes:
        return {}

    blocks = await (
        db_to_use[Collections.blocks]
        .find({"_id": {"$in": boundary_hashes}}, {"epoch": 1, "genesis_index": 1})
        .to_list(length=None)
    )
    block_by_hash = {b["_id"]: b for b in blocks}

    ranges: dict[str, tuple[int, int, int]] = {}
    for payday in paydays:
        first = block_by_hash.get(payday.get("hash_for_first_block"))
        last = block_by_hash.get(payday.get("hash_for_last_block"))
        if first and last:
            ranges[payday["date"]] = (first["genesis_index"], first["epoch"], last["epoch"])

    if not ranges:
        return {}

    spans: dict[int, list[int]] = {}
    for genesis, low, high in ranges.values():
        span = spans.setdefault(genesis, [low, high])
        span[0], span[1] = min(span[0], low), max(span[1], high)

    by_epoch: dict[tuple[int, int], tuple[int, int]] = {}
    for genesis, (low, high) in spans.items():
        documents = await (
            db_to_use[Collections.paydays_v2_validators_missed]
            .find(
                {"genesis_index": genesis, "epoch": {"$gte": low, "$lte": high}},
                {"epoch": 1, "rounds_total": 1, "rounds_missed_total": 1},
            )
            .to_list(length=None)
        )
        for document in documents:
            by_epoch[(genesis, document["epoch"])] = (
                document.get("rounds_total", 0),
                document.get("rounds_missed_total", 0),
            )

    result = {}
    for date, (genesis, low, high) in ranges.items():
        present = [e for e in range(low, high + 1) if (genesis, e) in by_epoch]
        if not present:
            continue
        result[date] = {
            "rounds_total": sum(by_epoch[(genesis, e)][0] for e in present),
            "rounds_missed_total": sum(by_epoch[(genesis, e)][1] for e in present),
            "epochs_covered": len(present),
            "epochs_expected": high - low + 1,
        }
    return result


async def _current_payday_row(db_to_use) -> dict | None:
    """The payday now in progress, shaped like a completed one.

    paydays_v2 only gains a document once a payday closes, so the running one
    is invisible to the table. It can be reconstructed though: it starts at the
    block after the last recorded payday ended and runs to the chain head, and
    those two hashes are all _rounds_per_payday needs to count missed rounds
    over the same epochs.

    Block count is exact. Missed rounds are only as fresh as the hourly job
    that records epochs, so `epochs_covered` will normally trail
    `epochs_expected` by one -- which is the signal the table already uses to
    mark a figure as a floor rather than a total.
    """
    last = await db_to_use[Collections.paydays_v2].find_one(sort=[("date", -1)])
    if not last or not last.get("height_for_last_block"):
        return None

    first_height = last["height_for_last_block"] + 1
    first_block = await db_to_use[Collections.blocks].find_one({"height": first_height})
    head = await db_to_use[Collections.blocks].find_one(sort=[("height", -1)])
    if not first_block or not head or head.get("height", 0) < first_height:
        return None

    return {
        "date": "current",
        "is_current": True,
        "height_for_first_block": first_height,
        "height_for_last_block": head["height"],
        "hash_for_first_block": first_block["_id"],
        "hash_for_last_block": head["_id"],
        # No payday block exists yet, so this is "as of", not "closed at".
        "payday_block_slot_time": head.get("slot_time"),
    }


@router.get(
    "/{net}/accounts/paydays/{skip}/{limit}",
    response_class=JSONResponse,
)
async def get_paydays(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get paydays.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    if skip < 0:
        raise HTTPException(
            status_code=400,
            detail="Don't be silly. Skip must be greater than or equal to zero.",
        )

    if limit > request.app.REQUEST_LIMIT:
        raise HTTPException(
            status_code=400,
            detail="Limit must be less than or equal to 100.",
        )

    db_to_use = net_db(mongomotor, net)
    total_rows = await db_to_use[Collections.paydays_v2].count_documents({})

    # The running payday is prepended as a synthetic first row. It occupies a
    # slot in the sequence, so everything after it shifts by one -- otherwise
    # page one would be a row longer than the rest and page two would repeat
    # whatever page one pushed off the end.
    current = await _current_payday_row(db_to_use)
    if current:
        total_rows += 1

    db_skip = max(skip - 1, 0) if current else skip
    db_limit = limit - 1 if (current and skip == 0) else limit
    result = (
        await db_to_use[Collections.paydays_v2]
        .find(sort=[("date", -1)])
        .skip(db_skip)
        .limit(db_limit)
        .to_list(length=db_limit)
        if db_limit > 0
        else []
    )
    if current and skip == 0:
        result = [current] + result
    # Rounds missed chain-wide during each payday. Absent for a payday whose
    # epochs are not recorded, in which case the caller shows nothing rather
    # than a zero.
    rounds = await _rounds_per_payday(db_to_use, result)
    for payday in result:
        payday.update(rounds.get(payday["date"], {}))

    result = {
        "result": result,
        "total_rows": total_rows,
    }
    return result


@router.get(
    "/{net}/accounts/paydays/passive-delegation",
    response_class=JSONResponse,
)
async def get_payday_passive_info(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get payday passive information.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    passive_delegation_info = grpcclient.get_passive_delegation_info("last_final")
    return {"passive_delegation_info": passive_delegation_info}


@router.get(
    "/{net}/accounts/paydays/passive-delegators/{skip}/{limit}",
    response_class=JSONResponse,
)
async def get_payday_passive_delegators(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get payday passive delegators.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    if skip < 0:
        raise HTTPException(
            status_code=400,
            detail="Don't be silly. Skip must be greater than or equal to zero.",
        )

    if limit > request.app.REQUEST_LIMIT:
        raise HTTPException(
            status_code=400,
            detail="Limit must be less than or equal to 100.",
        )

    delegators_current_payday = [
        x for x in grpcclient.get_delegators_for_passive_delegation_in_reward_period("last_final")
    ]
    delegators_in_block = [
        x for x in grpcclient.get_delegators_for_passive_delegation("last_final")
    ]

    delegators_current_payday_list = set([x.account for x in delegators_current_payday])

    delegators_in_block_list = set([x.account for x in delegators_in_block])

    delegators_current_payday_dict = {x.account: x for x in delegators_current_payday}
    delegators_in_block_dict = {x.account: x for x in delegators_in_block}

    new_delegators = delegators_in_block_list - delegators_current_payday_list

    # delegators_in_block_list = list(delegators_in_block_list)
    new_delegators_dict = {x: delegators_in_block_dict[x] for x in new_delegators}

    delegators = sorted(delegators_current_payday, key=lambda x: x.stake, reverse=True)
    return {
        "delegators": delegators[skip : (skip + limit)],
        "delegators_current_payday_dict": delegators_current_payday_dict,
        "delegators_in_block_dict": delegators_in_block_dict,
        "new_delegators_dict": new_delegators_dict,
        "total_rows": len(delegators),
    }


@router.get(
    "/{net}/accounts/scheduled-release/{skip}/{limit}",
    response_class=JSONResponse,
)
async def get_paginated_scheduled_release_accounts(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get all accounts that have scheduled releases,
    with the timestamp of the first pending scheduled release
    for that account. (Note, this only identifies accounts by index,
    and only indicates the first pending release for each account.)
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    scheduled_release_accounts_org = grpcclient.get_scheduled_release_accounts(
        "last_final", NET(net)
    )
    scheduled_release_accounts = scheduled_release_accounts_org[skip : (skip + limit)]

    return_list = []
    for account_release in scheduled_release_accounts:
        account_info = grpcclient.get_account_info(
            "last_final",
            account_index=account_release.account_index,
            net=NET(net),
        )
        return_list.append(
            {
                "account_index": account_release.account_index,
                "account_amount": account_info.amount,
                "account_schedule": account_info.schedule,  # type: ignore
                # if not isinstance(x, tuple)
            }
        )

    return {
        "total_rows": len(scheduled_release_accounts_org),
        "accounts": return_list,
    }


@router.get(
    "/{net}/accounts/scheduled-release",
    response_class=JSONResponse,
)
async def get_scheduled_release_accounts(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list[CCD_AccountPending]:
    """
    Endpoint to get all accounts that have scheduled releases,
    with the timestamp of the first pending scheduled release
    for that account. (Note, this only identifies accounts by index,
    and only indicates the first pending release for each account.)

    Currently not in use.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    scheduled_release_accounts = grpcclient.get_scheduled_release_accounts("last_final", NET(net))

    return scheduled_release_accounts


@router.get(
    "/{net}/accounts/cooldown",
    response_class=JSONResponse,
)
async def get_cooldown_accounts(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list[dict]:
    """
    Endpoint to get all accounts that have stake in cooldown,
    with the timestamp of the first pending cooldown expiry for
    each account. (Note, this only identifies accounts by index,
    and only indicates the first pending cooldown for each account.)
    Prior to protocol version 7, the resulting stream will always be empty.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    cooldown_accounts = grpcclient.get_cooldown_accounts("last_final", NET(net))
    return_list = []
    for account_pending in cooldown_accounts:
        return_list.append(
            {
                "account_index": account_pending.account_index,
                "account_cooldowns": [
                    x.model_dump()
                    for x in grpcclient.get_account_info(
                        "last_final",
                        account_index=account_pending.account_index,
                        net=NET(net),
                    ).cooldowns  # type: ignore
                ],
            }
        )

    return return_list


@router.get(
    "/{net}/accounts/pre-cooldown",
    response_class=JSONResponse,
)
async def get_pre_cooldown_accounts(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list[CCD_AccountIndex]:
    """
    Endpoint to get all accounts that have stake in pre-cooldown.
    (This only identifies accounts by index.) Prior to protocol version 7,
    the resulting stream will always be empty.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    pre_cooldown_accounts = grpcclient.get_pre_cooldown_accounts("last_final", NET(net))

    return pre_cooldown_accounts


@router.get(
    "/{net}/accounts/pre-pre-cooldown",
    response_class=JSONResponse,
)
async def get_pre_pre_cooldown_accounts(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> list[CCD_AccountIndex]:
    """
    Endpoint to get all accounts that have stake in pre-pre-cooldown.
    (This only identifies accounts by index.) Prior to protocol version 7,
    the resulting stream will always be empty.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    pre_pre_cooldown_accounts = grpcclient.get_pre_pre_cooldown_accounts("last_final", NET(net))

    return pre_pre_cooldown_accounts


@router.get(
    "/{net}/accounts/paginated/skip/{skip}/limit/{limit}",
    response_class=JSONResponse,
)
async def get_paginated_accounts(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to page through the `accounts` collection using skip/limit.
    """
    # validate network
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=404,
            detail="Unsupported network. Choose 'mainnet' or 'testnet'.",
        )

    db = net_db(mongomotor, net)
    limit = min(limit, 100)
    response = await httpx_client.get(f"{request.app.api_url}/v2/{net}/misc/identity-providers")
    identity_providers = {}
    for id in response.json():
        id = CCD_IpInfo(**id)
        identity_providers[str(id.identity)] = {
            "ip_identity": id.identity,
            "ip_description": id.description.name,
        }
    try:
        # total documents for client-side page computations
        total_docs = await db[Collections.stable_address_info].estimated_document_count()

        # fetch the requested slice, sorted by height desc
        cursor = (
            db[Collections.stable_address_info]
            .find({})
            .sort("account_index", -1)
            .skip(skip)
            .limit(limit)
        )
        accounts = await cursor.to_list(length=limit)
        rr = []
        for x in accounts:
            account_info = grpcclient.get_account_info(
                "last_final", account_index=x["account_index"], net=NET(net)
            )
            response = await httpx_client.get(
                f"{request.app.api_url}/v2/{net}/account/{account_info.address}/deployed"
            )
            response.raise_for_status()
            deployment_tx = CCD_BlockItemSummary(**response.json())
            if account_info.stake:
                if account_info.stake.delegator:
                    staking = "Delegator"
                elif account_info.stake.baker:
                    staking = "Validator"
                else:
                    staking = None
            else:
                staking = None
            rr.append(
                {
                    "address": account_info.address,
                    "account_index": account_info.index,
                    "available_balance": account_info.available_balance,
                    "sequence_number": account_info.sequence_number,
                    "staking": staking,
                    # {{identity_providers[identity.credentials[0].ip_identity|string].ip_description}}
                    "identity": identity_providers[
                        str(Identity(account_info).credentials[0]["ip_identity"])
                    ]["ip_description"],
                    "deployment_tx_slot_time": deployment_tx.block_info.slot_time,
                }
            )

        return {
            "total_rows": total_docs,
            "accounts": rr,
        }
    except Exception as e:
        raise failure(500, "Error retrieving accounts.", e)


@router.get(
    "/{net}/accounts/credentials/commitment-attributes-summary",
    response_class=JSONResponse,
)
async def get_credential_commitment_attributes_summary(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get a summary of credential commitment attributes information for all accounts
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )
    db_to_use = net_db(mongomotor, net)

    pipeline = [
        {"$unwind": "$credentials"},
        {
            "$match": {
                "credentials.commitment_attributes": {
                    "$exists": True,
                    "$ne": [],
                }
            }
        },
        {"$unwind": "$credentials.commitment_attributes"},
        {
            "$group": {
                # if you want key + value:
                "_id": "$credentials.commitment_attributes.key",
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"count": -1, "_id": 1}},
    ]
    result = await await_await(db_to_use, Collections.stable_address_info, pipeline)

    raw_commit = result

    commitment_counts = [{"commitment": d["_id"], "count": d["count"]} for d in raw_commit]
    return {"commitment_attribute_counts": commitment_counts}


@router.get(
    "/{net}/accounts/credentials/ip-usage-summary",
    response_class=JSONResponse,
)
async def get_credential_ip_usage_summary(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    grpcclient: GRPCClient = Depends(get_grpcclient),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """
    Endpoint to get a summary of credential IP usage information for all accounts
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )
    db_to_use = net_db(mongomotor, net)

    pipeline = [
        # One row per credential
        {"$unwind": "$credentials"},
        {
            "$facet": {
                # 2. Counts over ip_identity (per credential)
                "ip_identity_counts": [
                    {
                        "$group": {
                            "_id": "$credentials.ip_identity",
                            "count": {"$sum": 1},
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
            }
        },
    ]
    result = await await_await(db_to_use, Collections.stable_address_info, pipeline)

    raw_ip = result[0]["ip_identity_counts"]
    ip_counts = {d["_id"]: d["count"] for d in raw_ip}
    return {"ip_identity_counts": ip_counts}


async def _get_labels_lookup(mongomotor: MongoMotor) -> dict[str, dict[str, str]]:
    """Build a canonical-address -> {label, group} lookup from labeled accounts.

    Labeled accounts only exist on mainnet and live in the utilities database. Keys
    are stored as full account addresses, so they are truncated to the 29-character
    canonical form to match the ``involved_accounts_transfer`` collection.
    """
    db_utilities = mongomotor.utilities
    result = await db_utilities[CollectionsUtilities.labeled_accounts].find({}).to_list(length=None)
    lookup: dict[str, dict[str, str]] = {}
    for r in result:
        lookup[r["_id"][:29]] = {"label": r["label"], "group": r["label_group"]}
    return lookup


@router.post("/{net}/accounts/net-transfers", response_class=JSONResponse)
async def get_net_transfers_for_accounts(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    blocks_per_day: dict[str, MongoTypeBlockPerDay] = Depends(get_blocks_per_day),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Aggregate net CCD transfers for a set of accounts over a date period.

    The request body treats the supplied accounts as a single combined set and
    reports the net CCD flow in and out of that set, with transfers between members
    of the set classified as internal. Only plain CCD transfers (the
    ``involved_accounts_transfer`` collection) are considered; rewards, fees and
    staking movements are excluded.

    Expected JSON body::

        {
            "accounts": [42, 1337, 9001],     // account indexes (integers)
            "from": "2026-03-18",             // inclusive start date (YYYY-MM-DD)
            "to": "2026-06-28",               // inclusive end date (YYYY-MM-DD)
            "group_by_counterparty": true,    // include per-counterparty breakdown
            "collapse_internal_transfers": true,
            "counterparty_labels": true,      // resolve labels for counterparties
            "min_hold_days": 14               // accepted but not yet applied
        }

    Args:
        request: FastAPI request carrying the JSON body described above.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency.
        blocks_per_day: Mapping of YYYY-MM-DD strings to that day's block range.
        api_key: API key extracted from the request headers.

    Returns:
        A dictionary with the combined net flow, counterparty grouping and top lists.

    Raises:
        HTTPException: If the network is unsupported or the body is invalid.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    body = await request.body()
    if not body or body == b"{}":
        raise HTTPException(status_code=400, detail="No request body provided.")
    try:
        body_dict = json.loads(body.decode("utf-8"))
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON body.")

    account_indexes = body_dict.get("accounts") or []
    if not account_indexes:
        raise HTTPException(status_code=400, detail="No accounts provided.")
    from_date = body_dict.get("from")
    to_date = body_dict.get("to")
    group_by_counterparty = body_dict.get("group_by_counterparty", True)
    collapse_internal_transfers = body_dict.get("collapse_internal_transfers", True)
    counterparty_labels = body_dict.get("counterparty_labels", True)
    min_hold_days = body_dict.get("min_hold_days")

    db_to_use = net_db(mongomotor, net)

    # Resolve account indexes to their canonical (29-char) addresses.
    address_docs = await await_await(
        db_to_use,
        Collections.stable_address_info,
        [{"$match": {"account_index": {"$in": account_indexes}}}],
    )
    index_to_canonical = {x["account_index"]: x["_id"][:29] for x in address_docs}
    set_canonical = set(index_to_canonical.values())
    canonical_to_index = {v: k for k, v in index_to_canonical.items()}
    if not set_canonical:
        raise HTTPException(
            status_code=404,
            detail="None of the provided account indexes could be resolved.",
        )

    # Map the from/to dates to a block-height window.
    start_block_doc = blocks_per_day.get(from_date) if from_date else None
    start_block = start_block_doc.height_for_first_block - 1 if start_block_doc else 0
    end_block_doc = blocks_per_day.get(to_date) if to_date else None
    end_block = end_block_doc.height_for_last_block if end_block_doc else 1_000_000_000

    set_list = list(set_canonical)
    pipeline = [
        {"$match": {"block_height": {"$gt": start_block, "$lte": end_block}}},
        {
            "$match": {
                "$or": [
                    {"sender_canonical": {"$in": set_list}},
                    {"receiver_canonical": {"$in": set_list}},
                ]
            }
        },
        {"$match": {"amount": {"$ne": None}}},
    ]
    txs = await await_await(db_to_use, Collections.involved_accounts_transfer, pipeline)

    labels_lookup = await _get_labels_lookup(mongomotor) if counterparty_labels else {}

    total_in = 0  # microCCD flowing into the set from outside
    total_out = 0  # microCCD flowing out of the set to outside
    internal_count = 0
    # ordered (sender, receiver) -> gross microCCD moved between members of the set
    internal_flows: dict[tuple[str, str], int] = {}
    # counterparty canonical -> aggregate flows
    counterparties: dict[str, dict] = {}

    for tx in txs:
        sender = tx.get("sender_canonical")
        receiver = tx.get("receiver_canonical")
        amount = tx.get("amount") or 0
        sender_in = sender in set_canonical
        receiver_in = receiver in set_canonical

        if sender_in and receiver_in:
            internal_flows[(sender, receiver)] = internal_flows.get((sender, receiver), 0) + amount
            internal_count += 1
            continue

        if receiver_in:
            # inflow: external counterparty (sender) sends into the set
            counterparty = sender
            total_in += amount
            direction = "inflow"
        else:
            # outflow: set sends to external counterparty (receiver)
            counterparty = receiver
            total_out += amount
            direction = "outflow"

        if counterparty is None:
            continue

        entry = counterparties.setdefault(
            counterparty,
            {"inflow": 0, "outflow": 0, "inflow_count": 0, "outflow_count": 0},
        )
        entry[direction] += amount
        entry[f"{direction}_count"] += 1

    def to_ccd(micro: int) -> float:
        return micro / 1_000_000

    # Net internal transfers per member pair so the figure is consistent with the
    # net-transfer semantics used everywhere else (opposing flows between two
    # members cancel out instead of being summed gross).
    internal_total = 0
    seen_pairs: set[tuple[str, str]] = set()
    for (sender, receiver), amount in internal_flows.items():
        if (sender, receiver) in seen_pairs:
            continue
        reverse = internal_flows.get((receiver, sender), 0)
        internal_total += abs(amount - reverse)
        seen_pairs.add((sender, receiver))
        seen_pairs.add((receiver, sender))

    # Resolve counterparty canonical addresses to their account indexes. The `_id`
    # in stable_address_info may be the full-length address, so match on its 29-char
    # canonical prefix (the same form stored in involved_accounts_transfer).
    counterparty_to_index: dict[str, int] = {}
    if counterparties:
        index_docs = await await_await(
            db_to_use,
            Collections.stable_address_info,
            [
                {"$addFields": {"_canonical29": {"$substrBytes": ["$_id", 0, 29]}}},
                {"$match": {"_canonical29": {"$in": list(counterparties.keys())}}},
                {"$project": {"_canonical29": 1, "account_index": 1}},
            ],
        )
        counterparty_to_index = {x["_canonical29"]: x["account_index"] for x in index_docs}

    # Build counterparty records with net flow and optional labels.
    counterparty_records: list[dict[str, Any]] = []
    for address, flows in counterparties.items():
        net_flow = flows["inflow"] - flows["outflow"]
        record = {
            "address_canonical": address,
            "address_index": counterparty_to_index.get(address),
            "inflow": to_ccd(flows["inflow"]),
            "outflow": to_ccd(flows["outflow"]),
            "net": to_ccd(net_flow),
            "inflow_count": flows["inflow_count"],
            "outflow_count": flows["outflow_count"],
        }
        label_info = labels_lookup.get(address) if counterparty_labels else None
        if label_info:
            record["label"] = label_info["label"]
            record["label_group"] = label_info["group"]
        counterparty_records.append(record)

    # Split into labeled clusters (grouped by label) and unlabeled wallets.
    labeled_clusters: dict[str, dict[str, Any]] = {}
    unlabeled_wallets = []
    for record in counterparty_records:
        label = record.get("label")
        if label:
            cluster = labeled_clusters.setdefault(
                label,
                {
                    "label": label,
                    "label_group": record.get("label_group"),
                    "inflow": 0.0,
                    "outflow": 0.0,
                    "net": 0.0,
                    "inflow_count": 0,
                    "outflow_count": 0,
                    "members": [],
                },
            )
            cluster["inflow"] += record["inflow"]
            cluster["outflow"] += record["outflow"]
            cluster["net"] += record["net"]
            cluster["inflow_count"] += record["inflow_count"]
            cluster["outflow_count"] += record["outflow_count"]
            cluster["members"].append(record["address_canonical"])
        else:
            unlabeled_wallets.append(record)

    labeled_clusters_list = sorted(
        labeled_clusters.values(), key=lambda c: abs(c["net"]), reverse=True
    )
    unlabeled_wallets = sorted(unlabeled_wallets, key=lambda r: abs(r["net"]), reverse=True)

    # Top inflow sources and outflow destinations across all counterparties.
    top_inflow_sources = sorted(
        [r for r in counterparty_records if r["inflow"] > 0],
        key=lambda r: r["inflow"],
        reverse=True,
    )[:10]
    top_outflow_destinations = sorted(
        [r for r in counterparty_records if r["outflow"] > 0],
        key=lambda r: r["outflow"],
        reverse=True,
    )[:10]

    response: dict = {
        "net": {
            "total_in": to_ccd(total_in),
            "total_out": to_ccd(total_out),
            "net_transfer": to_ccd(total_in - total_out),
            "balance_change_over_period": to_ccd(total_in - total_out),
        },
        "internal_transfers": {
            "total": to_ccd(internal_total),
            "count": internal_count,
            "collapsed": bool(collapse_internal_transfers),
        },
        "top_inflow_sources": top_inflow_sources,
        "top_outflow_destinations": top_outflow_destinations,
        "meta": {
            "net": net,
            "from": from_date,
            "to": to_date,
            "start_block_exclusive": start_block,
            "end_block_inclusive": end_block,
            "requested_accounts": account_indexes,
            "resolved_accounts": canonical_to_index,
            "transfer_count": len(txs),
            # "min_hold_days": min_hold_days,  # accepted, not yet applied
            "counterparty_labels": bool(counterparty_labels),
        },
    }

    if group_by_counterparty:
        response["counterparties"] = {
            "labeled_clusters": labeled_clusters_list,
            "unlabeled_wallets": unlabeled_wallets,
            # "staking_delegation": [],  # not covered by CCD transfer scope
        }

    return response
