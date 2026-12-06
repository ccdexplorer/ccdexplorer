"""FastAPI routes serving transaction-oriented data for version 2 of the API."""

# pyright: reportOptionalMemberAccess=false
# pyright: reportOptionalSubscript=false
# pyright: reportAttributeAccessIssue=false
# pyright: reportAssignmentType=false
# pyright: reportPossiblyUnboundVariable=false
# pyright: reportArgumentType=false
from fastapi import APIRouter, Request, Depends, HTTPException, Security
from ccdexplorer.env import API_KEY_HEADER as API_KEY_HEADER_NAME
from ccdexplorer.domain.mongo import MongoTypeBlockPerDay
from fastapi.security.api_key import APIKeyHeader
from fastapi.responses import JSONResponse
from ccdexplorer.mongodb import (
    MongoMotor,
    Collections,
    net_db,
)
from typing import Optional
from pydantic import BaseModel
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_BlockItemSummary,
)
import json
from ccdexplorer.ccdexplorer_api.app.state_getters import (
    get_mongo_motor,
    get_blocks_per_day,
    get_memos,
)
from ccdexplorer.ccdexplorer_api.app.utils import (
    check_page_bounds,
    failure,
    await_await,
    tx_type_translation,
    TypeContents,
    apply_docstring_router_wrappers,
)
from collections import defaultdict

# bump

router = APIRouter(tags=["Transactions"], prefix="/v2")
API_KEY_HEADER = APIKeyHeader(name=API_KEY_HEADER_NAME)
apply_docstring_router_wrappers(router)


# def tx_type_translator(tx_type_contents: str, request_type: str) -> str | None:
#     """Look up the canonical transaction type name for a given contents label."""
#     result: TypeContents | None = tx_type_translation.get(tx_type_contents)
#     if result:
#         result.category.value
#     else:
#         return None


def reverse_tx_type_translation(tx_type_translation: dict) -> dict:
    """Group transaction type names by their category to simplify filtering."""
    category_to_types = defaultdict(list)

    for tx_type, contents in tx_type_translation.items():
        category_to_types[contents.category.value].append(tx_type)

    return dict(category_to_types)


reversed_type_contents_dict = reverse_tx_type_translation(tx_type_translation)


@router.get("/{net}/transaction_types/{collection}", response_class=JSONResponse)
async def get_transaction_types(
    request: Request,
    net: str,
    collection: str,  # either all or sponsored
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> list:
    """Return the list of tracked transaction types and counts.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        collection: str, either all or sponsored
        mongomotor: Mongo client dependency used to query the ``tx_types_count`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        All transaction type records stored in MongoDB.

    Raises:
        HTTPException: If the network is unsupported or the types cannot be retrieved.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    collection_to_get = "$counts" if collection != "sponsored" else "$sponsored_counts"
    pipeline = [
        # Turn {"counts": {"a": 2, "b": 5}} into [{"k":"a","v":2},{"k":"b","v":5}]
        {"$project": {"_id": 0, "counts_kv": {"$objectToArray": collection_to_get}}},
        # One document per tx_type per hour
        {"$unwind": "$counts_kv"},
        # Sum across all hour/day docs
        {"$group": {"_id": "$counts_kv.k", "count": {"$sum": "$counts_kv.v"}}},
        # Optional: stable ordering like your old find() output usually had
        {"$sort": {"_id": 1}},
    ]
    try:
        return await await_await(db_to_use, Collections.tx_types_count, pipeline)

    except Exception as error:
        raise failure(404, f"Error retrieving transaction types on {net}.", error)


@router.get("/{net}/transactions/last/{count}", response_class=JSONResponse)
async def get_last_transactions(
    request: Request,
    net: str,
    count: int,
    skip: int | None = None,
    filter: str | None = None,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> list[dict]:
    """List the latest transactions, optionally filtered by type category.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        count: Maximum number of transactions to return (clamped to 50).
        skip: Number of items to skip from the newest set.
        filter: Optional category key from ``tx_type_translation`` to restrict the result.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        A list of serialized ``CCD_BlockItemSummary`` records ordered from newest to oldest.

    Raises:
        HTTPException: If the network is unsupported, the filter is invalid, or the query fails.
    """
    check_page_bounds(request, count, skip)
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    count = min(50, max(count, 1))
    error = None

    if filter:
        filter = reversed_type_contents_dict.get(filter, None)
        if not filter:
            raise HTTPException(
                status_code=422,
                detail="Invalid filter provided. Please use one of the following: "
                + ", ".join(reversed_type_contents_dict.keys()),
            )
        filter_dict = {"type.contents": {"$in": filter}}
    else:
        filter_dict = {}
    try:
        pipeline = [
            {"$match": filter_dict} if filter_dict else {"$match": {}},
            {"$sort": {"block_info.height": -1}},
            {"$skip": skip} if skip else {"$skip": 0},
            {"$limit": count},
        ]

        result = await await_await(db_to_use, Collections.transactions, pipeline)

    except Exception as error:
        print(error)
        result = None

    if result:
        last_txs = [CCD_BlockItemSummary(**x).model_dump(exclude_none=True) for x in result]
        return last_txs
    else:
        return []


@router.get("/{net}/transactions/newer/than/{since}", response_class=JSONResponse)
async def get_last_transactions_newer_than(
    request: Request,
    net: str,
    since: int,
    # tx_index: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> list[CCD_BlockItemSummary]:
    """Fetch transactions created after a particular block height.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        since: Minimum block height (exclusive) for the query.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        Transaction summaries newer than the provided block height.

    Raises:
        HTTPException: If the network is unsupported or the database query fails.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    try:
        result = (
            await db_to_use[Collections.transactions]
            .find({"block_info.height": {"$gt": since}})
            .sort({"block_info.height": -1, "index": -1})
            .to_list(length=1000)
        )
        return result
    except Exception as error:
        raise failure(500, f"Error retrieving transactions on {net} newer than {since}.", error)


@router.get("/{net}/transactions/{count}/{skip}/{filter}", response_class=JSONResponse)
@router.get(
    "/{net}/transactions/{count}/{skip}/{filter}/{collection}",
    response_class=JSONResponse,
    operation_id="get_transactions_with_filter_for_collection",
)
async def get_transactions_with_filter(
    request: Request,
    net: str,
    count: int,
    skip: int | None = None,
    filter: str | None = None,
    collection: str | None = None,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Provide paginated transactions plus the total for an optional filter.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        count: Maximum number of transactions to return (capped at 500).
        skip: Starting offset inside the sorted list.
        filter: Optional category key from ``tx_type_translation`` to restrict the query.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        A dictionary containing the serialized transactions plus the total count for the filter.

    Raises:
        HTTPException: If the network is unsupported or the database query fails.
    """
    check_page_bounds(request, count, skip)
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    count = min(500, max(count, 1))

    total_for_type = 0
    if filter:
        filter_dict = {"type.contents": filter}
        pipeline_total = [
            {"$match": {f"counts.{filter}": {"$exists": True}}},
            {"$group": {"_id": None, "count": {"$sum": f"$counts.{filter}"}}},
            {"$project": {"_id": 0, "count": 1}},
        ]
        agg = await await_await(db_to_use, Collections.tx_types_count, pipeline_total, 1)
        total_for_type = agg[0]["count"] if agg else 0
    else:
        filter_dict = {}

    sponsored_match = None
    if collection == "sponsored":
        sponsored_match = {"$match": {"account_transaction.sponsor": {"$exists": True}}}
    try:
        pipeline = [{"$match": filter_dict} if filter_dict else {"$match": {}}]

        if sponsored_match:
            pipeline.extend([sponsored_match])

        pipeline.extend(
            [
                {"$sort": {"block_info.height": -1}},
                {"$skip": skip} if skip else {"$skip": 0},
                {"$limit": count},
            ]
        )

        result = await await_await(db_to_use, Collections.transactions, pipeline)

        return {
            "transactions": [
                CCD_BlockItemSummary(**x).model_dump(exclude_none=True) for x in result
            ],
            "total_for_type": total_for_type,
            "tx_type": filter,
        }
    except Exception as error:
        raise failure(404, f"Error retrieving last {count} transactions on {net}.", error)


class SortItem(BaseModel):
    field: str
    dir: str


class FilterItem(BaseModel):
    field: str
    type: str
    value: str | bool


class TabulatorRequest(BaseModel):
    filter: Optional[list[FilterItem]] = []


def filter_values(filters: list[FilterItem]) -> tuple[str, bool]:
    """(transaction type, only sponsored) out of whatever filters were sent.

    A filter that was not given is a filter that is off. The route used to
    index the filters by name, so a body that named only one of them -- or
    none, which the model allows -- raised KeyError before any query ran
    (Sentry API-CCDEXPLORER-IO-AR). "no_tx" is what an empty type has always
    meant; sponsored is on only for a real boolean true, as before.
    """
    by_field = {x.field: x.value for x in filters}
    tx_type = by_field.get("type") or "no_tx"
    return tx_type, by_field.get("sponsored") is True


@router.post("/{net}/transactions/{count}/{skip}", response_class=JSONResponse)
async def post_transactions_with_filter(
    request: Request,
    net: str,
    count: int,
    skip: int,
    body: TabulatorRequest,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Provide paginated transactions plus the total for an optional filter.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        count: Maximum number of transactions to return (capped at 500).
        skip: Starting offset inside the sorted list.
        filter: Optional category key from ``tx_type_translation`` to restrict the query.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        A dictionary containing the serialized transactions plus the total count for the filter.

    Raises:
        HTTPException: If the network is unsupported or the database query fails.
    """
    check_page_bounds(request, count, skip)
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    count = min(500, max(count, 1))
    filters = body.filter or []
    type_filter = any([x.field == "type" for x in filters])
    total_for_type = 0
    tx_type, filter_on_sponsored = filter_values(filters)
    if type_filter:
        filter_dict = {"type.contents": tx_type}
        pipeline_total = [
            {
                "$match": {
                    f"{'sponsored_' if filter_on_sponsored else ''}counts.{tx_type}": {
                        "$exists": True
                    }
                }
            },
            {
                "$group": {
                    "_id": None,
                    "count": {
                        "$sum": f"${'sponsored_' if filter_on_sponsored else ''}counts.{tx_type}"
                    },
                }
            },
            {"$project": {"_id": 0, "count": 1}},
        ]
        agg = await await_await(db_to_use, Collections.tx_types_count, pipeline_total, 1)
        total_for_type = agg[0]["count"] if agg else 0
    else:
        filter_dict = {}

    sponsored_match = None
    if filter_on_sponsored:
        sponsored_match = {"$match": {"account_transaction.sponsor": {"$exists": True}}}
    try:
        pipeline = [{"$match": filter_dict} if filter_dict else {"$match": {}}]

        if sponsored_match:
            pipeline.extend([sponsored_match])

        pipeline.extend(
            [
                {"$sort": {"block_info.height": -1}},
                {"$skip": skip} if skip else {"$skip": 0},
                {"$limit": count},
            ]
        )

        result = await await_await(db_to_use, Collections.transactions, pipeline)

        return {
            "transactions": [
                CCD_BlockItemSummary(**x).model_dump(exclude_none=True) for x in result
            ],
            "total_for_type": total_for_type,
            "tx_type": tx_type,
        }
    except Exception as error:
        raise failure(404, f"Error retrieving last {count} transactions on {net}.", error)


@router.get("/{net}/transactions/info/tps", response_class=JSONResponse)
async def get_transactions_tps(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
) -> dict:
    """Return the latest transactions-per-second statistics for mainnet.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, only ``mainnet`` is supported for this endpoint.
        mongomotor: Mongo client dependency used to reach the ``pre_render`` collection.

    Returns:
        A dictionary containing the TPS table as pre-rendered for dashboards.

    Raises:
        HTTPException: If the network is unsupported, not mainnet, or the data cannot be retrieved.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    if net != "mainnet":
        raise HTTPException(
            status_code=404,
            detail="Transactions TPS information only available for mainnet.",
        )

    db_to_use = mongomotor.mainnet
    error_message = None
    try:
        result = await db_to_use[Collections.pre_render].find_one({"_id": "tps_table"})
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return result
    else:
        raise failure(404, "Error retrieving last transactions tps.", error_message)


@router.get("/{net}/transactions/info/count", response_class=JSONResponse)
async def get_transactions_count_estimate(
    request: Request,
    net: str,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
) -> int:
    """Return the estimated number of transactions stored in MongoDB.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.

    Returns:
        The estimated document count of the ``transactions`` collection.

    Raises:
        HTTPException: If the network is unsupported or the estimate cannot be computed.
    """
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    error_message = None
    try:
        result = await db_to_use[Collections.transactions].estimated_document_count()
    except Exception as error:
        print(error)
        error_message = str(error)
        result = None

    if result:
        return result
    else:
        raise failure(404, f"Error retrieving transactions count on {net}.", error_message)


### search


@router.post("/{net}/transactions/search/data/{skip}/{limit}", response_class=JSONResponse)
async def get_transactions_from_data_registered(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Search transactions by the exact ``data_registered`` payload.

    Args:
        request: FastAPI request used to read the JSON body containing ``hex``.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        skip: Number of records to skip from the newest matching result.
        limit: Maximum number of matches to return (capped at 50).
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        Matching transactions serialized as ``CCD_BlockItemSummary`` dictionaries.

    Raises:
        HTTPException: If the network is unsupported, the request body is missing, or the query fails.
    """
    check_page_bounds(request, limit, skip)
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    limit = min(50, max(limit, 1))
    error = None
    body = await request.body()
    if body:
        hex_dict = json.loads(body.decode("utf-8"))
        hex = hex_dict.get("hex")
    else:
        error = "No data registered search term provided."
    if error:
        raise HTTPException(
            status_code=400,
            detail=error,
        )

    pipeline = [
        {"$match": {"account_transaction.effects.data_registered": hex}},
        {"$sort": {"block_info.height": -1}},
        {
            "$facet": {
                "data": [
                    {"$skip": skip if skip else 0},
                    {"$limit": limit},
                ],
                "total": [{"$count": "count"}],
            }
        },
        {"$addFields": {"total": {"$ifNull": [{"$arrayElemAt": ["$total.count", 0]}, 0]}}},
    ]

    result = await await_await(db_to_use, Collections.transactions, pipeline, limit)

    if result:
        txs = [CCD_BlockItemSummary(**x).model_dump(exclude_none=True) for x in result[0]["data"]]
        return {"transactions": txs, "total": result[0]["total"]}
    else:
        return {}


async def get_tx_ids_for_memo(memo_to_search: str, memos: dict):
    """Return transaction hashes whose memo contains the provided substring."""
    keys_with_sub_string = []
    for x in memos.keys():
        memo = x
        try:
            if memo_to_search in memo:
                keys_with_sub_string.append(memo)
        except Exception as e:
            print(e)
            pass

    hashes_with_sub_string = [memos[x] for x in keys_with_sub_string]

    list_of_tx_hashes_with_memo_predicate = [
        item for sublist in hashes_with_sub_string for item in sublist
    ]
    return list_of_tx_hashes_with_memo_predicate


@router.post("/{net}/transactions/search/transfers/{skip}/{limit}", response_class=JSONResponse)
async def get_transactions_from_transfers(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    memos: dict[str, list] = Depends(get_memos),
    blocks_per_day: dict[str, MongoTypeBlockPerDay] = Depends(get_blocks_per_day),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Search large account transfers with optional memo and date filters.

    Args:
        request: FastAPI request used to read search criteria such as ranges and memo.
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        skip: Number of transfer records to skip after sorting.
        limit: Maximum number of events to return (capped at 500).
        mongomotor: Mongo client dependency used to reach transfer collections.
        memos: In-memory memo index injected via dependency.
        blocks_per_day: Mapping of YYYY-MM-DD strings to the block range for that day.
        api_key: API key extracted from the incoming request headers.

    Returns:
        A dictionary containing the filtered transactions plus the total number of matches.

    Raises:
        HTTPException: If validation fails, the network is unsupported, or the query errors.
    """
    check_page_bounds(request, limit, skip)
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=422,
            detail="Don't be silly. We only support mainnet, testnet, and devnet.",
        )

    db_to_use = net_db(mongomotor, net)
    limit = min(500, max(limit, 1))
    error = None
    body = await request.body()
    if body and body != b"{}":
        body_dict = json.loads(body.decode("utf-8"))
        gte = int(body_dict.get("gte"))
        lte = int(body_dict.get("lte"))
        start_date = body_dict.get("start_date")
        end_date = body_dict.get("end_date")
        memo = body_dict.get("memo")
        sort_key = "amount_ccd" if body_dict.get("sort")[0]["field"] == "amount" else "block_height"
        sort_direction = -1 if body_dict.get("sort")[0]["dir"] == "desc" else 1

    else:
        error = "No transfers info provided."
    if error:
        raise HTTPException(
            status_code=400,
            detail=error,
        )

    if memo:
        list_of_tx_hashes_with_memo_predicate = await get_tx_ids_for_memo(memo, memos)
    else:
        list_of_tx_hashes_with_memo_predicate = []

    start_block = blocks_per_day.get(start_date)
    if start_block:
        start_block = start_block.height_for_first_block
    else:
        start_block = 0

    end_block = blocks_per_day.get(end_date)
    if end_block:
        end_block = end_block.height_for_last_block
    else:
        end_block = 1_000_000_000
    pipeline = [
        {"$set": {"amount_ccd": {"$divide": ["$amount", 1000000]}}},
        {"$match": {"amount_ccd": {"$gte": gte}}},
        {"$match": {"amount_ccd": {"$lte": lte}}},
    ]

    if memo:
        pipeline.extend([{"$match": {"_id": {"$in": list_of_tx_hashes_with_memo_predicate}}}])

    pipeline.append({"$match": {"block_height": {"$gt": start_block, "$lte": end_block}}})
    # ────── INSERT TOTAL COUNT HERE ──────
    # Clone the pipeline (so we don’t ruin the one we’ll paginate)
    count_pipeline = pipeline.copy()
    # Count how many docs match all those criteria
    count_pipeline.append({"$count": "total"})

    count_result = await await_await(
        db_to_use, Collections.involved_accounts_transfer, count_pipeline, 1
    )

    total_txs = count_result[0]["total"] if count_result else 0
    # ─────────────────────────────────────
    pipeline.extend(
        [
            {"$sort": {sort_key: sort_direction}},
            {"$skip": skip} if skip else {"$skip": 0},
            {"$project": {"_id": 1}},
        ]
    )

    result = await await_await(db_to_use, Collections.involved_accounts_transfer, pipeline, limit)

    if result:
        sort_key = (
            "amount_ccd" if body_dict.get("sort")[0]["field"] == "amount" else "block_info.height"
        )
        # get the transactions from the ids
        ids = [x["_id"] for x in result]
        pipeline = [
            {"$match": {"_id": {"$in": ids}}},
            {
                "$set": {
                    "amount_ccd": {
                        "$cond": {
                            "if": {
                                "$isArray": "$account_transaction.effects.transferred_with_schedule.amount"
                            },
                            "then": {
                                "$sum": {
                                    "$map": {
                                        "input": "$account_transaction.effects.transferred_with_schedule.amount",
                                        "as": "event",
                                        "in": {"$divide": ["$$event.amount", 1000000]},
                                    }
                                }
                            },
                            "else": {
                                "$divide": [
                                    "$account_transaction.effects.account_transfer.amount",
                                    1000000,
                                ]
                            },
                        }
                    }
                }
            },
            {"$sort": {sort_key: sort_direction}},
        ]
        result = await await_await(db_to_use, Collections.transactions, pipeline)
        txs = [
            CCD_BlockItemSummary(**x).model_dump(exclude_none=True)
            for x in result  # [0]["data"]
        ]
        return {"transactions": txs, "total_txs": total_txs}
    else:
        return {"transactions": [], "total_txs": 0}


@router.get(
    "/{net}/transactions/paginated/skip/{skip}/limit/{limit}",
    response_class=JSONResponse,
)
async def get_paginated_transactions(
    request: Request,
    net: str,
    skip: int,
    limit: int,
    mongomotor: MongoMotor = Depends(get_mongo_motor),
    api_key: str = Security(API_KEY_HEADER),
) -> dict:
    """Page through the entire ``transactions`` collection using skip/limit pagination.

    Args:
        request: FastAPI request context (unused but required).
        net: Network identifier, must be ``mainnet`` or ``testnet``.
        skip: Number of documents to skip before returning data.
        limit: Maximum number of documents to retrieve.
        mongomotor: Mongo client dependency used to reach the ``transactions`` collection.
        api_key: API key extracted from the incoming request headers.

    Returns:
        A dictionary containing the estimated total row count and the requested slice of transactions.

    Raises:
        HTTPException: If the network is unsupported or the query fails.
    """
    check_page_bounds(request, limit, skip)
    # validate network
    if net not in ["mainnet", "testnet", "devnet"]:
        raise HTTPException(
            status_code=404,
            detail="Unsupported network. Choose 'mainnet' or 'testnet'.",
        )

    db = net_db(mongomotor, net)

    try:
        # total documents for client-side page computations
        total_docs = await db[Collections.transactions].estimated_document_count()

        # fetch the requested slice, sorted by height desc
        cursor = (
            db[Collections.transactions]
            .find({})
            .sort("block_info.height", -1)
            .skip(skip)
            .limit(limit)
        )
        transactions = await cursor.to_list(length=limit)

    except Exception as e:
        # log e if you like, then:
        raise failure(500, "Error retrieving transactions.", e)

    return {
        "total_rows": total_docs,
        "transactions": transactions,
    }
