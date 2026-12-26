# pyright: reportOptionalMemberAccess=false
# pyright: reportOptionalSubscript=false
# pyright: reportAttributeAccessIssue=false
# pyright: reportAssignmentType=false
# pyright: reportPossiblyUnboundVariable=false
# pyright: reportArgumentType=false
# pyright: reportOptionalOperand=false
# pyright: reportOptionalIterable=false
# pyright: reportCallIssue=false
# pyright: reportReturnType=false
# pyright: reportIndexIssue=false
# pyright: reportGeneralTypeIssues=false
# pyright: reportInvalidTypeArguments=false
import datetime as dt
import math
from typing import Optional
from collections import defaultdict
import httpx2 as httpx
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_BlockItemSummary,
    CCD_ReleaseSchedule,
)
from ccdexplorer.site_user import SiteUser
from dateutil.relativedelta import relativedelta
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

from ccdexplorer.ccdexplorer_site.app.classes.dressingroom import (
    MakeUp,
    MakeUpRequest,
    RequestingRoute,
)
from ccdexplorer.env import environment

from ccdexplorer.ccdexplorer_site.app.state import (
    get_exchange_rates,
    get_httpx_client,
    get_labeled_accounts,
    get_user_detailsv2,
)
from ccdexplorer.ccdexplorer_site.app.utils import (
    PAGE_SIZE_MAX,
    PaginationRequest,
    calculate_skip,
    parse_slider_date,
    create_dict_for_tabulator_display,
    get_url_from_api,
    pagination_calculator,
    post_url_from_api,
    resolve_missing_indexes,
    tx_type_translation,
    tx_type_translation_for_js,
    account_link,
    datetime_delta_format_until,
    create_dict_for_tabulator_display_for_business_accounts,
)

router = APIRouter()


class SortItem(BaseModel):
    field: str
    dir: str


@router.get(
    "/{net}/protocol-update-txs",
    response_class=HTMLResponse,
)
async def get_protocol_transactions(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    """ """
    user: SiteUser | None = await get_user_detailsv2(request)

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/misc/protocol-updates",
        httpx_client,
    )
    txs = api_result.return_value if api_result.ok else None
    made_up_txs = []
    if len(txs) > 0:
        for transaction in txs:
            transaction = CCD_BlockItemSummary(**transaction)
            makeup_request = MakeUpRequest(
                **{
                    "net": net,
                    "httpx_client": httpx_client,
                    "tags": tags,
                    "user": user,
                    "app": request.app,
                    "requesting_route": RequestingRoute.other,
                }
            )

            classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
                transaction, "", False
            )

            type_additional_info, sender = await classified_tx.transform_for_tabulator()

            made_up_txs.append(
                create_dict_for_tabulator_display(net, classified_tx, type_additional_info, sender)
            )
    last_page = math.ceil(len(txs) / size)
    return JSONResponse(
        {
            "data": made_up_txs,
            "last_page": max(1, last_page),
            "last_row": len(txs),
        }
    )
    # tx_result = api_result.return_value if api_result.ok else None
    # if not tx_result:
    #     error = f"Request error getting protocol update transactions on {net}."
    #     return request.app.templates.TemplateResponse(
    #         "base/error-request.html",
    #         {
    #             "request": request,
    #             "error": error,
    #             "env": environment,
    #             "net": net,
    #         },
    #     )

    # tx_result_transactions = tx_result  # ["transactions"]
    # total_rows = 0

    # made_up_txs = []
    # if len(tx_result_transactions) > 0:
    #     for transaction in tx_result_transactions:
    #         transaction = CCD_BlockItemSummary(**transaction)
    #         makeup_request = MakeUpRequest(
    #             **{
    #                 "net": net,
    #                 "httpx_client": httpx_client,
    #                 "tags": tags,
    #                 "user": user,
    #                 "app": request.app,
    #                 "requesting_route": RequestingRoute.account,
    #             }
    #         )

    #         classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
    #             transaction, "", False
    #         )
    #         made_up_txs.append(classified_tx)

    # html = request.app.templates.get_template("base/transactions_simple_list.html").render(
    #     {
    #         "transactions": made_up_txs,
    #         "tags": tags,
    #         "user": user,
    #         "net": net,
    #         "show_amounts": True,
    #         "request": request,
    #         "totals_in_pagination": True,
    #         "total_rows": total_rows,
    #     }
    # )

    # return html


@router.get("/{net}/tools/projects", response_class=HTMLResponse)
async def get_projects_overview(
    request: Request,
    net: str,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    request.state.api_calls = {}
    request.state.api_calls["Project IDs"] = (
        f"{request.app.api_docs_url}/docs#/Misc/get_all_project_ids"
    )
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/mainnet/misc/projects/all-ids",
        httpx_client,
    )
    # projects.html iterates this with .items(), so the failure fallback has
    # to be a dict -- a list here renders as "'list object' has no attribute
    # 'items'" the moment the API call fails.
    projects = api_result.return_value if api_result.ok else {}

    return request.app.templates.TemplateResponse(
        request,
        "projects/projects.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "projects": projects,
            "net": "mainnet",
        },
    )


@router.get("/{net}/tools/business-accounts", response_class=HTMLResponse)
async def business_accounts_page(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
) -> HTMLResponse:
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)
    request.state.api_calls = {}
    request.state.api_calls["Business Accounts"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_business_accounts"
    )

    return request.app.templates.TemplateResponse(
        request,
        "tools/business-accounts.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "net": net,
        },
    )


@router.get(
    "/{net}/ajax_business_accounts_tabulator",
    response_class=HTMLResponse | RedirectResponse,
)
async def ajax_business_accounts_tabulator(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    sort_key: Optional[str] = Query("last_height_processed"),
    direction: Optional[str] = Query("desc"),
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/business/{skip}/{size}/{sort_key}/{direction}",
        httpx_client,
    )
    accounts = api_result.return_value if api_result.ok else {}

    tb_made_up_rows = []
    for x in accounts["results"]:
        account_made_up = account_link(
            x["account_info"]["address"],
            net,
            user=user,
            tags=tags,
            app=request.app,
        )

        tb_made_up_rows.append(
            create_dict_for_tabulator_display_for_business_accounts(
                net, request.app, x["account_info"], account_made_up
            )
        )

    total_rows = accounts["total_rows"]
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


# Rows on the failed-rounds page come from dagster_recurring's hourly
# `validators_missed` job (cron "2 * * * *"), which records an epoch only once
# it has finished. Mainnet epochs last an hour.
EPOCH_DURATION = dt.timedelta(hours=1)
VALIDATORS_MISSED_RUN_MINUTE = 2
VALIDATORS_MISSED_RUN_MARGIN = dt.timedelta(minutes=1)


def minutes_until_first_epoch_recorded(
    payday_block_slot_time: str | None, now: dt.datetime
) -> int | None:
    """Minutes until the current payday's first epoch shows up on the page.

    That epoch ends one epoch duration after the payday block, and the first
    job run after that records it. Returns None when there is nothing sensible
    to say: no usable payday time, or the expected run has already passed (a
    payday document that is not today's yet, or a job running late).
    """
    try:
        payday = dt.datetime.fromisoformat(payday_block_slot_time)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if payday.tzinfo is None:
        payday = payday.replace(tzinfo=dt.UTC)

    epoch_end = payday + EPOCH_DURATION
    run = epoch_end.replace(minute=VALIDATORS_MISSED_RUN_MINUTE, second=0, microsecond=0)
    if run <= epoch_end:
        run += dt.timedelta(hours=1)

    remaining = (run + VALIDATORS_MISSED_RUN_MARGIN - now).total_seconds()
    if remaining <= 0:
        return None
    return max(1, math.ceil(remaining / 60))


@router.get("/{net}/tools/validators-failed-rounds", response_class=HTMLResponse)
async def get_validators_failed_rounds(
    request: Request,
    net: str,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    request.state.api_calls = {}
    request.state.api_calls["Validators Failed Rounds"] = (
        f"{request.app.api_docs_url}/docs#/Misc/get_validators_failed_rounds"
    )
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/mainnet/misc/validators-failed-rounds",
        httpx_client,
    )
    validators_missed = api_result.return_value if api_result.ok else []

    minutes_until_data = None
    if api_result.ok and not validators_missed:
        # Early in a payday there is no finished epoch yet; say when there will be.
        payday_result = await get_url_from_api(
            f"{request.app.api_url}/v2/mainnet/accounts/last-payday-block/info",
            httpx_client,
        )
        if payday_result.ok and payday_result.return_value:
            minutes_until_data = minutes_until_first_epoch_recorded(
                payday_result.return_value.get("payday_block_slot_time"),
                dt.datetime.now(dt.UTC),
            )

    return request.app.templates.TemplateResponse(
        request,
        "tools/validators-missed.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "tags": tags,
            "validators_missed": validators_missed,
            "minutes_until_data": minutes_until_data,
            "net": "mainnet",
        },
    )


@router.get("/{net}/tools/chain-information", response_class=HTMLResponse)
async def chain_information(
    request: Request,
    net: str,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    request.state.api_calls = {}
    request.state.api_calls["Identity Providers"] = (
        f"{request.app.api_docs_url}/docs#/Misc/get_identity_providers"
    )
    request.state.api_calls["Anonymity Revokers"] = (
        f"{request.app.api_docs_url}/docs#/Misc/get_anonymity_revokers"
    )
    request.state.api_calls["Credential IP Usage"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_credential_ip_usage_summary"
    )
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/misc/identity-providers",
        httpx_client,
    )
    ip = api_result.return_value if api_result.ok else []

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/misc/anonymity-revokers",
        httpx_client,
    )
    ar = api_result.return_value if api_result.ok else []

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/credentials/ip-usage-summary",
        httpx_client,
    )
    credential_summary = api_result.return_value if api_result.ok else {}
    ip_counts = credential_summary.get("ip_identity_counts", {})

    return request.app.templates.TemplateResponse(
        request,
        "tools/chain-information.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "ar": ar,
            "ip": ip,
            "ip_counts": ip_counts,
            "net": net,
            "tx_type_translation_from_python": tx_type_translation_for_js(),
        },
    )


@router.get(
    "/{net}/ajax_commitment_attributes",
    response_class=HTMLResponse | RedirectResponse,
)
async def ajax_commitment_attributes_tabulator(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/credentials/commitment-attributes-summary",
        httpx_client,
    )
    commitment_attributes_result = api_result.return_value if api_result.ok else {}
    commitment_attributes = commitment_attributes_result.get("commitment_attribute_counts", [])
    # tb_made_up_rows = []
    # for x in accounts["results"]:
    #     account_made_up = account_link(
    #         x["account_info"]["address"],
    #         net,
    #         user=user,
    #         tags=tags,
    #         app=request.app,
    #     )

    #     tb_made_up_rows.append(
    #         create_dict_for_tabulator_display_for_business_accounts(
    #             net, request.app, x["account_info"], account_made_up
    #         )
    #     )

    total_rows = len(commitment_attributes)
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": commitment_attributes,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


async def get_data_for_chain_transactions_for_dates(
    app, start_date: str, end_date: str
) -> list[str]:
    api_result = await get_url_from_api(
        f"{app.api_url}/v2/mainnet/misc/statistics-chain/{start_date}/{end_date}",
        app.httpx_client,
    )
    result = api_result.return_value if api_result.ok else []
    return result


@router.get("/{net}/tools/labeled-accounts", response_class=HTMLResponse | RedirectResponse)
async def labeled_accounts(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    request.state.api_calls = {}
    request.state.api_calls["Project IDs"] = (
        f"{request.app.api_docs_url}/docs#/Misc/get_all_project_ids"
    )
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/misc/projects/all-ids",
        httpx_client,
    )
    projects = api_result.return_value if api_result.ok else {}
    if net == "mainnet":
        return request.app.templates.TemplateResponse(
            request,
            "/tools/labeled-accounts.html",
            {
                "env": environment,
                "request": request,
                "user": user,
                "tags": tags,
                "projects": projects,
                "net": net,
            },
        )
    else:
        response = RedirectResponse(url="/mainnet/tools/labeled-accounts", status_code=302)
        return response


class TodayInRequest(BaseModel):
    theme: str
    date: str


@router.post(
    "/{net}/ajax_today_in/",
    response_class=HTMLResponse,
)
async def ajax_today_in(
    request: Request,
    net: str,
    post_data: TodayInRequest,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/misc/today-in/{post_data.date}",
        httpx_client,
    )
    today_in = api_result.return_value if api_result.ok else []

    # The impacted addresses are whoever was active on this date, so on a
    # recent one they include accounts created since the site booted -- which
    # the boot-time address map has never heard of. Resolve them before the
    # template asks, or account_link renders four characters of address where
    # the index belongs.
    if isinstance(today_in, dict):
        await resolve_missing_indexes(
            [row.get("_id") for row in today_in.get("impacted_addresses") or ()],
            net,
            request.app,
            httpx_client,
        )

    if net == "mainnet":
        return request.app.templates.TemplateResponse(
            request,
            "/tools/today_in_day.html",
            {
                "env": environment,
                "request": request,
                "user": user,
                "tags": tags,
                "today_in": today_in,
                "date": post_data.date,
                "net": net,
            },
        )


@router.get("/{net}/today-in", response_class=HTMLResponse | RedirectResponse)
async def today_in(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    yesterday = (dt.datetime.now().astimezone(dt.UTC) - dt.timedelta(days=1)).strftime("%Y-%m-%d")
    if net == "mainnet":
        return request.app.templates.TemplateResponse(
            request,
            "/tools/today_in.html",
            {
                "env": environment,
                "request": request,
                "user": user,
                "tags": tags,
                "yesterday": yesterday,
                "net": net,
            },
        )
    else:
        response = RedirectResponse(url="/mainnet/tools/labeled-accounts", status_code=302)
        return response


class PostDataTransfer(BaseModel):
    theme: str
    gte: str | int
    lte: str | int
    start_date: str
    end_date: str
    page: int = Field(ge=1)
    size: int = Field(ge=1, le=PAGE_SIZE_MAX)
    sort: Optional[list[SortItem]] = []
    current_page: Optional[str] = None
    memo: Optional[str] = None


@router.post(
    "/{net}/ajax_tools/transactions-search/transfer",
    response_class=HTMLResponse,
)
async def ajax_tx_search_transfers(
    request: Request,
    net: str,
    post_data: PostDataTransfer,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    """
    Endpoint to search for transactions given parameters.
    Parameter `all` refers to regular transfers.
    Attributes:

    Returns:

    """
    limit = 10
    post_data.memo = post_data.memo.lower()
    # skip = (post_data.requested_page - 1) * limit
    skip = (post_data.page - 1) * post_data.size
    if post_data.sort[0].field == "type_additional_info":
        post_data.sort[0].field = "amount"
    parsed_date: dt.datetime = parse_slider_date(post_data.start_date, "start_date")
    post_data.start_date = dt.datetime(parsed_date.year, parsed_date.month, 1).strftime("%Y-%m-%d")

    end_parsed: dt.datetime = parse_slider_date(post_data.end_date, "end_date")
    next_month = dt.datetime(end_parsed.year, end_parsed.month, 1) + relativedelta(months=1)
    last_day = next_month - relativedelta(days=1)
    post_data.end_date = last_day.strftime("%Y-%m-%d")
    post_data.gte = int(post_data.gte.split(" ")[0].replace(".", "").replace(",", ""))  # type: ignore
    post_data.lte = int(post_data.lte.split(" ")[0].replace(".", "").replace(",", ""))  # type: ignore

    # skip = (post_data.requested_page - 1) * limit
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await post_url_from_api(
        f"{request.app.api_url}/v2/{net}/transactions/search/transfers/{skip}/{post_data.size}",
        httpx_client,
        json_post_content=post_data.model_dump(exclude_none=True),
    )
    txs_result = api_result.return_value if api_result.ok else None
    txs = txs_result["transactions"] if txs_result else []
    made_up_txs = []
    if len(txs) > 0:
        for transaction in txs:
            transaction = CCD_BlockItemSummary(**transaction)
            makeup_request = MakeUpRequest(
                **{
                    "net": net,
                    "httpx_client": httpx_client,
                    "tags": tags,
                    "user": user,
                    "app": request.app,
                    "requesting_route": RequestingRoute.other,
                }
            )

            classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
                transaction, "", False
            )

            type_additional_info, sender = await classified_tx.transform_for_tabulator()

            made_up_txs.append(
                create_dict_for_tabulator_display(net, classified_tx, type_additional_info, sender)
            )
    last_page = math.ceil(txs_result["total_txs"] / post_data.size)
    return JSONResponse(
        {
            "data": made_up_txs,
            "last_page": max(1, last_page),
            "last_row": txs_result["total_txs"],
        }
    )


@router.get("/mainnet/ajax_tools/transactions-search-temp", response_class=HTMLResponse)
async def search_temp(
    request: Request,
    search: str = Query(...),
):
    user: SiteUser = await get_user_detailsv2(request)
    return request.app.templates.TemplateResponse(
        request,
        "tools/temp_data.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "net": "mainnet",
            "hex": search,
        },
    )


class PostDatHEX(BaseModel):
    theme: str
    search: str


@router.post(
    "/{net}/ajax_tools/transactions-search/data/{requested_page}",
    response_class=HTMLResponse,
)
async def ajax_tx_search_data(
    request: Request,
    net: str,
    requested_page: int,
    post_data: PostDatHEX,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    limit = 10
    # skip = (post_data.requested_page - 1) * limit
    skip = calculate_skip(requested_page, 0, limit)
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await post_url_from_api(
        f"{request.app.api_url}/v2/{net}/transactions/search/data/{skip}/{limit}",
        httpx_client,
        json_post_content={"hex": post_data.search},
    )
    txs_result = api_result.return_value if api_result.ok else None

    txs = txs_result["transactions"] if txs_result else []
    made_up_txs = []
    if len(txs) > 0:
        for transaction in txs:
            transaction = CCD_BlockItemSummary(**transaction)
            makeup_request = MakeUpRequest(
                **{
                    "net": net,
                    "httpx_client": httpx_client,
                    "tags": tags,
                    "user": user,
                    "app": request.app,
                    "requesting_route": RequestingRoute.other,
                }
            )

            classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
                transaction, "", False
            )

            type_additional_info, sender = await classified_tx.transform_for_tabulator()

            made_up_txs.append(
                create_dict_for_tabulator_display(net, classified_tx, type_additional_info, sender)
            )
    last_page = math.ceil(txs_result["total"] / limit)
    return JSONResponse(
        {
            "data": made_up_txs,
            "last_page": max(1, last_page),
            "last_row": txs_result["total"],
        }
    )


@router.get("/{net}/tools/transactions-search", response_class=HTMLResponse | RedirectResponse)
async def transactions_search(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    chain_start = dt.date(2021, 6, 9).strftime("%Y-%m-%d")
    date_start = dt.date(2025, 1, 1).strftime("%Y-%m-%d")
    return request.app.templates.TemplateResponse(
        request,
        "/tools/transactions_search_home.html",
        {
            "env": environment,
            "request": request,
            "user": user,
            "tags": tags,
            "net": net,
            "chain_start": chain_start,
            "date_start": date_start,
            "requested_page": 0,
            "tx_type_translation_from_python": tx_type_translation_for_js(),
        },
    )


@router.get("/mainnet/tools/exchange-rates", response_class=HTMLResponse)
async def exchange_rates(
    request: Request,
    exchange_rates: dict = Depends(get_exchange_rates),
):
    user: SiteUser = await get_user_detailsv2(request)
    return request.app.templates.TemplateResponse(
        request,
        "tools/exchange_rates.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "exchange_rates": exchange_rates,
            "net": "mainnet",
        },
    )


@router.get("/{net}/transactions-by-type", response_class=HTMLResponse)
async def transactions_by_type_page(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
) -> HTMLResponse:
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)  # type: ignore

    user: SiteUser | None = await get_user_detailsv2(request)

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/transaction_types/all", httpx_client
    )
    tx_type_counts = api_result.return_value if api_result.ok else []
    tx_type_counts = {x["_id"]: x["count"] for x in tx_type_counts}  # type: ignore
    request.state.api_calls = {}
    request.state.api_calls["Latest Txs"] = (
        f"{request.app.api_docs_url}/docs#/Transactions/get_last_transactions"
    )
    request.state.api_calls["Transaction Types"] = (
        f"{request.app.api_docs_url}/docs#/Transactions/get_transaction_types"
    )

    return request.app.templates.TemplateResponse(
        request,
        "tools/transactions_by_type2.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "net": net,
            "requested_page": 1,
            "tx_type_counts": tx_type_counts,
            "tx_type_translation": {
                k: v for k, v in tx_type_translation.items() if "token_update_effect-" not in k
            },
            "tx_type_translation_from_python": tx_type_translation_for_js(),
        },
    )


@router.get("/{net}/ajax_transaction_type_counts", response_class=JSONResponse)
async def ajax_transaction_type_counts(
    request: Request,
    net: str,
    sponsored: bool = False,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    if sponsored:
        api_url = f"{request.app.api_url}/v2/{net}/transaction_types/sponsored"
    else:
        api_url = f"{request.app.api_url}/v2/{net}/transaction_types/all"

    api_result = await get_url_from_api(api_url, httpx_client)
    tx_type_counts = api_result.return_value if api_result.ok else []
    tx_type_counts = {x["_id"]: x["count"] for x in tx_type_counts}

    return tx_type_counts


##########################
class SortItem(BaseModel):
    field: str
    dir: str


class FilterItem(BaseModel):
    field: str
    type: str
    value: str | bool


class TabulatorRequest(BaseModel):
    page: int = Field(ge=1)
    size: int = Field(ge=1, le=PAGE_SIZE_MAX)
    filter: Optional[list[FilterItem]] = []


@router.post(
    "/{net}/ajax_last_transactions_by_type/",
)
async def get_account_transactions_for_tabulator(
    request: Request,
    net: str,
    body: TabulatorRequest,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    page = body.page
    size = body.size
    filters = body.filter or []
    skip = (page - 1) * size

    if len(filters) == 0:
        filters.extend(
            [
                FilterItem(
                    field="type",
                    type="=",
                    value="initial",
                ),
                FilterItem(
                    field="sponsored",
                    type="=",
                    value="false",
                ),
            ]
        )
    filters = [x.model_dump(exclude_none=True) for x in filters]
    api_result = await post_url_from_api(
        f"{request.app.api_url}/v2/{net}/transactions/{size}/{skip}",
        httpx_client,
        json_post_content={"filter": filters},
    )

    # api_result = await get_url_from_api(
    #     f"{request.app.api_url}/v2/{net}/transactions/{size}/{skip}/{filters[0].value}",
    #     httpx_client,
    # )
    latest_txs_result = api_result.return_value if api_result.ok else None
    if not latest_txs_result:
        error = f"Request error getting the most recent transactions on {net}."
        return request.app.templates.TemplateResponse(
            request,
            "base/error-request.html",
            {
                "request": request,
                "error": error,
                "env": environment,
                "net": net,
            },
        )
    tb_made_up_txs = []
    tx_result_transactions = latest_txs_result["transactions"]
    last_page = math.ceil(latest_txs_result["total_for_type"] / size)
    if len(tx_result_transactions) > 0:
        for transaction in tx_result_transactions:
            transaction = CCD_BlockItemSummary(**transaction)
            makeup_request = MakeUpRequest(
                **{
                    "net": net,
                    "httpx_client": httpx_client,
                    "tags": tags,
                    "user": user,
                    "app": request.app,
                    "requesting_route": RequestingRoute.account,
                }
            )

            classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
                transaction, "", False
            )

            type_additional_info, sender = await classified_tx.transform_for_tabulator()

            tb_made_up_txs.append(
                create_dict_for_tabulator_display(net, classified_tx, type_additional_info, sender)
            )
    return JSONResponse(
        {
            "data": tb_made_up_txs,
            "last_page": max(1, last_page),
            "last_row": latest_txs_result["total_for_type"],
        }
    )


##########################

# class PostData(BaseModel):
#     theme: str
#     filter: str
#     requested_page: int


# @router.post("/{net}/ajax_last_transactions_by_type", response_class=HTMLResponse)
# async def ajax_last_txs_by_type(
#     request: Request,
#     net: str,
#     post_data: PostData,
#     tags: dict = Depends(get_labeled_accounts),
#     httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
# ):
#     limit = 20
#     skip = (post_data.requested_page - 1) * limit
#     if net not in ["mainnet", "testnet", "devnet"]:
#         return RedirectResponse(url="/mainnet", status_code=302)

#     user: SiteUser | None = await get_user_detailsv2(request)
#     api_result = await get_url_from_api(
#         f"{request.app.api_url}/v2/{net}/transactions/last/{limit}/{skip}/{post_data.filter}",
#         httpx_client,
#     )
#     latest_txs = api_result.return_value if api_result.ok else None
#     if not latest_txs:
#         error = f"Request error getting the most recent transactions on {net}."
#         return request.app.templates.TemplateResponse(
#             "base/error-request.html",
#             {
#                 "request": request,
#                 "error": error,
#                 "env": environment,
#                 "net": net,
#             },
#         )

#     made_up_txs = []
#     if len(latest_txs) > 0:
#         for transaction in latest_txs:
#             transaction = CCD_BlockItemSummary(**transaction)
#             makeup_request = MakeUpRequest(
#                 **{
#                     "net": net,
#                     "httpx_client": httpx_client,
#                     "tags": tags,
#                     "user": user,
#                     "app": request.app,
#                     "requesting_route": RequestingRoute.other,
#                 }
#             )

#             classified_tx = await MakeUp(
#                 makeup_request=makeup_request
#             ).prepare_for_display(transaction, "", False)
#             made_up_txs.append(classified_tx)

#     html = templates.TemplateResponse(
#         "tools/last_txs_table_by_type.html",
#         {
#             "request": request,
#             "tx_type_translation": tx_type_translation,
#             "transactions": made_up_txs,
#             "net": net,
#             "filter": post_data.filter,
#             "pagination": None,
#             "totals_in_pagination": False,
#             "total_rows": 0,
#             "requested_page": post_data.requested_page,
#             "tags": tags,
#             "user": user,
#         },
#     )

#     return html


@router.get("/{net}/accounts-scheduled-release", response_class=HTMLResponse)
async def accounts_scheduled_release(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
) -> HTMLResponse:
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)

    request.state.api_calls = {}
    request.state.api_calls["Accounts Scheduled Release"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_scheduled_release_accounts"
    )

    return request.app.templates.TemplateResponse(
        request,
        "tools/accounts-scheduled-release-content.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "net": net,
            "requested_page": 1,
        },
    )


@router.get("/{net}/ajax_accounts_scheduled_release", response_class=HTMLResponse)
async def ajax_accounts_scheduled_release(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    skip = (page - 1) * size
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/scheduled-release/{skip}/{size}",
        httpx_client,
    )
    accounts = api_result.return_value if api_result.ok else {}
    if not accounts:
        error = f"Request error getting scheduled release accounts on {net}."
        return request.app.templates.TemplateResponse(
            request,
            "base/error-request.html",
            {
                "request": request,
                "error": error,
                "env": environment,
                "net": net,
            },
        )

    data = accounts["accounts"]
    made_up_accounts = []
    for d in data:
        dd = {}
        dd["account_index_made_up"] = account_link(
            d["account_index"],
            net,
            user=user,
            tags=tags,
            app=request.app,
        )
        release = CCD_ReleaseSchedule(**d["account_schedule"])

        dd["scheduled_total"] = release.total
        dd["count_of_installments"] = f"<span class='ccd'>{len(release.schedules)}</span>"
        dd["first_release"] = datetime_delta_format_until(release.schedules[0].timestamp)
        dd["last_release"] = datetime_delta_format_until(release.schedules[-1].timestamp)
        dd["period"] = (
            f'<span class="ccd">{dd["first_release"].replace(" days", "")} - {dd["last_release"]}</span>'
        )
        dd["unlocked"] = d["account_amount"] - release.total
        made_up_accounts.append(dd)
    total_rows = accounts["total_rows"]  # type: ignore
    last_page = math.ceil(total_rows / size)

    return JSONResponse(
        {
            "data": made_up_accounts,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get("/{net}/accounts-cooldown", response_class=HTMLResponse)
async def accounts_cooldown(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
) -> HTMLResponse:
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)

    request.state.api_calls = {}
    request.state.api_calls["Accounts Cooldown"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_cooldown_accounts"
    )
    request.state.api_calls["Accounts Pre Cooldown"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_pre_cooldown_accounts"
    )
    request.state.api_calls["Accounts Pre Pre Cooldown"] = (
        f"{request.app.api_docs_url}/docs#/Accounts/get_pre_pre_cooldown_accounts"
    )
    return request.app.templates.TemplateResponse(
        request,
        "tools/accounts-cooldown.html",
        {
            "env": request.app.env,
            "request": request,
            "user": user,
            "net": net,
            "requested_page": 1,
        },
    )


def cooldown_summary(accounts: list[dict]) -> list[dict]:
    """What is locked, grouped by the moment it is released.

    Shared by the table and the chart above it, so the two cannot drift
    into disagreeing about the same numbers.
    """
    aggregates = defaultdict(lambda: {"total_amount": 0, "count": 0})
    for row in accounts:
        for cooldown in row.get("account_cooldowns", []):
            aggregates[cooldown["end_time"]]["total_amount"] += cooldown["amount"]
            aggregates[cooldown["end_time"]]["count"] += 1

    return sorted(
        [
            {"end_time": k, "total_amount": v["total_amount"], "count": v["count"]}
            for k, v in aggregates.items()
        ],
        key=lambda x: dt.datetime.fromisoformat(str(x["end_time"]).replace("Z", "+00:00")),
    )


def cooldown_schedule_by_day(summary: list[dict]) -> dict[str, int]:
    """The same totals, per release day.

    A cooldown expires at a precise moment, which makes a bar per
    end_time a row of hairlines at arbitrary offsets. The question the
    chart answers is which day stake comes back, so the bars are days.
    """
    per_day: dict[str, int] = {}
    for row in summary:
        when = dt.datetime.fromisoformat(str(row["end_time"]).replace("Z", "+00:00"))
        day = when.date().isoformat()
        per_day[day] = per_day.get(day, 0) + row["total_amount"]
    return dict(sorted(per_day.items()))


@router.get(
    "/{net}/ajax_accounts_cooldown",
    response_class=HTMLResponse | RedirectResponse,
)
async def ajax_accounts_cooldown(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/cooldown",
        httpx_client,
    )
    accounts = api_result.return_value if api_result.ok else []
    summary = cooldown_summary(accounts)
    summary_totals = {
        "total_amount": sum([x["total_amount"] for x in summary]),
        "count": sum([x["count"] for x in summary]),
    }
    return request.app.templates.TemplateResponse(
        request,
        "/tools/accounts-cooldown-content.html",
        {
            "env": environment,
            "request": request,
            "user": user,
            "tags": tags,
            "accounts": accounts,
            "summary": summary,
            "summary_totals": summary_totals,
            "net": net,
        },
    )


@router.get(
    "/{net}/ajax_accounts_pre_cooldown",
    response_class=HTMLResponse | RedirectResponse,
)
async def ajax_accounts_pre_cooldown(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/pre-cooldown",
        httpx_client,
    )
    accounts = api_result.return_value if api_result.ok else []
    # if accounts:
    #     accounts = [CCD_AccountPending(**x) for x in accounts]
    return request.app.templates.TemplateResponse(
        request,
        "/tools/accounts-pre-cooldown-content.html",
        {
            "env": environment,
            "request": request,
            "user": user,
            "tags": tags,
            "accounts": accounts,
            "net": net,
        },
    )


@router.get(
    "/{net}/ajax_accounts_pre_pre_cooldown",
    response_class=HTMLResponse | RedirectResponse,
)
async def ajax_accounts_pre_pre_cooldown(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    # tags_community: dict = Depends(get_community_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/accounts/pre-pre-cooldown",
        httpx_client,
    )
    accounts = api_result.return_value if api_result.ok else []
    # if accounts:
    #     accounts = [CCD_AccountPending(**x) for x in accounts]
    return request.app.templates.TemplateResponse(
        request,
        "/tools/accounts-pre-pre-cooldown-content.html",
        {
            "env": environment,
            "request": request,
            "user": user,
            "tags": tags,
            "accounts": accounts,
            "net": net,
        },
    )
