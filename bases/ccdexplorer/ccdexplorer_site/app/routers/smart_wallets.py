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
import math

import httpx2 as httpx
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_BlockItemSummary,
    CCD_ContractAddress,
)
from ccdexplorer.site_user import SiteUser
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel

from ccdexplorer.ccdexplorer_site.app.classes.dressingroom import (
    MakeUp,
    MakeUpRequest,
    RequestingRoute,
)
from ccdexplorer.env import environment

from ccdexplorer.ccdexplorer_site.app.state import (
    get_httpx_client,
    get_labeled_accounts,
    get_user_detailsv2,
)
from ccdexplorer.ccdexplorer_site.app.utils import (
    PAGE_SIZE_MAX,
    PaginationRequest,
    calculate_skip,
    get_url_from_api,
    create_dict_for_tabulator_display,
    create_dict_for_tabulator_display_smart_wallet_events,
    pagination_calculator,
    tx_type_translation_for_js,
)

router = APIRouter()


class SearchRequestPublicKey(BaseModel):
    selector: str
    value: str
    net: str


cis5_event_translations = {
    "CIS-5.nonce_event": "Nonce",
    "CIS-5.deposit_ccd_event": "Deposit",
    "CIS-5.deposit_cis2_tokens_event": "Deposit",
    "CIS-5.withdraw_ccd_event": "Withdraw",
    "CIS-5.withdraw_cis2_tokens_event": "Withdraw",
    "CIS-5.transfer_ccd_event": "Transfer",
    "CIS-5.transfer_cis2_tokens_event": "Transfer",
}


@router.post(
    "/{net}/smart-wallets/search",
    response_class=RedirectResponse,
)
async def search_public_key(request: Request, search_request: SearchRequestPublicKey):
    url = f"/{search_request.net}/smart-wallet/{int(search_request.selector)}/0/{search_request.value}"
    if url:
        response = RedirectResponse(url=url, status_code=200)
        # note do not remove this header! Very strange things will happen.
        # The new route is requested, however the browser page remains the same!
        response.headers["HX-Redirect"] = url
        return response


@router.get(
    "/smart_wallet_events/{net}/{index}/{subindex}/{public_key}",
    response_class=HTMLResponse,
)
async def get_public_key_events(
    request: Request,
    net: str,
    index: int,
    subindex: int,
    public_key: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/logged-events/{skip}/{size}",
        httpx_client,
    )
    logged_events = api_result.return_value if api_result.ok else []
    if not logged_events:
        error = f"Request error getting logged events for account at {public_key} on {net}."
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

    balances_all = {}
    for event in logged_events["logged_events_selected"]:
        if "ccd_amount" in event["recognized_event"]:
            continue

        cis2_token_contract_address = CCD_ContractAddress.from_str(
            event["recognized_event"]["cis2_token_contract_address"]
        )
        token_id = event["recognized_event"]["token_id"]
        token_id_for_lookup = (
            event["recognized_event"]["token_id"]
            if event["recognized_event"]["token_id"] != ""
            else "_"
        )

        token_address = f"{event['recognized_event']['cis2_token_contract_address']}-{token_id}"
        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/token/{cis2_token_contract_address.index}/{cis2_token_contract_address.subindex}/{token_id_for_lookup}/info-for-public-keys",
            httpx_client,
        )
        token_info = api_result.return_value if api_result.ok else None
        if token_info:
            balances_all[token_address] = token_info

    total_rows = logged_events["all_logged_events_count"]

    made_up_events = []
    for event in logged_events["logged_events_selected"]:
        made_up_events.append(
            create_dict_for_tabulator_display_smart_wallet_events(
                net, event, balances_all, cis5_event_translations, public_key
            )
        )
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": made_up_events,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get(
    "/smart_wallet_tokens/{net}/{index}/{subindex}/{public_key}/{requested_page}/{total_rows}/{api_key}",
    response_class=HTMLResponse,
)
async def get_public_key_tokens(
    request: Request,
    net: str,
    index: int,
    subindex: int,
    public_key: str,
    requested_page: int,
    total_rows: int,
    api_key: str,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    """ """
    limit = 10
    user: SiteUser | None = await get_user_detailsv2(request)

    skip = calculate_skip(requested_page, total_rows, limit)

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/token-balances/{skip}/{limit}",
        httpx_client,
    )
    tokens_list = api_result.return_value if api_result.ok else []
    if not tokens_list:
        error = f"Request error getting logged events for account at {public_key} on {net}."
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

    balances_fungible = tokens_list["fungible"]
    balances_non_fungible = tokens_list["non_fungible"]
    balances_unverified = tokens_list["unverified"]
    balances_all = tokens_list["fungible"] | tokens_list["non_fungible"] | tokens_list["unverified"]

    total_rows = len(balances_all)
    pagination_request = PaginationRequest(
        total_txs=total_rows,
        requested_page=requested_page,
        word="token",
        action_string="cis5_token",
        limit=limit,
        returned_rows=len(balances_all),
    )

    pagination = pagination_calculator(pagination_request)
    html = request.app.templates.get_template("smart_wallets/public_key_cis2.html").render(
        {
            "tags": tags,
            "net": net,
            "request": request,
            "pagination": pagination,
            "totals_in_pagination": True,
            "total_rows": total_rows,
            "cis5_event_translations": cis5_event_translations,
            "balances_all": balances_all,
            "balances_fungible": balances_fungible,
            "balances_non_fungible": balances_non_fungible,
            "balances_unverified": balances_unverified,
        }
    )

    return html


@router.get("/{net}/smart-wallet/{index}/{subindex}/{public_key}", response_class=HTMLResponse)
async def get_public_key_page(
    request: Request,
    net: str,
    index: int,
    subindex: int,
    public_key: str,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    request.state.api_calls = {}
    request.state.api_calls["CCD Balance"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallet/get_ccd_balances_for_public_key_from_smart_wallet_contract"
    )
    request.state.api_calls["Tokens Available"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallet/get_tokens_available_for_public_key_from_smart_wallet_contract"
    )
    request.state.api_calls["Deployed Tx"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallet/get_deployed_tx_for_public_key_from_smart_wallet_contract"
    )
    request.state.api_calls["Transaction Count"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallet/get_tx_count_for_public_key_from_smart_wallet_contract"
    )
    request.state.api_calls["Smart Wallets Overview"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallets/get_all_smart_wallet_contracts"
    )
    user: SiteUser | None = await get_user_detailsv2(request)
    wallet_contract_address = CCD_ContractAddress.from_index(index, subindex).to_str()

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/ccd-balance",
        httpx_client,
    )
    balances = api_result.return_value if api_result.ok else {}

    # the endpoint nests as {"ccd": {"ccd": {...,"balance": n}}}, and the
    # inner dict is missing whenever the balanceOf invoke failed (unknown
    # public key, node error). Keep this a dict either way -- the template
    # subscripts it, so a scalar default renders as "'int object' has no
    # attribute 'ccd'".
    balance_ccd = balances.get("ccd") or {}

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/tokens-available",
        httpx_client,
    )
    cis2_tokens_available = api_result.return_value if api_result.ok else False

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/deployed",
        httpx_client,
    )
    tx_deployed = CCD_BlockItemSummary(**api_result.return_value) if api_result.ok else None

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallet/{index}/{subindex}/public-key/{public_key}/transaction-count",
        httpx_client,
    )
    tx_count_dict = api_result.return_value if api_result.ok else 0

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallets/overview",
        httpx_client,
    )
    # public_key_more_info.html does smart_wallets.get(...) and sw_overview.html
    # iterates .items(), so None here crashes the render on API failure
    smart_wallets = api_result.return_value if api_result.ok else {}

    if not tx_deployed:
        return request.app.templates.TemplateResponse(
            request,
            "base/error.html",
            {
                "request": request,
                "error": f"{public_key} is not a public key from a recognized CIS-5 wallet on {net}.",
                "env": environment,
                "net": net,
            },
        )
    return request.app.templates.TemplateResponse(
        request,
        "smart_wallets/sw_public_key_page.html",
        {
            "request": request,
            "net": net,
            "tags": tags,
            "user": user,
            "env": environment,
            "index": index,
            "subindex": subindex,
            "public_key": public_key,
            "balances": balances,
            "balance_ccd": balance_ccd,
            # "logged_events": logged_events,
            "tx_deployed": tx_deployed,
            "tx_count_dict": tx_count_dict,
            "smart_wallets": smart_wallets,
            "wallet_contract_address": wallet_contract_address,
            "cis2_tokens_available": cis2_tokens_available,
        },
    )


# @router.get("/{net}/smart-wallets", response_class=HTMLResponse)
# async def get_smart_wallets_overview(
#     request: Request,
#     net: str,
#     tags: dict = Depends(get_labeled_accounts),
#     httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
# ):
#     request.state.api_calls = {}

#     user: SiteUser | None = await get_user_detailsv2(request)
#     api_result = await get_url_from_api(
#         f"{request.app.api_url}/v2/{net}/smart-wallets/overview/all",
#         httpx_client,
#     )
#     smart_wallets = api_result.return_value if api_result.ok else None
#     return request.app.templates.TemplateResponse(
#         "smart_wallets/sw_overview.html",
#         {
#             "request": request,
#             "net": net,
#             "tags": tags,
#             "user": user,
#             "env": environment,
#             "smart_wallets": smart_wallets,
#         },
#     )


@router.get("/{net}/smart-wallets", response_class=HTMLResponse)
async def get_smart_wallets_overview_with_txs(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    request.state.api_calls = {}
    request.state.api_calls["Smart Wallets Overview"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallets/get_all_smart_wallet_contracts_info"
    )
    request.state.api_calls["Smart Wallet Transactions"] = (
        f"{request.app.api_docs_url}/docs#/Smart%20Wallets/get_paginated_smart_wallets_txs"
    )

    user: SiteUser | None = await get_user_detailsv2(request)
    # api_result = await get_url_from_api(
    #     f"{request.app.api_url}/v2/{net}/smart-wallets/overview/all",
    #     httpx_client,
    # )
    # smart_wallets = api_result.return_value if api_result.ok else None
    return request.app.templates.TemplateResponse(
        request,
        "smart_wallets/sw_overview_with_txs.html",
        {
            "request": request,
            "net": net,
            "tags": tags,
            "user": user,
            "env": environment,
            "tx_type_translation_from_python": tx_type_translation_for_js(),
            # "smart_wallets": smart_wallets,
        },
    )


@router.get(
    "/{net}/ajax_smart_wallets_txs",
    response_class=HTMLResponse,
)
async def ajax_last_txs_for_smart_wallets(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    skip = (page - 1) * size
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallets/transactions/paginated/skip/{skip}/limit/{size}",
        httpx_client,
    )
    smart_wallet_txs = api_result.return_value if api_result.ok else {}
    if not api_result.ok:
        error = f"Request error getting the most recent transactions for smart wallets on {net}."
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

    for source_transaction in smart_wallet_txs.values():
        transaction = CCD_BlockItemSummary(**source_transaction["tx"])
        wallet_contract_address = source_transaction["wallet_contract_address"]
        public_key = source_transaction.get("public_key")
        makeup_request = MakeUpRequest(
            **{
                "net": net,
                "httpx_client": httpx_client,
                "tags": tags,
                "user": user,
                "app": request.app,
                "requesting_route": RequestingRoute.transactions,
            }
        )

        classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
            transaction, "", False
        )

        type_additional_info, sender = await classified_tx.transform_for_tabulator()

        tb_made_up_txs.append(
            create_dict_for_tabulator_display(
                net,
                classified_tx,
                type_additional_info,
                sender,
                request.app,
                tags,
                wallet_contract_address,
                public_key,
            )
        )
    total_rows = 100_000  # note this is a placeholder, the actual total rows are very expensive to calculate on the API.
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_txs,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get(
    "/{net}/ajax_smart_wallets/new",
    response_class=HTMLResponse,
)
async def ajax_last_txs_for_smart_wallets_since(
    request: Request,
    net: str,
    height: int = Query(),
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    if net not in ["mainnet", "testnet", "devnet"]:
        return RedirectResponse(url="/mainnet", status_code=302)

    user: SiteUser | None = await get_user_detailsv2(request)
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/smart-wallets/transactions/newer/than/{height}",
        httpx_client,
    )
    smart_wallet_txs = api_result.return_value if api_result.ok else {}
    if not api_result.ok:
        error = f"Request error getting the most recent transactions for smart wallets on {net}."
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

    for source_transaction in smart_wallet_txs.values():  # type: ignore
        transaction = CCD_BlockItemSummary(**source_transaction["tx"])
        wallet_contract_address = source_transaction["wallet_contract_address"]
        public_key = source_transaction["public_key"]
        makeup_request = MakeUpRequest(
            **{
                "net": net,
                "httpx_client": httpx_client,
                "tags": tags,
                "user": user,
                "app": request.app,
                "requesting_route": RequestingRoute.transactions,
            }
        )

        classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
            transaction, "", False
        )

        type_additional_info, sender = await classified_tx.transform_for_tabulator()

        tb_made_up_txs.append(
            create_dict_for_tabulator_display(
                net,
                classified_tx,
                type_additional_info,
                sender,
                request.app,
                tags,
                wallet_contract_address,
                public_key,
            )
        )
    total_rows = 100_000  # note this is a placeholder, the actual total rows are very expensive to calculate on the API.
    return JSONResponse(tb_made_up_txs)
