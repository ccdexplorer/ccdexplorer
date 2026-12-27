# ruff: noqa: F403, F405, E402, E501, E722, F401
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

from ccdexplorer.cis import AGENT_REGISTRY_STANDARD
from ccdexplorer.env import *
from ccdexplorer.grpc_client.CCD_Types import (
    CCD_BlockItemSummary,
    CCD_ContractAddress,
    CCD_TokenId,
    CCD_TokenInfo,
)
from ccdexplorer.ccdexplorer_site.app.classes.dressingroom import (
    MakeUp,
    MakeUpRequest,
    RequestingRoute,
)
from ccdexplorer.ccdexplorer_site.app.state import *
from ccdexplorer.ccdexplorer_site.app.utils import (
    PAGE_SIZE_MAX,
    account_link,
    calculate_skip,
    create_dict_for_tabulator_display_for_cis2_token_holders,
    create_dict_for_tabulator_display_for_nft_tokens,
    create_dict_for_tabulator_display_for_plt_token_holders,
    create_dict_for_tabulator_display_for_plt_locks,
    create_dict_for_tabulator_display_for_plt_locks_global,
    create_dict_for_tabulator_display_for_plt_lock_transactions,
    create_dict_for_tabulator_display_plt_transactions,
    from_address_to_index,
    get_url_from_api,
    is_past_datetime,
    pagination_calculator,
    post_url_from_api,
    tx_type_translation_for_js,
)
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

router = APIRouter()


class TokenAddress(BaseModel):
    contract: CCD_ContractAddress
    tokenID: str | None = None

    def to_str(self):
        return f"{self.contract.to_str()}-{self.tokenID}"

    @classmethod
    def from_str(cls, str_repr: str):
        """
        Returns a TokenAddress when the input is formed as '<2350,0>-xxx'.
        """
        contract_string = str_repr.split("-")[0]
        tokenID_string = str_repr.split("-")[1]
        c = CCD_ContractAddress(
            **{
                "index": contract_string.split(",")[0][1:],
                "subindex": contract_string.split(",")[1][:-1],
            }
        )

        return TokenAddress(**{"contract": c, "tokenID": tokenID_string})

    @classmethod
    def from_index(cls, index: int, subindex: int):
        s = CCD_ContractAddress(**{"index": index, "subindex": subindex})
        return s


def split_token_address(token_address: str) -> tuple[str, str]:
    contract = token_address.split("-")[0]
    token_id = token_address.split("-")[1]
    return (contract, token_id)


@router.get("/{net}/fungible-tokens/tvl")  # type:ignore
async def tokens_fungible_tvl(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
):
    user: SiteUser = get_user_detailsv2(request)
    return request.app.templates.TemplateResponse(
        request,
        "tokens/tokens_tvl.html",
        {
            "env": request.app.env,
            "request": request,
            "net": net,
            "user": user,
            "tags": tags,
            "token_address": "<9390,0>-",
        },
    )


def notices_by_token(notices: list[dict] | None) -> dict[str, dict]:
    """The API's token notices, keyed by token id for the templates."""
    return {n["token_id"]: n for n in (notices or []) if n.get("token_id")}


async def get_token_notices(request: Request, net: str) -> dict[str, dict]:
    """Curated notices for this net. A failed call means no notices, never an
    error page: the notice is an addition to the page, not part of it."""
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/tokens/notices",
        request.app.httpx_client,
    )
    return notices_by_token(api_result.return_value if api_result.ok else None)


# @router.get("/{net}/cis-2-tokens")  # type:ignore
@router.get("/{net}/tokens")  # type:ignore
async def slash_tokens(
    request: Request,
    net: str,
    tags: dict = Depends(get_labeled_accounts),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plts/overview",
        request.app.httpx_client,
    )
    # tokens.html iterates this with .items() -- keep the failure fallback a dict
    plts = api_result.return_value if api_result.ok else {}
    token_notices = await get_token_notices(request, net)

    user: SiteUser | None = await get_user_detailsv2(request)
    fungible_tokens_verified = None
    non_fungible_tokens_verified = None
    if net == "mainnet":
        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/tokens/fungible-tokens/verified",
            request.app.httpx_client,
        )
        fungible_tokens_verified = api_result.return_value if api_result.ok else None
        if fungible_tokens_verified:
            fungible_tokens_verified = sorted(
                fungible_tokens_verified,
                key=lambda x: x["token_value_USD"],
                reverse=True,
            )

        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/tokens/non-fungible-tokens/verified",
            request.app.httpx_client,
        )
        non_fungible_tokens_verified = api_result.return_value if api_result.ok else None
    request.state.api_calls = {}
    request.state.api_calls["Fungible Tokens"] = (
        f"{request.app.api_docs_url}/docs#/Tokens/get_fungible_tokens_verified"
    )
    request.state.api_calls["Non-Fungible Tokens"] = (
        f"{request.app.api_docs_url}/docs#/Tokens/get_non_fungible_tokens_verified"
    )
    request.state.api_calls["Protocol-Level Tokens"] = (
        f"{request.app.api_docs_url}/docs#/Protocol-Level%20Tokens/get_all_plt_tokens"
    )
    return request.app.templates.TemplateResponse(
        request,
        "tokens/tokens.html",
        {
            "env": request.app.env,
            "request": request,
            "net": net,
            "user": user,
            "token_notices": token_notices,
            "tags": tags,
            "fungible_tokens_verified": fungible_tokens_verified,
            "non_fungible_tokens_verified": non_fungible_tokens_verified,
            "plts": plts,
        },
    )


@router.get(
    "/{net}/ajax_nft_tokens_for/{tag}",
    response_class=HTMLResponse,
)
async def get_paginated_cis2_nft_tokens(
    request: Request,
    net: str,
    tag: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    sort_key: Optional[str] = Query("last_height_processed"),
    direction: Optional[str] = Query("desc"),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
    # recurring: Recurring = Depends(get_recurring),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/tag/{tag}/{skip}/{size}/{sort_key}/{direction}",
        httpx_client,
    )
    nft_tokens_result = api_result.return_value if api_result.ok else None

    if not nft_tokens_result:
        error = f"Request error getting NFT tokens for tag {tag} on {net}."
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
    total_rows = nft_tokens_result["total_count"]
    nft_tokens = nft_tokens_result["nft_tokens"]

    tb_made_up_rows = []
    for row in nft_tokens:
        tb_made_up_rows.append(
            create_dict_for_tabulator_display_for_nft_tokens(
                net,
                user,
                request.app,
                tags,
                row,
            )
        )
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get("/{net}/token/{contract_index}/{contract_subindex}")
@router.get("/{net}/token/{contract_index}/{contract_subindex}/{token_id}")  # type:ignore
async def get_token_token_address(
    request: Request,
    net: str,
    contract_index: int,
    contract_subindex: int,
    token_id: Optional[str] = "_",
    tags: dict = Depends(get_labeled_accounts),
):
    # user: SiteUser | None = await get_user_detailsv2(request)
    token_id = token_id.lower()
    contract = CCD_ContractAddress.from_index(contract_index, contract_subindex)

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/{contract.index}/{contract.subindex}/{token_id}/info",
        request.app.httpx_client,
    )
    stored_token_address = api_result.return_value if api_result.ok else None
    og_title = f"Token {token_id} from smart contract ({contract.index}, {contract.subindex}) on Concordium {net}"
    return await show_token_address(
        request,
        net,
        stored_token_address,
        contract_index,
        contract_subindex,
        token_id,
        tags,
        og_title,
    )


async def show_token_address(
    request: Request,
    net: str,
    stored_token_address: dict,
    contract_index: str,
    contract_subindex: str,
    token_id: str,
    tags: dict,
    og_title: str,
    token_notice: dict | None = None,
):
    """Only for fungible tags and indivitual token addresses, not non-fungible tags"""
    user: SiteUser | None = await get_user_detailsv2(request)

    if not stored_token_address:
        error = f"Can't find the token at {contract_index}/{contract_subindex}/{token_id} on {net}."
        return request.app.templates.TemplateResponse(
            request,
            "base/error.html",
            {
                "request": request,
                "error": error,
                "env": environment,
                "net": net,
            },
        )
    contract = CCD_ContractAddress.from_index(contract_index, contract_subindex)

    # CIS-2 compliant?
    use_token_id = "_" if token_id == "" else token_id
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/{contract_index}/{contract_subindex}/{use_token_id}/cis-2-compliant",
        request.app.httpx_client,
    )
    compliant_contract = api_result.return_value if api_result.ok else True

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/transaction/{stored_token_address['mint_tx_hash']}",
        request.app.httpx_client,
    )
    tx_deployed = CCD_BlockItemSummary(**api_result.return_value) if api_result.ok else None
    request.state.api_calls = {}
    request.state.api_calls["Token Info"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_info_for_token_address"
    )
    request.state.api_calls["Token Mint Tx"] = (
        f"{request.app.api_docs_url}/docs#/Transaction/get_transaction"
    )
    request.state.api_calls["CIS-2 Compliance"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_token_cis_2_compliance"
    )
    # An agent registry is not a list anyone maintains: it is any contract that
    # reports supporting CIS-8004. ms_instances resolves that once per instance
    # and the API serves it from the instance document, so this is a cached
    # read, not nine gRPC calls.
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/contract/{contract_index}/{contract_subindex}"
        "/supports-cis-standards",
        request.app.httpx_client,
    )
    contract_standards = (api_result.return_value if api_result.ok else []) or []
    is_agent_registry = AGENT_REGISTRY_STANDARD in contract_standards

    # The callers build og_title before anything knows what kind of contract
    # this is. Correct it here rather than duplicating the lookup at both call
    # sites -- a shared link that reads "Token" for an agent is the same
    # mislabelling as the page heading, just somewhere harder to notice.
    if is_agent_registry and og_title.startswith("Token "):
        og_title = "Agent " + og_title[len("Token ") :]

    template_dict = {
        "env": request.app.env,
        "request": request,
        "net": net,
        "contract": contract,
        "tx_deployed": tx_deployed,
        "stored_token_address": stored_token_address,
        "is_agent_registry": is_agent_registry,
        "contract_standards": contract_standards,
        "token_id": use_token_id,
        "compliant_contract": compliant_contract,
        "token_notice": token_notice,
        # "stored_tag": tokens_tag,
        # "is_PTRT": False,
        # "tag": tag,
        "user": user,
        "tags": tags,
        "ogp_title": og_title,
        "ogp_url": request.url._url,
        # "owner_history_list": owner_history_list,
    }

    return request.app.templates.TemplateResponse(
        request, "tokens/generic/token_address_display.html", template_dict
    )


@router.get(
    "/ajax_plt_tokens/{net}/{token_id}",
    response_class=HTMLResponse,
)
async def get_plt_token_holders_paginated(
    request: Request,
    net: str,
    token_id: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
    # recurring: Recurring = Depends(get_recurring),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/{token_id}/holders/{skip}/{size}",
        httpx_client,
    )
    holders = api_result.return_value if api_result.ok else {}
    if not holders:
        error = f"Request error getting holders for token at {token_id} on {net}."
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

    holders_data = holders["data"]

    tb_made_up_rows = []

    if token_id in request.app.plt_cache[net]:
        decimals = request.app.plt_cache[net][token_id].get("decimals", 0)
    else:
        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/plt/{token_id}/info",
            request.app.httpx_client,
        )
        plt_info = api_result.return_value if api_result.ok else None
        plt_info = CCD_TokenInfo(**plt_info) if plt_info else None
        decimals = plt_info.token_state.decimals if plt_info else 0

    for row in holders_data:
        sender = account_link(
            row["account_address"],
            net,
            user=user,
            tags=tags,
            app=request.app,
        )
        tb_made_up_rows.append(
            create_dict_for_tabulator_display_for_plt_token_holders(
                net, user, request.app, tags, row, sender, decimals
            )
        )
    total_rows = holders["total_row_count"]  # type: ignore
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get(
    "/ajax_plt_locks/{net}/{token_id}",
    response_class=HTMLResponse,
)
async def get_plt_locks_paginated(
    request: Request,
    net: str,
    token_id: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/{token_id}/locks/{skip}/{size}",
        httpx_client,
    )
    locks = api_result.return_value if api_result.ok else {}
    if not locks:
        error = f"Request error getting locks for token at {token_id} on {net}."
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

    locks_data = locks["data"]

    if token_id in request.app.plt_cache[net]:
        decimals = request.app.plt_cache[net][token_id].get("decimals", 0)
    else:
        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/plt/{token_id}/info",
            request.app.httpx_client,
        )
        plt_info = api_result.return_value if api_result.ok else None
        plt_info: CCD_TokenInfo | None = CCD_TokenInfo(**plt_info) if plt_info else None
        decimals = plt_info.token_state.decimals if plt_info else 0

    tb_made_up_rows = [
        create_dict_for_tabulator_display_for_plt_locks(net, row, token_id, decimals)
        for row in locks_data
    ]
    total_rows = locks["total_row_count"]  # type: ignore
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get(
    "/ajax_plt_lock_transactions/{net}/{lock_id}",
    response_class=HTMLResponse,
)
async def get_plt_lock_transactions_paginated(
    request: Request,
    net: str,
    lock_id: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/lock/{lock_id}/transactions/{skip}/{size}",
        httpx_client,
    )
    txs = api_result.return_value if api_result.ok else {}
    if not txs:
        error = f"Request error getting transactions for lock {lock_id} on {net}."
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

    tb_made_up_rows = []
    for row in txs["data"]:
        transaction = CCD_BlockItemSummary(**row)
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
        # "" / False: this table isn't scoped to a single account, so there's no
        # sender/receiver to highlight differently - same call the plt token
        # transactions table below makes.
        classified_tx = await MakeUp(makeup_request=makeup_request).prepare_for_display(
            transaction, "", False
        )
        # `event.emit` carries the memo (e.g. "Memo: ...") for a lock-funding/lock-payout
        # transfer - see MakeUp.process_meta_events - it's not baked into `event.event`.
        description = "<br>".join(
            event.event + (f"<br>{event.emit}" if event.emit else "")
            for event in classified_tx.events_list
        )
        tb_made_up_rows.append(
            create_dict_for_tabulator_display_for_plt_lock_transactions(
                net, classified_tx, description
            )
        )
    total_rows = txs["total_row_count"]  # type: ignore
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


@router.get("/{net}/tokens/plt/lock/{lock_id}")
async def show_plt_lock(
    request: Request,
    net: str,
    lock_id: str,
    tags: dict = Depends(get_labeled_accounts),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    lock_id_str = lock_id
    og_title = f"PLT lock {lock_id_str} on Concordium {net}"

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/lock/{lock_id}",
        request.app.httpx_client,
    )
    lock_info = api_result.return_value if api_result.ok else None
    request.state.api_calls = {}
    request.state.api_calls["Lock Info"] = (
        f"{request.app.api_docs_url}/docs#/Protocol-Level%20Token/get_lock_detail"
    )

    if not lock_info:
        error = f"Lock {lock_id_str} not found on {net}."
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

    lock_info["expired"] = is_past_datetime(lock_info.get("expiry"))

    template_dict = {
        "env": request.app.env,
        "request": request,
        "net": net,
        "lock_id_str": lock_id_str,
        "lock_info": lock_info,
        "tags": tags,
        "user": user,
        "ogp_title": og_title,
        "ogp_url": request.url._url,
    }

    return request.app.templates.TemplateResponse(
        request, "tokens/plt/lock_display.html", template_dict
    )


@router.get("/{net}/blockchain/plt-locks")
async def show_plt_locks_global(
    request: Request,
    net: str,
):
    user: SiteUser | None = await get_user_detailsv2(request)
    og_title = f"PLT locks on Concordium {net}"

    template_dict = {
        "env": request.app.env,
        "request": request,
        "net": net,
        "user": user,
        "ogp_title": og_title,
        "ogp_url": request.url._url,
    }

    return request.app.templates.TemplateResponse(
        request, "blockchain/plt_locks_display.html", template_dict
    )


@router.get(
    "/ajax_plt_locks_global/{net}",
    response_class=HTMLResponse,
)
async def get_plt_locks_global_paginated(
    request: Request,
    net: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    status: str | None = Query(default=None),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    skip = (page - 1) * size
    url = f"{request.app.api_url}/v2/{net}/plt/locks/{skip}/{size}"
    if status:
        url += f"?status={status}"
    api_result = await get_url_from_api(url, httpx_client)
    locks = api_result.return_value if api_result.ok else {}
    if not locks:
        error = f"Request error getting locks on {net}."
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

    tb_made_up_rows = [
        create_dict_for_tabulator_display_for_plt_locks_global(net, row) for row in locks["data"]
    ]
    total_rows = locks["total_row_count"]  # type: ignore
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


class SortItem(BaseModel):
    field: str
    dir: str


class FilterItem(BaseModel):
    field: str
    type: str
    value: str


class TabulatorRequest(BaseModel):
    page: int = Field(ge=1)
    size: int = Field(ge=1, le=PAGE_SIZE_MAX)
    sort: Optional[list[SortItem]] = []
    filter: Optional[list[FilterItem]] = []


@router.post(
    "/ajax_plt_token_transactions/{net}/{token_id}",
    response_class=HTMLResponse,
)
async def get_plt_transactions_for_tabulator(
    request: Request,
    net: str,
    token_id: str,
    body: TabulatorRequest,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    # recurring: Recurring = Depends(get_recurring),
    tags: dict = Depends(get_labeled_accounts),
):
    """
    Transactions for plt.
    """

    user: SiteUser | None = await get_user_detailsv2(request)

    skip = (body.page - 1) * body.size

    if body.sort and len(body.sort) > 0:
        sort_key = body.sort[0].field
        direction = body.sort[0].dir
    else:
        sort_key = "block_height"
        direction = "desc"

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/{token_id}/transactions/{skip}/{body.size}/{sort_key}/{direction}",
        httpx_client,
    )
    tx_result = api_result.return_value if api_result.ok else None
    if not tx_result:
        error = f"Request error getting transactions for plt at {token_id} on {net}."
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
    else:
        tb_made_up_txs = []
        tx_result_transactions = tx_result["transactions"]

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

                type_additional_info, sender = await classified_tx.transform_for_tabulator(
                    plt_page=True
                )

                tb_made_up_txs.append(
                    create_dict_for_tabulator_display_plt_transactions(
                        net, classified_tx, type_additional_info, sender
                    )
                )
        total_rows = tx_result["total_tx_count"]
        last_page = math.ceil(total_rows / body.size)
        return JSONResponse(
            {
                "data": tb_made_up_txs,
                "last_page": max(1, last_page),
                "last_row": total_rows,
            }
        )


async def show_plt(
    request: Request,
    net: str,
    token_id: str,
):
    """Only for PLTs"""
    user: SiteUser | None = await get_user_detailsv2(request)
    og_title = f"PLT {token_id} on Concordium {net}"

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/{token_id}/info",
        request.app.httpx_client,
    )
    plt_info = api_result.return_value if api_result.ok else None
    plt_info = CCD_TokenInfo(**plt_info) if plt_info else None
    token_notice = (await get_token_notices(request, net)).get(token_id)
    request.state.api_calls = {}
    request.state.api_calls["PLT Info"] = (
        f"{request.app.api_docs_url}/docs#/Protocol-Level%20Token/get_plt_token_info"
    )

    template_dict = {
        "env": request.app.env,
        "request": request,
        "net": net,
        "token_id": token_id,
        "plt_info": plt_info,
        "token_notice": token_notice,
        "user": user,
        "ogp_title": og_title,
        "ogp_url": request.url._url,
        "tx_type_translation_from_python": tx_type_translation_for_js(),
        # "owner_history_list": owner_history_list,
        "plt_locks_feature_visible": net == "devnet",
    }

    return request.app.templates.TemplateResponse(
        request, "tokens/plt/plt_display.html", template_dict
    )


async def show_nft_tag(request: Request, net: str, tag_result: dict):
    """Only for non-fungible tags"""
    user: SiteUser | None = await get_user_detailsv2(request)

    contracts = sorted(
        [
            {"contract_index": CCD_ContractAddress.from_str(c).index, "net": net}
            for c in tag_result["contracts"]
        ],
        key=lambda x: x["contract_index"],
    )
    template_dict = {
        "env": request.app.env,
        "request": request,
        "net": net,
        "user": user,
        "vi": tag_result,
        "contracts": contracts,
    }

    return request.app.templates.TemplateResponse(
        request, "tokens/nft_tag/nft_tag_display.html", template_dict
    )


@router.get("/{net}/tokens/{tag}")
@router.get("/{net}/tokens/{tag}/{token_id_or_address}")  # type:ignore
async def tokens_tag_token_id(
    request: Request,
    net: str,
    tag: str,
    token_id_or_address: Optional[str] = None,
    tags: dict = Depends(get_labeled_accounts),
):
    request.state.api_calls = {}
    request.state.api_calls["PLT Token IDs"] = (
        f"{request.app.api_docs_url}/docs#/Protocol-Level%20Tokens/get_all_plt_tokens_from_node"
    )
    request.state.api_calls["Token Info"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_info_for_token_address"
    )
    request.state.api_calls["Token Tag Info"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_info_for_token_tag"
    )
    request.state.api_calls["Token by Tag and ID"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_token_based_on_token_id"
    )
    request.state.api_calls["Token by Tag"] = (
        f"{request.app.api_docs_url}/docs#/Token/get_token_based_on_token_id_for_token_tag"
    )
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/plt/list-token-ids",
        request.app.httpx_client,
    )
    plts: list[CCD_TokenId] = api_result.return_value if api_result.ok else []  # type: ignore

    if tag in plts:
        return await show_plt(
            request,
            net,
            tag,
        )

    og_title = ""
    if tag == "_":
        splits = token_id_or_address.split("-")
        contract = CCD_ContractAddress.from_str(splits[0])
        contract_index = contract.index
        contract_subindex = contract.subindex
        token_id = splits[1]

        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/token/{contract.index}/{contract.subindex}/{token_id}/info",
            request.app.httpx_client,
        )
        stored_token_address = api_result.return_value if api_result.ok else None
        og_title = f"Token {token_id} from smart contract ({contract.index}, {contract.subindex}) on Concordium {net}"
    else:
        # first request the tag
        # if tag is fungible, continue here.
        # if tag is non-fungible, go to separate function to display NFT tag.
        api_result = await get_url_from_api(
            f"{request.app.api_url}/v2/{net}/token/{tag}/info",
            request.app.httpx_client,
        )
        tag_result = api_result.return_value if api_result.ok else None

        if tag_result and not token_id_or_address:
            if tag_result["token_type"] == "non-fungible":
                print("NFT")
                return await show_nft_tag(request, net, tag_result)

        # continue here with fungible or unknown tag.

        if token_id_or_address:
            # non-fungible token
            token_id = token_id_or_address.lower()
            api_result = await get_url_from_api(
                f"{request.app.api_url}/v2/{net}/token/tag/{tag}/token-id/{token_id}/info",
                request.app.httpx_client,
            )
            stored_token_address = api_result.return_value if api_result.ok else None
            og_title = f"Non-Fungible Token {token_id} from {tag} on Concordium {net}"
        else:
            # fungible token
            token_id = ""
            api_result = await get_url_from_api(
                f"{request.app.api_url}/v2/{net}/token/tag/{tag}/info",
                request.app.httpx_client,
            )
            stored_token_address = api_result.return_value if api_result.ok else None
            og_title = f"Fungible Token {tag} on Concordium {net}"
        if stored_token_address:
            contract = CCD_ContractAddress.from_str(stored_token_address["contract"])
            contract_index = contract.index
            contract_subindex = contract.subindex
        else:
            contract_index = 0
            contract_subindex = 0
            if not stored_token_address:
                if not token_id_or_address:
                    error = f"Can't find the token at {tag} on {net}."
                else:
                    error = f"Can't find the token at {tag}-{token_id_or_address} on {net}."
                return request.app.templates.TemplateResponse(
                    request,
                    "base/error.html",
                    {
                        "request": request,
                        "error": error,
                        "env": environment,
                        "net": net,
                    },
                )

    # A notice belongs to a tag (e.g. EUROe), so only the fungible tag page
    # shows it, not a single token address under some contract.
    token_notice = (
        (await get_token_notices(request, net)).get(tag)
        if tag != "_" and not token_id_or_address
        else None
    )
    return await show_token_address(
        request,
        net,
        stored_token_address,
        contract_index,
        contract_subindex,
        token_id,
        tags,
        og_title,
        token_notice,
    )


@router.get(
    "/ajax_cis2_tokens/{net}/{contract_index}/{contract_subindex}/{token_id}",
    response_class=HTMLResponse,
)
async def get_cis2_token_holders_paginated(
    request: Request,
    net: str,
    contract_index: int,
    contract_subindex: int,
    token_id: str,
    page: int = Query(ge=1),
    size: int = Query(ge=1, le=PAGE_SIZE_MAX),
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
    tags: dict = Depends(get_labeled_accounts),
    # recurring: Recurring = Depends(get_recurring),
):
    user: SiteUser | None = await get_user_detailsv2(request)
    skip = (page - 1) * size
    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/{contract_index}/{contract_subindex}/{token_id}/info",
        request.app.httpx_client,
    )
    stored_token_address: dict | None = api_result.return_value if api_result.ok else None

    api_result = await get_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/{contract_index}/{contract_subindex}/{token_id}/holders/{skip}/{size}",
        httpx_client,
    )
    current_holders_with_ids = api_result.return_value["current_holders"] if api_result.ok else None
    total_rows = api_result.return_value["total_count"] if api_result.ok else 0
    if current_holders_with_ids is None and not api_result.ok:
        error = f"Request error getting holders for token at {token_id} on {net}."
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

    current_holders = []
    for holder in current_holders_with_ids:
        if "-" in holder["account_address_canonical"]:
            address_to_lookup = holder["account_address_canonical"].split("-")[1]
        else:
            address_to_lookup = holder["account_address_canonical"]
        holder.update({"account_index": from_address_to_index(address_to_lookup, net, request.app)})
        current_holders.append(holder)

    tb_made_up_rows = []
    token_decimals = 0
    if stored_token_address:
        md = stored_token_address.get("token_metadata")
        vi = stored_token_address.get("verified_information")
        if not md:
            if not vi:
                token_decimals = 0
            else:
                token_decimals = vi.get("decimals", 0)

        else:
            token_decimals = md.get("decimals", 0)

    for row in current_holders:
        sender = account_link(
            row["account_address"],
            net,
            user=user,
            tags=tags,
            app=request.app,
        )
        tb_made_up_rows.append(
            create_dict_for_tabulator_display_for_cis2_token_holders(
                net,
                user,
                request.app,
                tags,
                row,
                sender,
                token_decimals,
                stored_token_address,
            )
        )
    # total_rows = holders["total_row_count"]  # type: ignore
    last_page = math.ceil(total_rows / size)
    return JSONResponse(
        {
            "data": tb_made_up_rows,
            "last_page": max(1, last_page),
            "last_row": total_rows,
        }
    )


def metadata_refresh_message(status_code: int, body) -> str:
    """What replaces "Retry now", from the api's answer to the refresh."""
    if status_code == 200:
        return "Retrying. Reload the page in a minute."
    if status_code == 429:
        detail = body.get("detail") if isinstance(body, dict) else None
        retry_after = detail.get("retry_after") if isinstance(detail, dict) else None
        try:
            at = dt.datetime.fromisoformat(retry_after).astimezone(dt.UTC)
            return f"Retried within the last five minutes. Try again after {at:%H:%M} UTC."
        except (TypeError, ValueError):
            return "Retried within the last five minutes. Try again later."
    return "Could not retry the metadata. Please try again later."


@router.post(
    "/{net}/token/{contract_index}/{contract_subindex}/{token_id}/refresh",
    response_class=HTMLResponse,
)
async def token_metadata_refresh(
    request: Request,
    net: str,
    contract_index: int,
    contract_subindex: int,
    token_id: str,
    httpx_client: httpx.AsyncClient = Depends(get_httpx_client),
):
    """The "Retry now" button next to a metadata error: ask the api, show what it said."""
    token_slug = f"{contract_index}/{contract_subindex}/{token_id}"
    api_result = await post_url_from_api(
        f"{request.app.api_url}/v2/{net}/token/{token_slug}/refresh", httpx_client, None
    )
    return request.app.templates.TemplateResponse(
        request,
        "tokens/generic/token_metadata_refresh.html",
        {
            "env": request.app.env,
            "net": net,
            "token_slug": token_slug,
            "refresh_message": metadata_refresh_message(
                api_result.status_code, api_result.return_value
            ),
        },
    )
