import pytest
from fastapi.routing import APIRoute
import httpx2 as httpx

from conftest import build_test_app
from .hand_picked_routes import (
    SAMPLE_PATH_VALUES,
    SAMPLE_QUERY_PARAMS,
    SAMPLE_JSON_BODIES,
)


ALLOWED_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE"}

# Routes that exist but aren't wired up to any live caller yet, so smoke-testing them
# just burns time on an endpoint nobody hits.
UNUSED_ROUTES = {
    "POST /v2/mainnet/transactions/search/data/0/10",
}

# Routes left out on purpose, and why. Every other route is called. A route
# with a path parameter that had no sample value used to be skipped without a
# word -- 47 of 189 were -- and /v2/{net}/transactions/last/{count} was one of
# them, so nothing noticed it answering every call without a skip with a 500.
# That fed the front page's latest-transactions panel for four and a half hours
# on 2026-12-06.
NOT_SMOKED = {
    "/v2/{net}/misc/ccd-ohlc/{interval}": "asks Kraken, a third party, on every uncached call",
    # The smoke test runs against the live database, and TEST_MONGO_URI can be
    # the writable primary: on 2026-12-27 a smoke run marked a real mainnet
    # module "queued". Covered with mongomock in test_module_reverify.py.
    "/v2/{net}/module/{module_ref}/verify": "writes to the module and queues a docker build",
    # Both queue a real fetch of a url on chain. Covered with fakes in
    # test_token_metadata_refresh.py.
    "/v2/{net}/token/{contract_index}/{contract_subindex}/{token_id}/refresh": "queues a metadata fetch",
    "/v2/{net}/token/{contract_index}/{contract_subindex}/refresh": "redirects to the route above",
}


def extract_path_param_names(route: APIRoute) -> list[str]:
    return [p.name for p in route.dependant.path_params]


def route_requires_body(route: APIRoute) -> bool:
    return bool(route.dependant.body_params)


def list_all_routes(app) -> list[dict]:
    """For diagnostics: list all routes with metadata."""
    rows = []
    for r in app.routes:
        if not isinstance(r, APIRoute):
            continue
        rows.append(
            {
                "path": r.path,
                "methods": sorted((r.methods or []) & ALLOWED_METHODS),  # type: ignore
                "path_params": extract_path_param_names(r),
                "requires_body": route_requires_body(r),
                "include_in_schema": bool(r.include_in_schema),
                "endpoint": f"{r.endpoint.__module__}:{r.endpoint.__name__}",
                "name": r.name,
            }
        )
    return rows


def fill_path(route: APIRoute) -> tuple[str | None, list[str]]:
    """Replace path params using SAMPLE_PATH_VALUES."""
    url = route.path
    missing = []
    for p in route.dependant.path_params:
        if p.name in SAMPLE_PATH_VALUES:
            url = url.replace(f"{{{p.name}}}", str(SAMPLE_PATH_VALUES[p.name]))
        else:
            missing.append(p.name)
    return (None if missing else url), missing


def collect_smoke_cases(app):
    cases = []
    for r in app.routes:
        if not isinstance(r, APIRoute):
            continue
        if r.include_in_schema is False or r.path in NOT_SMOKED:
            continue

        url, missing = fill_path(r)
        if url is None:
            continue  # skip until SAMPLE_PATH_VALUES has the missing param

        for method in r.methods or []:
            if method not in ALLOWED_METHODS:
                continue

            kwargs = {}

            # Attach query params if we have any
            if url in SAMPLE_QUERY_PARAMS:
                kwargs["params"] = SAMPLE_QUERY_PARAMS[url]

            # Attach body if defined
            if url in SAMPLE_JSON_BODIES:
                kwargs["json"] = SAMPLE_JSON_BODIES[url]

            # If it's a POST/PUT/PATCH with no explicit body, use empty {}
            elif method in {"POST", "PUT", "PATCH"}:
                kwargs["json"] = {}

            cases.append((method, url, r, kwargs))
    return cases


def pytest_generate_tests(metafunc):
    if {"method", "url", "kwargs"} <= set(metafunc.fixturenames):
        app = (
            build_test_app()
        )  # if this is a plain function; if it's a fixture, use a builder func instead
        cases = collect_smoke_cases(app)  # -> [(method, url, route, kwargs), ...]
        assert cases, "No testable routes found — extend SAMPLE_PATH_VALUES."

        ids = [f"{m} {u}" for (m, u, _r, kw) in cases]
        params = [
            pytest.param(m, u, kw, marks=pytest.mark.skip(reason="route not in use yet"))
            if test_id in UNUSED_ROUTES
            else (m, u, kw)
            for (m, u, _r, kw), test_id in zip(cases, ids)
        ]

        metafunc.parametrize("method,url,kwargs", params, ids=ids)


def test_every_route_is_smoke_tested():
    """A route the smoke test cannot fill in is a route it never calls."""
    app = build_test_app()
    routes = {r.path: r for r in app.routes if isinstance(r, APIRoute) and r.include_in_schema}

    unfilled = {
        path: fill_path(route)[1]
        for path, route in routes.items()
        if path not in NOT_SMOKED and fill_path(route)[1]
    }

    assert not unfilled, (
        "Give these parameters a value in hand_picked_routes.SAMPLE_PATH_VALUES, "
        f"or list the route in NOT_SMOKED with the reason: {unfilled}"
    )
    assert set(NOT_SMOKED) <= set(routes), "NOT_SMOKED names a route that no longer exists"


@pytest.mark.asyncio(loop_scope="session")
async def test_smoke(client: httpx.AsyncClient, method, url, kwargs):
    resp = await client.request(method, url, **(kwargs or {}))
    assert resp.status_code < 500, f"{method} {url} → {resp.status_code} ({resp.text[:200]})"


# @pytest.mark.asyncio
# async def test__print_routes_inventory(test_app):
#     rows = list_all_routes(test_app)
#     print("\n--- ROUTES INVENTORY ---")
#     for row in rows:
#         print(
#             f"{','.join(row['methods']):<18} {row['path']:<40} "
#             f"params={row['path_params']} body={row['requires_body']} "
#             # f"name={row['name']} endpoint={row['endpoint']} "
#             # f"schema={row['include_in_schema']}"
#         )
#     from ccdexplorer.ccdexplorer_api.app.state_getters import get_api_keys

#     print("Resolved module:", get_api_keys.__module__)  # use this in monkeypatch
