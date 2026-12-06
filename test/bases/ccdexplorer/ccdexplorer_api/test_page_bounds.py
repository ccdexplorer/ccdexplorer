"""Every paged api route refuses a page it cannot serve, before any query.

Fifteen routes took `limit` (or `count`) straight from the path into
`.limit()` and `to_list(length=...)`, so one anonymous request through the
site -- `ajax_last_transactions_own_page?size=1000000000` -- streamed a whole
collection into an api worker. The other twenty-seven did cap it at
REQUEST_LIMIT, but none refused zero, and Mongo reads `.limit(0)` as no limit
at all. Every one now goes through check_page_bounds.
"""

import ast
import importlib
import inspect
import pathlib
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from ccdexplorer.ccdexplorer_api.app.utils import check_page_bounds

ROUTERS = (
    pathlib.Path(__file__).resolve().parents[4] / "bases/ccdexplorer/ccdexplorer_api/app/routers"
)
SIZE_PARAMS = ("limit", "count")
CAP = 500


def _request():
    return SimpleNamespace(app=SimpleNamespace(REQUEST_LIMIT=CAP))


def _paged_routes():
    """(module, function name) for every route that takes a page size."""
    found = []
    for path in sorted(ROUTERS.rglob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            is_route = any(
                isinstance(d, ast.Call)
                and isinstance(d.func, ast.Attribute)
                and d.func.attr in ("get", "post")
                for d in node.decorator_list
            )
            params = [a.arg for a in node.args.args + node.args.kwonlyargs]
            if is_route and any(p in SIZE_PARAMS for p in params):
                module = ".".join(path.relative_to(ROUTERS).with_suffix("").parts)
                found.append(pytest.param(module, node.name, id=f"{module}.{node.name}"))
    return found


PAGED = _paged_routes()


def test_the_survey_found_the_routes():
    """Guards the guard: a scan that finds nothing would pass everything."""
    assert len(PAGED) >= 42


# --- the check itself -------------------------------------------------------


@pytest.mark.parametrize("limit", [1, 25, CAP])
def test_a_page_the_api_can_serve_passes(limit):
    check_page_bounds(_request(), limit, skip=0)


@pytest.mark.parametrize("limit", [0, -1, CAP + 1, 1_000_000_000])
def test_a_page_size_out_of_range_is_refused(limit):
    with pytest.raises(HTTPException) as refused:
        check_page_bounds(_request(), limit)
    assert refused.value.status_code == 400
    assert str(CAP) in refused.value.detail


def test_a_negative_skip_is_refused():
    with pytest.raises(HTTPException) as refused:
        check_page_bounds(_request(), 10, skip=-1)
    assert refused.value.status_code == 400


def test_no_skip_at_all_passes():
    """Some routes take skip as optional, so it arrives as None."""
    check_page_bounds(_request(), 10, skip=None)


# --- every route uses it ------------------------------------------------------


class _Untouchable:
    """Stands in for every dependency: any use of it fails the test loudly."""

    def __getattr__(self, name):
        raise AssertionError(f"the route used a dependency ({name}) before checking the page")

    def __getitem__(self, key):
        raise AssertionError("the route used a dependency before checking the page")


def _arguments(function, size: int, skip: int) -> dict:
    """Every parameter filled: the page bounds as given, the rest untouchable."""
    args = {}
    for name, parameter in inspect.signature(function).parameters.items():
        if name == "request":
            args[name] = _request()
        elif name == "net":
            args[name] = "mainnet"
        elif name in SIZE_PARAMS:
            args[name] = size
        elif name == "skip":
            args[name] = skip
        elif parameter.annotation in (str, "str"):
            args[name] = "x"
        elif parameter.annotation in (int, "int"):
            args[name] = 0
        else:
            args[name] = _Untouchable()
    return args


@pytest.mark.parametrize(("module", "name"), PAGED)
@pytest.mark.parametrize(
    ("size", "skip"),
    [
        pytest.param(0, 0, id="zero-is-no-limit-to-mongo"),
        pytest.param(1_000_000_000, 0, id="a-whole-collection"),
        pytest.param(10, -1, id="negative-skip"),
    ],
)
async def test_every_paged_route_refuses_a_bad_page_before_querying(module, name, size, skip):
    routes = importlib.import_module(f"ccdexplorer.ccdexplorer_api.app.routers.{module}")
    function = getattr(routes, name)
    params = inspect.signature(function).parameters
    if skip < 0 and "skip" not in params:
        pytest.skip("this route takes no skip")

    with pytest.raises(HTTPException) as refused:
        answer = function(**_arguments(function, size, skip))
        if inspect.isawaitable(answer):
            await answer

    assert refused.value.status_code == 400


@pytest.mark.parametrize(("module", "name"), PAGED)
async def test_a_route_called_without_skip_gets_past_the_page_check(module, name):
    """The homepage asks for /transactions/last/10 without a skip. Comparing
    the None that arrives with 0 raised a TypeError: a 500 for every visitor.

    Getting past the check shows as the route reaching for its database.
    """
    routes = importlib.import_module(f"ccdexplorer.ccdexplorer_api.app.routers.{module}")
    function = getattr(routes, name)
    params = inspect.signature(function).parameters
    if "skip" not in params or params["skip"].default is not None:
        pytest.skip("this route always gets a skip")
    args = _arguments(function, 10, 0)
    del args["skip"]
    for param_name, param in params.items():
        if param.default is None and param_name != "skip":
            args[param_name] = None

    with pytest.raises(AssertionError, match="used a dependency"):
        answer = function(**args)
        if inspect.isawaitable(answer):
            await answer
