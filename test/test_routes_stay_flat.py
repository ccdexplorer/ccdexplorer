"""The site and api list every route in app.routes, not a wrapper per router.

From 0.137 FastAPI keeps an included router as one private `_IncludedRouter`
entry in app.routes, building its routes lazily, instead of copying each
APIRoute in. Three loops here walk app.routes and would then quietly find
nothing: the plot warmer (no /plots/ route to warm), the HEAD widening on
image routes (unfurlers lose previews) and the api's operation-id
simplification (generated clients get long names). The api route smoke test
filters app.routes the same way and would pass while calling nothing.

FastAPI is pinned <0.137 for this. Raising the pin means reworking those
loops first; this test is what notices if that is skipped.
"""

from pathlib import Path

import pytest
from fastapi.routing import APIRoute

REPO = Path(__file__).resolve().parent.parent


def _site_app():
    from ccdexplorer.ccdexplorer_site.app.factory import AppSettings, create_app

    project = REPO / "projects" / "ccdexplorer_site"
    return create_app(
        AppSettings(
            static_dir=project / "static",
            templates_dir=project / "templates",
            node_modules_dir=project / "node_modules",
            addresses_dir=project / "addresses",
        )
    )


def _api_app():
    from ccdexplorer.ccdexplorer_api.app.factory import AppSettings, create_app

    project = REPO / "projects" / "ccdexplorer_api"
    return create_app(
        AppSettings(
            static_dir=project / "static",
            templates_dir=project / "templates",
            node_modules_dir=project / "node_modules",
        )
    )


@pytest.fixture(scope="module", params=["site", "api"])
def app(request):
    return _site_app() if request.param == "site" else _api_app()


def test_no_router_is_kept_as_a_wrapper(app):
    wrapped = [type(r).__name__ for r in app.routes if not hasattr(r, "path")]

    assert wrapped == []


def test_routes_from_included_routers_are_listed(app):
    """Both apps define nearly all routes on included routers; a few dozen
    would mean only the app's own routes are visible."""
    api_routes = [r for r in app.routes if isinstance(r, APIRoute)]

    assert len(api_routes) > 100


def test_the_site_plot_warmer_finds_plot_routes():
    from ccdexplorer.ccdexplorer_site.app.utils import plot_image_paths

    assert plot_image_paths(_site_app(), "mainnet")
