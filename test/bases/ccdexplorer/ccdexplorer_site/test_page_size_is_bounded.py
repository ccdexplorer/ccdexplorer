"""A table page on the site is between 1 and 500 rows, and starts at page 1.

The site took `size` and `page` as bare ints and passed them on to the api
with its internal key, which no rate limit covers: `size=1000000000` asked
the api for a whole collection. The api now refuses such a page itself, but
the site should not send it either -- the largest page any table offers is
500, so nothing larger is a request a person made.
"""

import importlib

import pytest
from annotated_types import Ge, Le
from fastapi.routing import APIRoute
from pydantic import BaseModel

from ccdexplorer.ccdexplorer_site.app.utils import PAGE_SIZE_MAX

ROUTERS = [
    "account",
    "account_pool",
    "account_tab_locks",
    "account_tab_tokens",
    "account_tab_transactions",
    "account_tab_validator",
    "block",
    "home",
    "smart_contract_tab_tokens",
    "smart_contracts",
    "smart_wallets",
    "staking",
    "tokens",
    "tools",
]


def _bounds(field_info) -> tuple[int | None, int | None]:
    ge = next((m.ge for m in field_info.metadata if isinstance(m, Ge)), None)
    le = next((m.le for m in field_info.metadata if isinstance(m, Le)), None)
    return ge, le


def _paging_fields():
    """(where, name, field_info) for every size and page a site route accepts."""
    found = []
    for module_name in ROUTERS:
        module = importlib.import_module(f"ccdexplorer.ccdexplorer_site.app.routers.{module_name}")
        for route in module.router.routes:
            if not isinstance(route, APIRoute):
                continue
            where = f"{module_name}:{route.path}"
            for param in route.dependant.query_params:
                if param.name in ("size", "page"):
                    found.append(
                        pytest.param(param.name, param.field_info, id=f"{where}?{param.name}")
                    )
            for body in route.dependant.body_params:
                model = body.field_info.annotation
                if isinstance(model, type) and issubclass(model, BaseModel):
                    for name in ("size", "page"):
                        if name in model.model_fields:
                            found.append(
                                pytest.param(
                                    name, model.model_fields[name], id=f"{where} body.{name}"
                                )
                            )
    return found


PAGING = _paging_fields()


def test_the_survey_found_the_tables():
    """Guards the guard: a survey that finds nothing passes everything."""
    assert len(PAGING) >= 80


def test_the_cap_is_the_largest_page_a_table_offers():
    assert PAGE_SIZE_MAX == 500


@pytest.mark.parametrize(("name", "field_info"), PAGING)
def test_every_page_is_bounded(name, field_info):
    ge, le = _bounds(field_info)
    assert ge == 1
    if name == "size":
        assert le == PAGE_SIZE_MAX
