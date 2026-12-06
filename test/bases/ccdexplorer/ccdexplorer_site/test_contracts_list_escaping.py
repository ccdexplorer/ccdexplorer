"""A contract's name reaches the Smart Contracts list as text, not markup.

The list's Name column is a Tabulator column with `formatter: "html"`, so
whatever the row builder puts in it is inserted as markup. The name is the
module's `init_` export, chosen by whoever deployed it, and an init name may
hold any ASCII punctuation but `.` -- so `<svg/onload=...>` is a legal one.
"""

from types import SimpleNamespace

#: No whitespace and no dot, so it is a legal init name.
NAME_PAYLOAD = "<svg/onload=alert(1)>"
OWNER = "3XSLuJcXg6xEua6iBPnWacc3iWh93yEDMCqX8FbE3RDSbEnT9P"


def _utils():
    """Resolved per call: a full-suite run re-imports the app package."""
    from ccdexplorer.ccdexplorer_site.app import utils

    return utils


def _app():
    return SimpleNamespace(
        api_url="http://api.invalid",
        canonical_addresses={"mainnet": {}},
        addresses_to_indexes={"mainnet": {}},
        schema_cache={"mainnet": {}},
        plt_cache={"mainnet": {}},
    )


def _contract(version: str = "v1") -> dict:
    return {
        "_id": "<9999,0>",
        "module_info": {},
        "source_module": "ab" * 32,
        version: {"owner": OWNER, "name": f"init_{NAME_PAYLOAD}"},
        "tx_deployed": {"block_info": {"slot_time": "2026-12-06T10:00:00+00:00"}},
    }


def test_the_name_is_escaped():
    row = _utils().create_dict_for_tabulator_display_for_contracts(
        "mainnet", _app(), {}, _contract()
    )

    assert NAME_PAYLOAD not in row["name"]
    assert "&lt;svg/onload=alert(1)&gt;" in row["name"]


def test_a_v0_name_is_escaped_too():
    row = _utils().create_dict_for_tabulator_display_for_contracts(
        "mainnet", _app(), {}, _contract("v0")
    )

    assert NAME_PAYLOAD not in row["name"]


def test_the_csv_keeps_the_name_as_it_is():
    """The download field is exported as CSV, where an entity is corruption."""
    row = _utils().create_dict_for_tabulator_display_for_contracts(
        "mainnet", _app(), {}, _contract()
    )

    assert row["name_download"] == NAME_PAYLOAD
