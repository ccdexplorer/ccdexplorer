"""The schema parser against real mainnet modules, parameters and events.

ccdexplorer-schema-parser is a Rust extension; upgrading it (or the pyo3 and
Concordium crates under it) can change how a schema is read without anything
in this repo changing. This pins what the parser produces today for six busy
mainnet contracts, so an upgrade has to reproduce it exactly.

Fixtures, all public chain data collected on 2026-12-26:
- modules/<ref>.wasm.gz: the module sources, gzipped.
- inputs.json: per contract the module ref, version, contract name, its
  methods, and recent calls (function, parameter hex, logged events hex).
- expected.json: every Schema call the site and ms_events_and_impacts make,
  over those inputs, as produced by the 0.1.14 wheel production runs.
"""

import gzip
import json
from pathlib import Path

import pytest

from ccdexplorer.schema_parser import Schema

FIXTURES = Path(__file__).parent / "fixtures"
INPUTS = json.loads((FIXTURES / "inputs.json").read_text())
EXPECTED = {c["index"]: c for c in json.loads((FIXTURES / "expected.json").read_text())}


def _call(fn, *args):
    """A call's result, or the kind of exception it raised -- how the parser
    fails is behaviour too."""
    try:
        return fn(*args)
    except Exception as e:  # noqa: BLE001
        return f"error:{type(e).__name__}"


def _schema(case) -> Schema:
    source = gzip.decompress((FIXTURES / "modules" / f"{case['module_ref']}.wasm.gz").read_bytes())
    return Schema(source, case["version"])


@pytest.fixture(params=INPUTS, ids=lambda c: f"{c['index']}-{c['contract']}")
def case(request):
    return request.param


def test_the_fixtures_cover_real_calls():
    assert len(INPUTS) == 6
    assert sum(len(c["calls"]) for c in INPUTS) >= 40
    assert sum(len(k["events"]) for c in INPUTS for k in c["calls"]) >= 40


def test_the_schema_is_found(case):
    assert _schema(case).schema is not None


def test_contract_level_schema_templates(case):
    s, c, want = _schema(case), case["contract"], EXPECTED[case["index"]]

    assert _call(s.extract_init_param_schema, c) == want["init_param"]
    assert _call(s.extract_init_error_schema, c) == want["init_error"]
    assert _call(s.extract_event_schema, c) == want["event"]


def test_method_schema_templates(case):
    s, c, want = _schema(case), case["contract"], EXPECTED[case["index"]]["methods"]

    for method in case["methods"]:
        got = {
            "receive_param": _call(s.extract_receive_param_schema, c, method),
            "receive_error": _call(s.extract_receive_error_schema, c, method),
            "receive_return": _call(s.extract_receive_return_value_schema, c, method),
        }
        assert got == want[method], method


def test_parameters_parse_as_before(case):
    s, c, want = _schema(case), case["contract"], EXPECTED[case["index"]]["calls"]

    for call, expected in zip(case["calls"], want, strict=True):
        got = _call(s.parameter_to_json, c, call["function"], bytes.fromhex(call["parameter"]))
        assert got == expected["parameter"], f"{call['function']} in {call['tx']}"


def test_events_parse_as_before(case):
    s, c, want = _schema(case), case["contract"], EXPECTED[case["index"]]["calls"]

    for call, expected in zip(case["calls"], want, strict=True):
        got = [_call(s.event_to_json, c, bytes.fromhex(e)) for e in call["events"]]
        assert got == expected["events"], call["tx"]


def test_every_recorded_call_actually_parsed():
    """Guards the fixture itself: a baseline full of errors would make the
    comparison above meaningless."""
    for c in EXPECTED.values():
        for call in c["calls"]:
            assert not isinstance(call["parameter"], str) and call["parameter"] is not None
            for event in call["events"]:
                assert isinstance(event, dict)
