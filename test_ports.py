"""Tests for the correspondence-connector organ's typed-ports manifest
(CONNECTORS.md "conformance gains a port check"). Vanilla pytest, stdlib only.

These assert the same four properties ``check_ports.py`` enforces in CI, plus a
couple of finer-grained guards, so a local ``pytest`` run gates the manifest the
same way the conformance Action does.
"""
import importlib.util
import json
from pathlib import Path

import check_ports

ROOT = Path(__file__).parent


def _load(name):
    return json.loads((ROOT / name).read_text())


def test_check_ports_passes():
    ok, report = check_ports.run_checks()
    assert ok, "port-conformance failed:\n" + "\n".join(report)


def test_ports_json_structure():
    ports = _load("ports.json")
    assert isinstance(ports["inputs"], list) and ports["inputs"]
    assert isinstance(ports["outputs"], list) and ports["outputs"]
    for p in ports["inputs"] + ports["outputs"]:
        assert set(p) >= {"name", "type"}
        assert isinstance(p["name"], str) and p["name"]
        assert isinstance(p["type"], str) and p["type"]


def test_every_port_type_in_vocabulary():
    ports = _load("ports.json")
    vocab = set(_load("types.json")["types"].keys())
    for p in ports["inputs"] + ports["outputs"]:
        assert p["type"] in vocab, f"type {p['type']} missing from types.json"


def test_declared_inputs_match_decide_reads():
    """Every declared input name is one decide() actually reads under state."""
    ports = _load("ports.json")
    src = (ROOT / "organ.py").read_text()
    for p in ports["inputs"]:
        name = p["name"]
        assert (f'state.get("{name}"' in src) or (f'state["{name}"]' in src), \
            f"organ.py does not read state['{name}']"


def test_declared_outputs_written_on_every_sample():
    """Every declared output name appears under output on every sample run."""
    ports = _load("ports.json")
    declared = [p["name"] for p in ports["outputs"]]
    spec = importlib.util.spec_from_file_location("organ_mod", ROOT / "organ.py")
    organ = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(organ)
    for s in sorted((ROOT / "samples").glob("*.json")):
        payload = json.loads(s.read_text())
        out = organ.decide(payload.get("state"), payload.get("context"))["output"]
        for name in declared:
            assert name in out, f"{s.name}: output missing '{name}'"


def test_input_names_are_exactly_mailbox():
    """Guard: the single declared input is `mailbox` — the IO-seam envelope. No
    nested MailboxRef field (emails, known_contacts, ...) leaks in as its own
    port."""
    ports = _load("ports.json")
    assert {p["name"] for p in ports["inputs"]} == {"mailbox"}


def test_required_input_is_mailbox():
    ports = _load("ports.json")
    assert {p["name"] for p in ports["inputs"] if p.get("required")} == {"mailbox"}


def test_output_name_is_exactly_items():
    ports = _load("ports.json")
    assert {p["name"] for p in ports["outputs"]} == {"items"}


def test_proposed_io_types_present():
    """The two IO-seam types this organ proposes are vendored in types.json."""
    types = _load("types.json")["types"]
    for name in ("MailboxRef", "DataRows"):
        assert name in types, f"{name} missing from vendored types.json"
        assert types[name].get("_proposed") is True
        assert types[name].get("_proposed_by") == "organ-correspondence-connector"
