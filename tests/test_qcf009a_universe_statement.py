"""Tests for the machine-readable universe capability."""

import hashlib
import json

import pytest

from config import universe


STATEMENT_KEYS = (
    "universe_id",
    "as_of",
    "symbol_count",
    "sha256_lf",
    "membership",
    "point_in_time",
    "bias",
    "bias_note",
)


def test_t1_manifest_declares_current_membership_and_bias():
    manifest = universe.load_manifest()

    assert manifest["membership"] == "current_list_only"
    assert manifest["point_in_time"] == "unsupported"
    assert manifest["bias"] == ["membership", "survivorship"]
    note = manifest["bias_note"]
    assert isinstance(note, str) and "survivorship" in note


def test_t2_statement_returns_only_the_verified_manifest_keys():
    statement = universe.universe_statement()
    manifest = universe.load_manifest()
    normalized = universe.normalize_lf(universe.AUTHORITATIVE_UNIVERSE_PATH.read_bytes())

    assert tuple(statement) == STATEMENT_KEYS
    assert statement == {key: manifest[key] for key in STATEMENT_KEYS}
    assert statement["sha256_lf"] == hashlib.sha256(normalized).hexdigest()
    assert statement["symbol_count"] == 651
    assert statement["universe_id"] == "idx-syariah"


@pytest.mark.parametrize("key", STATEMENT_KEYS)
def test_t3_statement_requires_each_manifest_key_and_accepts_the_full_copy(tmp_path, key):
    manifest = universe.load_manifest()
    candidate = tmp_path / "universe.json"
    candidate.write_text(json.dumps(manifest), encoding="utf-8")
    assert universe.universe_statement(manifest_path=candidate) == {
        key: manifest[key] for key in STATEMENT_KEYS
    }

    del manifest[key]
    candidate.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(universe.UniverseContractError, match=key):
        universe.universe_statement(manifest_path=candidate)


def test_t4_statement_rejects_a_divergent_list(tmp_path):
    normalized = universe.normalize_lf(universe.AUTHORITATIVE_UNIVERSE_PATH.read_bytes())
    lines = normalized.splitlines(keepends=True)
    lines[0] = b"ZZZZ\n"
    candidate = tmp_path / "syariah_stocks.txt"
    candidate.write_bytes(b"".join(lines))

    with pytest.raises(universe.UniverseContractError, match="Universe hash mismatch"):
        universe.universe_statement(list_path=candidate)
