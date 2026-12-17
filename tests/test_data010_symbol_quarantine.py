"""Contract tests for the versioned symbol quarantine list."""

import hashlib
import json

from config.universe import AUTHORITATIVE_UNIVERSE_PATH, normalize_lf, parse_symbols


QUARANTINE_PATH = AUTHORITATIVE_UNIVERSE_PATH.with_name("symbol_quarantine.json")
QUARANTINE_SHA256 = "c9574cffd5114f0a4434b3941267f8e6b42ab59bff32bdffcf6b24ee6fcd7cf0"
QUARANTINED_SYMBOLS = ["PBSA.JK", "PPGL.JK", "PSSI.JK", "RDTX.JK"]


def _entries():
    return json.loads(QUARANTINE_PATH.read_text(encoding="utf-8"))["symbols"]


def test_l1_quarantine_list_matches_the_pinned_bytes():
    payload = QUARANTINE_PATH.read_bytes()

    assert hashlib.sha256(payload).hexdigest() == QUARANTINE_SHA256


def test_l2_list_contains_the_decided_symbols_and_metadata():
    entries = _entries()

    assert [entry["symbol"] for entry in entries] == QUARANTINED_SYMBOLS
    for entry in entries:
        for key in ("reason", "reference", "added", "exit_condition"):
            value = entry[key]
            assert isinstance(value, str) and value.strip(), (entry["symbol"], key)


def test_l3_each_quarantined_code_is_in_the_authoritative_universe():
    codes = {entry["symbol"].removesuffix(".JK") for entry in _entries()}
    normalized = normalize_lf(AUTHORITATIVE_UNIVERSE_PATH.read_bytes())

    assert codes <= set(parse_symbols(normalized))
