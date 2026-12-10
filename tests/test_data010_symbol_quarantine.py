"""Contract tests for the versioned symbol quarantine list."""

import hashlib
import json

from config.universe import AUTHORITATIVE_UNIVERSE_PATH, normalize_lf, parse_symbols


QUARANTINE_PATH = AUTHORITATIVE_UNIVERSE_PATH.with_name("symbol_quarantine.json")
QUARANTINE_SHA256 = "107bb4bcdffdb58a438d94f2b59b22f1d7256f8e138da7fe49d777a88e839555"
QUARANTINED_SYMBOLS = ["PPGL.JK", "PSSI.JK", "RDTX.JK"]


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
