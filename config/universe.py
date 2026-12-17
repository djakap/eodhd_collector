"""Versioned contract for the authoritative IDX Syariah universe."""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any


logger = logging.getLogger(__name__)

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
AUTHORITATIVE_UNIVERSE_PATH = Path(__file__).with_name("syariah_stocks.txt")
UNIVERSE_MANIFEST_PATH = Path(__file__).with_name("universe.json")
SYMBOL_QUARANTINE_PATH = Path(__file__).with_name("symbol_quarantine.json")
SYMBOL_QUARANTINE_SHA256_LF = "c9574cffd5114f0a4434b3941267f8e6b42ab59bff32bdffcf6b24ee6fcd7cf0"
SYMBOL_QUARANTINE_COUNT = 4


class UniverseContractError(ValueError):
    """Raised when a versioned universe input cannot be verified."""


def normalize_lf(content: bytes) -> bytes:
    """Return content with CRLF and lone-CR endings normalized to LF."""
    return content.replace(b"\r\n", b"\n").replace(b"\r", b"\n")


def parse_symbols(content: bytes) -> list[str]:
    """Parse bare symbols from already-normalized universe content."""
    return [
        line.strip()
        for line in content.decode("utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]


def load_manifest(path: Path = UNIVERSE_MANIFEST_PATH) -> dict[str, Any]:
    """Load the versioned universe manifest."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def resolve_universe_path(path: str | Path) -> Path:
    """Resolve repository-relative universe paths the same way live flows do."""
    candidate = Path(path)
    if not candidate.is_absolute():
        candidate = REPOSITORY_ROOT / candidate
    return candidate.resolve()


def verify_authoritative_universe(
    list_path: str | Path = AUTHORITATIVE_UNIVERSE_PATH,
    manifest_path: Path = UNIVERSE_MANIFEST_PATH,
) -> list[str]:
    """Verify an authoritative-list candidate against the versioned manifest."""
    resolved = resolve_universe_path(list_path)
    normalized = normalize_lf(resolved.read_bytes())
    symbols = parse_symbols(normalized)
    manifest = load_manifest(manifest_path)
    actual_hash = hashlib.sha256(normalized).hexdigest()

    if actual_hash != manifest.get("sha256_lf"):
        raise UniverseContractError(
            f"Universe hash mismatch for {resolved}: "
            f"expected {manifest.get('sha256_lf')}, got {actual_hash}"
        )
    if len(symbols) != manifest.get("symbol_count"):
        raise UniverseContractError(
            f"Universe count mismatch for {resolved}: "
            f"expected {manifest.get('symbol_count')}, got {len(symbols)}"
        )
    return symbols


def universe_statement(
    list_path: str | Path = AUTHORITATIVE_UNIVERSE_PATH,
    manifest_path: Path = UNIVERSE_MANIFEST_PATH,
) -> dict[str, Any]:
    """Return the reporting fields for a verified authoritative universe."""
    verification_error = None
    try:
        verify_authoritative_universe(list_path, manifest_path)
    except UniverseContractError as error:
        # A missing hash or count can also fail verification. Check its key
        # below so the caller gets the missing-key diagnostic.
        verification_error = error
    except (OSError, ValueError, AttributeError) as error:
        raise UniverseContractError(f"Could not verify the authoritative universe ({error})") from error

    try:
        manifest = load_manifest(manifest_path)
    except (OSError, ValueError) as error:
        raise UniverseContractError(f"Could not read the universe manifest ({error})") from error
    if not isinstance(manifest, dict):
        raise UniverseContractError("Universe manifest must be a JSON object")

    keys = (
        "universe_id",
        "as_of",
        "symbol_count",
        "sha256_lf",
        "membership",
        "point_in_time",
        "bias",
        "bias_note",
    )
    for key in keys:
        if key not in manifest:
            raise UniverseContractError(f"Universe manifest is missing {key}") from verification_error
    if verification_error is not None:
        raise verification_error

    return {key: manifest[key] for key in keys}


def symbol_quarantine_statement() -> dict[str, Any]:
    """Return the pinned quarantine hash and its symbol codes."""
    try:
        normalized = normalize_lf(SYMBOL_QUARANTINE_PATH.read_bytes())
    except OSError as error:
        raise UniverseContractError(f"Could not read the symbol quarantine ({error})") from error

    actual_hash = hashlib.sha256(normalized).hexdigest()
    if actual_hash != SYMBOL_QUARANTINE_SHA256_LF:
        raise UniverseContractError(
            f"Symbol quarantine hash mismatch for {SYMBOL_QUARANTINE_PATH}: "
            f"expected {SYMBOL_QUARANTINE_SHA256_LF}, got {actual_hash}"
        )

    entries = json.loads(normalized)["symbols"]
    if len(entries) != SYMBOL_QUARANTINE_COUNT:
        raise UniverseContractError(
            f"Symbol quarantine count mismatch for {SYMBOL_QUARANTINE_PATH}: "
            f"expected {SYMBOL_QUARANTINE_COUNT}, got {len(entries)}"
        )
    return {"sha256_lf": actual_hash, "symbols": [entry["symbol"] for entry in entries]}


def load_universe(path: str | Path) -> list[str]:
    """Load a universe, verifying only the authoritative path (D3)."""
    resolved = resolve_universe_path(path)
    if resolved == AUTHORITATIVE_UNIVERSE_PATH.resolve():
        return verify_authoritative_universe(resolved)

    logger.warning(
        "NON-AUTHORITATIVE UNIVERSE: custom list %s is not verified",
        resolved,
    )
    return parse_symbols(normalize_lf(resolved.read_bytes()))
