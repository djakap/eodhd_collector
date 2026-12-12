"""Build, validate and atomically publish daily screening reports."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator, ValidationError

from config.universe import verify_authoritative_universe


SCHEMA_PATH = Path(__file__).resolve().parents[1] / "config" / "screening-report.v1.schema.json"
SCHEMA_SHA256 = "0e47f3cd752c32cd4f37693338bc4e84b601cc6177d3d79cf070991a632d64db"
JAKARTA = ZoneInfo("Asia/Jakarta")
REPORT_LABEL = "RESEARCH — belum tervalidasi, bukan sinyal untuk dieksekusi"
SIZING_WARNING = "sizing not computed: risk layer not available (RISK-001)"
PARITY_WARNING = "parity with the LITE-001 reference run not yet tested"


@dataclass(frozen=True)
class EngineSignal:
    symbol: str
    strategy: str
    side: str
    signal_bar: str
    bars_ago: int
    signal_close: float
    ref_close: float
    stop: float | None
    stop_basis: str | None
    flags: tuple[str, ...] = ()


@dataclass(frozen=True)
class EngineRun:
    commit: str
    execution_model: str
    strategies: tuple[str, ...]
    list_sha256_lf: str
    quarantine_sha256: str
    symbols: tuple[str, ...]
    last_bar: str | None
    n_symbols_with_bar: int
    n_symbols_failed: int
    signals: tuple[EngineSignal, ...]
    warnings: tuple[str, ...] = ()
    risk: dict | None = None
    sized: tuple[dict, ...] = ()
    rejected: tuple[dict, ...] = ()


class EngineUnavailable(RuntimeError):
    """The screening engine cannot be run."""


class ScreeningReportError(ValueError):
    """The screening report or its schema is invalid."""


def load_schema() -> dict:
    try:
        payload = SCHEMA_PATH.read_bytes()
    except OSError as error:
        raise ScreeningReportError(f"Could not read report schema {SCHEMA_PATH}: {error}") from error

    actual_hash = hashlib.sha256(payload).hexdigest()
    if actual_hash != SCHEMA_SHA256:
        raise ScreeningReportError(
            f"Report schema hash mismatch for {SCHEMA_PATH}: expected {SCHEMA_SHA256}, got {actual_hash}"
        )
    return json.loads(payload)


def validate_report(report: dict) -> None:
    try:
        Draft202012Validator(load_schema()).validate(report)
    except ValidationError as error:
        raise ScreeningReportError(f"Invalid report at {error.json_path}: {error.message}") from error


def _engine_outcome(
    run: EngineRun, as_of_bar: str, list_sha256_lf: str, quarantine_sha256: str
) -> tuple[str, list[str]]:
    mismatches = []
    if run.list_sha256_lf != list_sha256_lf:
        mismatches.append("list_sha256_lf")
    if run.quarantine_sha256 != quarantine_sha256:
        mismatches.append("quarantine_sha256")
    if mismatches:
        return "FAILED", [f"universe mismatch: {', '.join(mismatches)}"]
    if run.n_symbols_with_bar == 0:
        return "FAILED", [f"no 1d bar for {as_of_bar}"]

    warnings = []
    if run.n_symbols_failed > 0:
        warnings.append(f"{run.n_symbols_failed} symbols failed in the engine")
    missing_bars = len(run.symbols) - run.n_symbols_with_bar
    if missing_bars > 0:
        warnings.append(f"{missing_bars} symbols had no bar for {as_of_bar}")
    return ("PARTIAL" if warnings else "OK"), warnings


def _signal_fields(signal: EngineSignal) -> dict:
    if (signal.stop is None) != (signal.stop_basis is None):
        raise ScreeningReportError(f"Signal stop and stop_basis must be paired for {signal.symbol}")
    return {
        "symbol": signal.symbol,
        "strategy": signal.strategy,
        "side": signal.side,
        "signal_bar": signal.signal_bar,
        "bars_ago": signal.bars_ago,
        "signal_close": signal.signal_close,
        "ref_close": signal.ref_close,
        "stop": signal.stop,
        "stop_basis": signal.stop_basis,
        "sizing": None,
        "flags": list(signal.flags),
    }


def _sized_signal_fields(run: EngineRun) -> list[dict]:
    by_key = {(signal.symbol, signal.strategy): signal for signal in run.signals}
    signals = []
    for item in run.sized:
        key = (item["symbol"], item["strategy"])
        if key not in by_key:
            raise ScreeningReportError(f"sized item has no matching signal: {key!r}")
        fields = _signal_fields(by_key[key])
        fields.update({name: item[name] for name in ("stop", "stop_basis", "sizing", "flags")})
        signals.append(fields)
    return signals


def build_report(
    *,
    as_of_bar: str,
    generated_at: datetime,
    universe: dict,
    quarantine: dict,
    requested_strategies: list[str] | None,
    engine_run: EngineRun | None = None,
    engine_error: Exception | None = None,
) -> dict:
    if (engine_run is None) == (engine_error is None):
        raise ScreeningReportError("Exactly one of engine_run and engine_error is required")
    if generated_at.utcoffset() is None:
        raise ScreeningReportError("generated_at must be timezone-aware")

    quarantined = quarantine["symbols"]
    signals = []
    risk = None
    rejected = []
    if engine_run is None:
        status = "FAILED"
        warnings = [f"engine error: {type(engine_error).__name__}: {engine_error}"]
        commit = None
        execution_model = "close_T_open_T1"
        strategies = list(requested_strategies or [])
        authoritative_codes = set(verify_authoritative_universe())
        quarantined_codes = {symbol.removesuffix(".JK") for symbol in quarantined}
        n_symbols = universe["symbol_count"] - len(authoritative_codes & quarantined_codes)
        last_bar = None
        n_symbols_scanned = n_symbols_with_bar = n_symbols_failed = 0
    else:
        status, outcome_warnings = _engine_outcome(
            engine_run, as_of_bar, universe["sha256_lf"], quarantine["sha256_lf"]
        )
        warnings = [*engine_run.warnings, *outcome_warnings]
        commit = engine_run.commit
        execution_model = engine_run.execution_model
        strategies = list(engine_run.strategies)
        n_symbols = n_symbols_scanned = len(engine_run.symbols)
        last_bar = engine_run.last_bar
        n_symbols_with_bar = engine_run.n_symbols_with_bar
        n_symbols_failed = engine_run.n_symbols_failed
        if status != "FAILED":
            risk = engine_run.risk
            if risk is None:
                signals = [_signal_fields(signal) for signal in engine_run.signals]
            else:
                signals = _sized_signal_fields(engine_run)
                rejected = list(engine_run.rejected)

    if risk is None:
        warnings.append(SIZING_WARNING)
    warnings.append(PARITY_WARNING)

    return {
        "schema": "qp.screening-report.v1",
        "as_of_bar": as_of_bar,
        "interval": "1d",
        "generated_at": generated_at.astimezone(JAKARTA).isoformat(timespec="seconds"),
        "status": status,
        "label": REPORT_LABEL,
        "execution_model": execution_model,
        "engine": {"repo": "tradingStrategy", "commit": commit},
        "strategies": strategies,
        "universe": {
            "list_sha256_lf": universe["sha256_lf"],
            "n_symbols_list": universe["symbol_count"],
            "n_symbols": n_symbols,
            "membership": universe["membership"],
            "point_in_time": universe["point_in_time"],
            "quarantine_sha256": quarantine["sha256_lf"],
            "n_quarantined": len(quarantined),
            "quarantined": list(quarantined),
        },
        "data": {
            "last_bar": last_bar,
            "n_symbols_scanned": n_symbols_scanned,
            "n_symbols_with_bar": n_symbols_with_bar,
            "n_symbols_failed": n_symbols_failed,
            "snapshot_sha256": None,
        },
        "risk": risk,
        "signals": signals,
        "rejected": rejected,
        "warnings": warnings,
    }


def report_path(report_dir: str | Path, as_of_bar: str) -> Path:
    try:
        day = date.fromisoformat(as_of_bar)
    except (TypeError, ValueError) as error:
        raise ScreeningReportError("as_of_bar must be a date in YYYY-MM-DD format") from error
    if day.isoformat() != as_of_bar:
        raise ScreeningReportError("as_of_bar must be a date in YYYY-MM-DD format")
    return Path(report_dir) / "screening" / "1d" / f"{as_of_bar}.json"


def write_report(report: dict, report_dir: str | Path, rerun: bool = False) -> Path:
    path = report_path(report_dir, report["as_of_bar"])
    path.parent.mkdir(parents=True, exist_ok=True)

    # Keep the existence check and replacement in one critical section for local writers.
    directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        if not rerun and os.path.lexists(path):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), path)

        temporary = NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="\n", dir=path.parent,
            prefix=f".{path.name}.", suffix=".tmp", delete=False,
        )
        try:
            with temporary:
                json.dump(report, temporary, ensure_ascii=False, indent=2, allow_nan=False)
                temporary.write("\n")
                os.fchmod(temporary.fileno(), 0o644)
            os.replace(temporary.name, path)
        finally:
            Path(temporary.name).unlink(missing_ok=True)
    finally:
        os.close(directory_fd)
    return path
