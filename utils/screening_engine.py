"""Run the screening engine in its own Python environment."""

import json
import math
import os
import re
import subprocess
from pathlib import Path

from config.universe import symbol_quarantine_statement, universe_statement, verify_authoritative_universe
from utils.screening_report import EngineRun, EngineSignal, EngineUnavailable


ENGINE_ENTRY = Path(__file__).resolve().parents[1] / "scripts" / "screening_engine_entry.py"
ENGINE_TIMEOUT_S = 1500
EQUITY_FILE = "/opt/quant-platform-lite/config/equity.yaml"


def _result_sequence(result, name):
    value = result[name]
    if not isinstance(value, list):
        raise TypeError(f"{name} must be a list")
    return tuple(value)


def _engine_result(stdout, commit, symbols, universe, quarantine):
    try:
        result = json.loads(stdout)
    except ValueError as error:
        raise EngineUnavailable("engine stdout is not a JSON object") from error
    if not isinstance(result, dict):
        raise EngineUnavailable("engine stdout is not a JSON object")

    try:
        strategies = _result_sequence(result, "strategies")
        warnings = _result_sequence(result, "warnings")
        if not all(isinstance(item, str) for item in (*strategies, *warnings)):
            raise TypeError("strategies and warnings must contain strings")
        signals = tuple(
            EngineSignal(**{**item, "flags": _result_sequence(item, "flags")})
            for item in _result_sequence(result, "signals")
        )
        last_bar = result["last_bar"]
        if last_bar is not None and not isinstance(last_bar, str):
            raise TypeError("last_bar must be a string or null")
        n_with_bar, n_failed = result["n_symbols_with_bar"], result["n_symbols_failed"]
        for count in (n_with_bar, n_failed):
            if type(count) is not int or not 0 <= count <= len(symbols):
                raise ValueError("invalid symbol count")
        risk = result["risk"]
        if risk is not None and not isinstance(risk, dict):
            raise TypeError("risk must be an object or null")
        sized = _result_sequence(result, "sized")
        rejected = _result_sequence(result, "rejected")
        if not all(isinstance(item, dict) for item in (*sized, *rejected)):
            raise TypeError("sized and rejected must contain objects")
        seconds = result["seconds"]
        if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds < 0:
            raise ValueError("seconds must be finite and nonnegative")
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise EngineUnavailable(f"invalid engine result: {error}") from error
    return EngineRun(
        commit, "close_T_open_T1", strategies, universe["sha256_lf"], quarantine["sha256_lf"],
        symbols, last_bar, n_with_bar, n_failed, signals, (*warnings, f"engine seconds: {seconds:.0f}"),
        risk, sized, rejected,
    )


def run_engine(as_of_bar: str, strategies: list[str] | None) -> EngineRun:
    commit = os.environ.get("TRADING_STRATEGY_COMMIT", "")
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None:
        raise EngineUnavailable("TRADING_STRATEGY_COMMIT must be a 40-hex commit")
    try:
        universe = universe_statement()
        quarantine = symbol_quarantine_statement()
        codes = verify_authoritative_universe()
    except (OSError, ValueError) as error:
        raise EngineUnavailable(f"could not verify engine universe: {error}") from error
    quarantined = set(quarantine["symbols"])
    qualified_symbols = sorted(f"{code}.JK" for code in codes)
    symbols = tuple(symbol for symbol in qualified_symbols if symbol not in quarantined)
    payload = {
        "as_of_bar": as_of_bar, "strategies": strategies, "symbols": symbols, "equity_file": EQUITY_FILE,
        "signal_lookback": 3, "history_days": 730, "min_bars": 50, "workers": 4,
    }
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "PYTHONPATH": os.environ.get("TRADING_STRATEGY_PATH", "/opt/tradingStrategy"),
        "QUESTDB_HOST": os.environ.get("QUESTDB_HOST", "127.0.0.1"),
        "QUESTDB_PORT": os.environ.get("QUESTDB_HTTP_PORT", "9000"),
        "TZ": "Asia/Jakarta",
    }
    python = os.environ.get("ENGINE_PYTHON", "/opt/engine-venv/bin/python")
    try:
        process = subprocess.run(
            [python, str(ENGINE_ENTRY)], input=json.dumps(payload), capture_output=True,
            text=True, encoding="utf-8", timeout=ENGINE_TIMEOUT_S, env=env,
        )
    except subprocess.TimeoutExpired as error:
        raise EngineUnavailable(f"engine timeout after {ENGINE_TIMEOUT_S} s") from error
    except (OSError, UnicodeError) as error:
        raise EngineUnavailable(f"could not run engine: {error}") from error
    if process.returncode:
        lines = process.stderr.rstrip().splitlines()
        reason = lines[-1][:300] if lines else "no stderr"
        raise EngineUnavailable(f"engine exit {process.returncode}: {reason}")
    return _engine_result(process.stdout, commit, symbols, universe, quarantine)
