"""Offline acceptance checks for the screening engine adapter."""

import ast
import json
import os
import stat
import subprocess
import sys
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
ENTRY = ROOT / "scripts" / "screening_engine_entry.py"
DAY = "2026-12-11"
COMMIT = "1" * 40
RISK_BLOCK = {
    "equity_idr": 100_000_000, "equity_file_sha256": "0" * 64,
    "risk_per_trade": 0.005, "max_open_risk": 0.03, "max_participation": 0.01,
    "max_positions": 5,
}
SIZING = {
    "lots": 1, "shares": 100, "risk_idr": 4000,
    "adv20_value_idr": 20_000_000_000, "participation": 0.000005,
}
PINS = """numpy==2.3.5
pandas==2.3.3
numba==0.68.1
llvmlite==0.50.0
scipy==1.18.1
pyarrow==26.0.1
PyYAML==6.0.3
requests==2.34.2
python-dateutil==4.0.0
pytz==2026.6
"""


FAKE_LOADER = """
import json
import os
from pathlib import Path

import pandas as pd

cases = json.loads(Path(__file__).with_name("cases.json").read_text())
print("fake loader import")

def load_data(symbol, start, end, *, source, timeframe):
    assert source == "questdb" and timeframe == "1d"
    assert (pd.Timestamp(end) - pd.Timestamp(start)).days == 730
    case = cases.get(symbol, {"load": "missing"})
    action = case.get("load")
    if action == "missing":
        raise ValueError(f"No data found for {symbol} in date range")
    if action == "fetch":
        raise ValueError(f"Failed to fetch data for {symbol}")
    if action == "invalid":
        raise ValueError(f"Invalid ticker: {symbol!r}")
    if action == "error":
        raise RuntimeError("fake query failure")
    if action == "none":
        return None
    if action == "empty":
        return pd.DataFrame()
    if "port" in case:
        assert os.environ["QUESTDB_PORT"] == case["port"]
        assert "QUESTDB_HTTP_PORT" not in os.environ
    rows = case.get("rows", 60)
    dates = pd.date_range(end=case.get("day", end), periods=rows)
    close = range(900, 900 + rows)
    frame = pd.DataFrame({"close": close, "volume": 1_000_000}, index=dates)
    frame.attrs.update(case)
    print(f"fake loader called: {symbol}")
    return frame
"""


FAKE_STRATEGIES = """
from numpy import float64
import pandas as pd

class Strategy:
    def calculate_indicators(self, frame):
        return {}

    def generate_signals(self, frame, indicators):
        if frame.attrs.get("strategy_error"):
            raise ValueError("strategy failed")
        entries = pd.Series(False, index=frame.index)
        for ago in frame.attrs.get("bars_ago", []):
            entries.iloc[-ago - 1] = True
        return entries, None

    def get_stop_loss(self, frame, indicators, position):
        value = frame.attrs.get("stop", 920)
        if value == "raise":
            raise RuntimeError("stop failed")
        if value == "nan":
            return float("nan")
        if value == "numpy":
            return float64(949.994)
        return value

REGISTRY = {"alpha": Strategy, "beta": Strategy}
"""


FAKE_RISK = """
from collections import namedtuple
from types import SimpleNamespace

class RiskConfigError(ValueError):
    pass

class RiskParams:
    pass

SignalInput = namedtuple("SignalInput", "symbol strategy bars_ago ref_close stop atr adv20_value_idr")

def load_equity_config(path):
    if path.endswith("broken.yaml"):
        raise RiskConfigError("fake equity failure")
    return SimpleNamespace(equity_idr=100_000_000)

def atr_last(frame, period):
    assert period == 14
    return 10

def adv_value_last(frame, period):
    assert period == 20
    return 20_000_000_000

def size_signals(inputs, equity_idr):
    assert equity_idr == 100_000_000
    return SimpleNamespace(sized=tuple(inputs), rejected=())

def risk_block(equity, params):
    return RISK_BLOCK

def to_contract(result):
    return ({
        (signal.symbol, signal.strategy): {
            "stop": signal.stop if signal.stop is not None else 900,
            "stop_basis": "strategy" if signal.stop is not None else "atr2x",
            "sizing": SIZING, "flags": [],
        }
        for signal in result.sized
    }, [])
"""


def _fake_engine(root, cases):
    files = {
        "src/__init__.py": "",
        "src/data/loader.py": FAKE_LOADER,
        "src/data/cases.json": json.dumps(cases),
        "src/strategies/__init__.py": FAKE_STRATEGIES,
        "src/risk/__init__.py": f"{FAKE_RISK}\nRISK_BLOCK = {RISK_BLOCK!r}\nSIZING = {SIZING!r}\n",
    }
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    return root


def _entry(root, cases, **changes):
    payload = {
        "as_of_bar": DAY, "strategies": ["alpha"], "symbols": list(cases),
        "equity_file": "/unused/equity.yaml", "signal_lookback": 3, "history_days": 730,
        "min_bars": 50, "workers": 4,
    }
    payload.update(changes)
    return subprocess.run(
        [sys.executable, str(ENTRY)], input=json.dumps(payload), capture_output=True,
        text=True, timeout=15, env={"PATH": os.defpath, "PYTHONPATH": str(_fake_engine(root, cases))},
    )


def _result(process):
    assert process.returncode == 0, process.stderr
    result = json.loads(process.stdout)
    assert isinstance(result, dict)
    assert result["seconds"] >= 0
    return result


def _adapter_env(monkeypatch, engine=None):
    monkeypatch.setenv("ENGINE_PYTHON", sys.executable)
    monkeypatch.setenv("TRADING_STRATEGY_COMMIT", COMMIT)
    monkeypatch.setenv("QUESTDB_HTTP_PORT", "9123")
    if engine is not None:
        monkeypatch.setenv("TRADING_STRATEGY_PATH", str(engine))


def test_e1_entry_happy_path(tmp_path):
    process = _entry(tmp_path, {
        "AALI.JK": {"bars_ago": [1]}, "BBCA.JK": {}, "TLKM.JK": {"day": "2026-12-10"},
    })
    result = _result(process)
    assert "fake loader import" in process.stderr and "fake loader called: AALI.JK" in process.stderr
    assert result["last_bar"] == DAY
    assert result["n_symbols_with_bar"] == 2
    signal, = result["signals"]
    assert (signal["symbol"], signal["bars_ago"], signal["signal_bar"]) == ("AALI.JK", 1, "2026-12-10")
    assert (signal["signal_close"], signal["ref_close"], signal["stop_basis"]) == (958, 959, "strategy")
    assert result["risk"] == RISK_BLOCK
    assert result["sized"] == [
        {"symbol": "AALI.JK", "strategy": "alpha", "stop": 920, "stop_basis": "strategy",
         "sizing": SIZING, "flags": []},
    ]


def test_e2_entry_counts_fetch_and_strategy_errors_separately(tmp_path):
    cases = {action: {"load": action} for action in ("missing", "none", "empty", "fetch", "invalid", "error")}
    cases["STRATEGY.JK"] = {"strategy_error": True}
    result = _result(_entry(tmp_path, cases, strategies=None))
    assert result["strategies"] == ["alpha", "beta"]
    assert result["n_symbols_with_bar"] == 1
    assert result["n_symbols_failed"] == 4
    assert "alpha: 1 symbols raised" in result["warnings"]
    assert "beta: 1 symbols raised" in result["warnings"]


def test_e3_entry_stop_normalization_matches_screener(tmp_path):
    stops = {"RAISE": "raise", "ZERO": 0, "NAN": "nan", "SUBCENT": 0.004, "RAW": 949.999, "NUMPY": "numpy"}
    result = _result(_entry(tmp_path, {
        f"{symbol}.JK": {"bars_ago": [0], "stop": value} for symbol, value in stops.items()
    }))
    signals = {item["symbol"]: item for item in result["signals"]}
    sized = {item["symbol"]: item for item in result["sized"]}
    for symbol in ("RAISE", "ZERO", "NAN", "SUBCENT"):
        assert signals[f"{symbol}.JK"]["stop"] is None
        assert signals[f"{symbol}.JK"]["stop_basis"] is None
    for symbol, expected in (("RAW.JK", 950.0), ("NUMPY.JK", 949.99)):
        assert signals[symbol]["stop"] == sized[symbol]["stop"] == expected
        assert signals[symbol]["stop_basis"] == "strategy"


def test_e4_entry_bar_count_lookback_and_latest_entry(tmp_path):
    result = _result(_entry(tmp_path, {
        "SHORT.JK": {"rows": 49, "bars_ago": [0]},
        "STALE.JK": {"bars_ago": [3]},
        "LATEST.JK": {"rows": 50, "bars_ago": [2, 0]},
    }))
    assert result["n_symbols_with_bar"] == 3
    signal, = result["signals"]
    assert (signal["symbol"], signal["bars_ago"], signal["signal_bar"]) == ("LATEST.JK", 0, DAY)


def test_e5_entry_equity_failure_preserves_signals(tmp_path):
    result = _result(_entry(tmp_path, {"AALI.JK": {"bars_ago": [0]}}, equity_file="/unused/broken.yaml"))
    assert len(result["signals"]) == 1
    assert result["risk"] is None
    assert result["sized"] == result["rejected"] == []
    assert "sizing not computed: RiskConfigError: fake equity failure" in result["warnings"]


def test_e6_entry_unknown_strategy_is_an_error(tmp_path):
    process = _entry(tmp_path, {}, strategies=["unknown"])
    assert process.returncode == 2
    assert process.stdout == ""
    assert "unknown" in process.stderr.splitlines()[-1]


def test_e7_entry_imports_only_allowed_modules():
    def modules(node):
        if isinstance(node, ast.Import):
            return [alias.name for alias in node.names]
        if isinstance(node, ast.ImportFrom):
            return [node.module or ""]
        return []

    entry = ast.parse(ENTRY.read_text(encoding="utf-8"))
    lazy = {
        name for fn in ast.walk(entry) if isinstance(fn, ast.FunctionDef)
        for node in ast.walk(fn) for name in modules(node)
    }
    imported = {name for node in ast.walk(entry) for name in modules(node)}
    assert {"src.data.loader", "src.strategies", "src.risk"} <= lazy
    for name in imported:
        assert name.split(".")[0] in sys.stdlib_module_names or name == "yaml" or name.startswith("src.")
    assert not any(name.startswith("src.") for node in entry.body for name in modules(node))
    flow = ast.parse((ROOT / "flows" / "screening_flow.py").read_text(encoding="utf-8"))
    assert "prefect" in {name for node in ast.walk(flow) for name in modules(node)}


def test_e8_adapter_filters_quarantine_and_passes_identity(monkeypatch, tmp_path):
    from config.universe import symbol_quarantine_statement, universe_statement
    from utils.screening_engine import run_engine

    root = _fake_engine(tmp_path, {"AALI.JK": {"bars_ago": [1], "port": "9123"}})
    _adapter_env(monkeypatch, root)
    run = run_engine(DAY, ["alpha"])
    assert run.symbols == tuple(sorted(run.symbols))
    assert len(run.symbols) == 648
    assert not set(run.symbols) & set(symbol_quarantine_statement()["symbols"])
    assert run.list_sha256_lf == universe_statement()["sha256_lf"]
    assert run.quarantine_sha256 == symbol_quarantine_statement()["sha256_lf"]
    assert run.commit == COMMIT
    assert run.n_symbols_with_bar == 1
    assert run.n_symbols_failed == 0
    assert run.signals[0].symbol == "AALI.JK"
    assert run.warnings[-1].startswith("engine seconds: ")


def test_e9_adapter_reports_process_errors(monkeypatch, tmp_path):
    from utils import screening_engine
    from utils.screening_report import EngineUnavailable

    _adapter_env(monkeypatch)
    monkeypatch.delenv("TRADING_STRATEGY_COMMIT", raising=False)
    with pytest.raises(EngineUnavailable, match="TRADING_STRATEGY_COMMIT"):
        screening_engine.run_engine(DAY, None)
    monkeypatch.setenv("TRADING_STRATEGY_COMMIT", "abc")
    with pytest.raises(EngineUnavailable, match="TRADING_STRATEGY_COMMIT"):
        screening_engine.run_engine(DAY, None)
    monkeypatch.setenv("TRADING_STRATEGY_COMMIT", COMMIT)

    path = tmp_path / "entry.py"
    monkeypatch.setattr(screening_engine, "ENGINE_ENTRY", path)
    monkeypatch.setattr(screening_engine, "ENGINE_TIMEOUT_S", 1)
    for script, message in (
        ("import sys\nprint('first', file=sys.stderr)\nprint('last', file=sys.stderr)\nsys.exit(3)", "engine exit 3: last"),
        ("import time\ntime.sleep(3)", "engine timeout after 1 s"),
        ("print('not JSON')", "JSON"),
        ("print('[]')", "JSON"),
        ("print('{}')", "result"),
    ):
        path.write_text(script, encoding="utf-8")
        with pytest.raises(EngineUnavailable, match=message):
            screening_engine.run_engine(DAY, None)


def _report_inputs():
    from config.universe import symbol_quarantine_statement, universe_statement
    from utils.screening_report import EngineRun, EngineSignal, JAKARTA

    universe, quarantine = universe_statement(), symbol_quarantine_statement()
    signal = EngineSignal("AALI.JK", "alpha", "BUY", DAY, 0, 1000, 1000, 950, "strategy")
    second = replace(signal, symbol="BBCA.JK", bars_ago=1)
    run = EngineRun(
        COMMIT, "close_T_open_T1", ("alpha",), universe["sha256_lf"], quarantine["sha256_lf"],
        ("AALI.JK", "BBCA.JK", "TLKM.JK"), DAY, 3, 0, (signal, second),
    )
    kwargs = {
        "as_of_bar": DAY, "generated_at": datetime(2026, 12, 11, 20, 42, tzinfo=JAKARTA),
        "universe": universe, "quarantine": quarantine, "requested_strategies": None,
    }
    return run, kwargs


def test_e10_report_merges_sizing_and_validates():
    from utils.screening_report import (
        PARITY_WARNING, SIZING_WARNING, ScreeningReportError, build_report, validate_report,
    )

    run, kwargs = _report_inputs()
    sized = tuple(
        {"symbol": symbol, "strategy": "alpha", "stop": 960, "stop_basis": "atr2x",
         "sizing": SIZING, "flags": ["LOW_LIQUIDITY"]}
        for symbol in ("BBCA.JK", "AALI.JK")
    )
    rejected = {"symbol": "TLKM.JK", "strategy": "alpha", "reason": "liquidity"}
    complete = build_report(engine_run=replace(run, risk=RISK_BLOCK, sized=sized, rejected=(rejected,)), **kwargs)
    validate_report(complete)
    assert [signal["symbol"] for signal in complete["signals"]] == ["BBCA.JK", "AALI.JK"]
    assert [signal["bars_ago"] for signal in complete["signals"]] == [1, 0]
    assert all(signal["stop_basis"] == "atr2x" and signal["stop"] == 960 for signal in complete["signals"])
    assert all(signal["sizing"] == SIZING and signal["flags"] == ["LOW_LIQUIDITY"] for signal in complete["signals"])
    assert complete["rejected"] == [rejected]
    assert complete["risk"] == RISK_BLOCK
    assert complete["warnings"] == [PARITY_WARNING]

    unsized = build_report(engine_run=run, **kwargs)
    validate_report(unsized)
    assert [signal["symbol"] for signal in unsized["signals"]] == ["AALI.JK", "BBCA.JK"]
    assert all(signal["sizing"] is None for signal in unsized["signals"])
    assert unsized["warnings"] == [SIZING_WARNING, PARITY_WARNING]

    unmatched = {**sized[0], "symbol": "NONE.JK"}
    with pytest.raises(ScreeningReportError, match="NONE.JK"):
        build_report(engine_run=replace(run, risk=RISK_BLOCK, sized=(unmatched,)), **kwargs)


def test_e11_report_mode_is_readable(tmp_path):
    from utils.screening_report import build_report, write_report

    run, kwargs = _report_inputs()
    path = write_report(build_report(engine_run=run, **kwargs), tmp_path)
    assert stat.S_IMODE(path.stat().st_mode) == 0o644


def test_e12_build_context_pins_and_external_volume():
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "RUN python -m venv /opt/engine-venv" in dockerfile
    assert "/opt/engine-venv/bin/pip install --no-cache-dir -r requirements-engine.txt" in dockerfile
    assert "grep -Eq '^[0-9a-f]{40}$'" in dockerfile
    engine_copies = [line for line in dockerfile.splitlines() if line.startswith("COPY --from=tradingstrategy ")]
    assert engine_copies == [
        "COPY --from=tradingstrategy src/ /opt/tradingStrategy/src/",
        "COPY --from=tradingstrategy trading_app/ /opt/tradingStrategy/trading_app/",
        "COPY --from=tradingstrategy syariah_stocks.txt symbol_quarantine.json /opt/tradingStrategy/",
    ]
    assert "COPY --from=lite config/equity.yaml /opt/quant-platform-lite/config/equity.yaml" in dockerfile
    assert (ROOT / "requirements-engine.txt").read_text(encoding="utf-8") == PINS

    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    worker = compose["services"]["prefect-worker"]
    assert worker["build"]["additional_contexts"] == {
        "tradingstrategy": "../trading_strategy", "lite": "../../quant-platform-lite",
    }
    assert worker["build"]["args"]["TRADING_STRATEGY_COMMIT"] == "${TRADING_STRATEGY_COMMIT:-}"
    assert "screening_reports:/app/reports" in worker["volumes"]
    assert compose["volumes"]["screening_reports"] == {"name": "screening_reports", "external": True}


def test_e13_schedule_stays_inactive():
    prefect = yaml.safe_load((ROOT / "prefect.yaml").read_text(encoding="utf-8"))
    deployment, = (item for item in prefect["deployments"] if item["name"] == "screening-1d")
    schedule, = deployment["schedules"]
    assert schedule["active"] is False


def test_e14_flow_writes_partial_then_fails_on_fetch_error(monkeypatch, tmp_path):
    from config.universe import verify_authoritative_universe
    from flows import screening_flow
    from utils.screening_report import validate_report

    assert {"AALI", "TLKM"} <= set(verify_authoritative_universe())
    root = _fake_engine(tmp_path / "engine", {
        "AALI.JK": {"bars_ago": [0]}, "TLKM.JK": {"load": "fetch"},
    })
    _adapter_env(monkeypatch, root)
    monkeypatch.setattr(screening_flow, "get_run_logger", Mock())
    report_dir = tmp_path / "reports"
    with pytest.raises(RuntimeError, match=": 1 symbols failed in the engine"):
        screening_flow.screening_1d_flow.fn(DAY, ["alpha"], report_dir=report_dir)
    path = report_dir / "screening" / "1d" / f"{DAY}.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    validate_report(report)
    assert report["status"] == "PARTIAL"
    assert report["data"]["n_symbols_failed"] == 1
    signal, = report["signals"]
    assert signal["symbol"] == "AALI.JK" and signal["sizing"] == SIZING
