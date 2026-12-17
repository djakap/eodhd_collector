"""Offline acceptance checks for the LITE-003 screening skeleton."""

import ast
import hashlib
import json
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
AS_OF_BAR = "2026-12-11"
SCHEMA_SHA256 = "0e47f3cd752c32cd4f37693338bc4e84b601cc6177d3d79cf070991a632d64db"
QUARANTINE_SHA256 = "c9574cffd5114f0a4434b3941267f8e6b42ab59bff32bdffcf6b24ee6fcd7cf0"
QUARANTINED = ["PBSA.JK", "PPGL.JK", "PSSI.JK", "RDTX.JK"]
SIZING_WARNING = "sizing not computed: risk layer not available (RISK-001)"
INCOMPLETE = "^RUN TIDAK LENGKAP — Screening 1d"


@pytest.fixture
def statements():
    from config.universe import symbol_quarantine_statement, universe_statement

    return universe_statement(), symbol_quarantine_statement()


@pytest.fixture
def engine_run(statements):
    from config.universe import verify_authoritative_universe
    from utils.screening_report import EngineRun, EngineSignal

    universe, quarantine = statements
    symbols = tuple(
        f"{code}.JK"
        for code in verify_authoritative_universe()
        if f"{code}.JK" not in quarantine["symbols"]
    )
    return EngineRun(
        commit="1" * 40,
        execution_model="close_T_open_T1",
        strategies=("fable_donchian", "fable_rsi2"),
        list_sha256_lf=universe["sha256_lf"],
        quarantine_sha256=quarantine["sha256_lf"],
        symbols=symbols,
        last_bar=AS_OF_BAR,
        n_symbols_with_bar=len(symbols),
        n_symbols_failed=0,
        signals=(
            EngineSignal(
                symbols[1], "fable_donchian", "BUY", AS_OF_BAR, 0, 1000, 1000, 950,
                "strategy", ("LOW_LIQUIDITY",),
            ),
            EngineSignal(
                symbols[0], "fable_rsi2", "EXIT", "2026-12-10", 1, 990, 1000, None, None,
            ),
        ),
    )


@pytest.fixture
def screening(monkeypatch):
    from flows import screening_flow

    # Exercise the decorated flow's body without starting a Prefect API.
    monkeypatch.setattr(screening_flow, "get_run_logger", Mock())
    return screening_flow


def _build_report(statements, engine_run):
    from utils.screening_report import build_report

    universe, quarantine = statements
    return build_report(
        as_of_bar=AS_OF_BAR,
        generated_at=datetime(2026, 12, 11, 20, 41, 7, tzinfo=ZoneInfo("Asia/Jakarta")),
        universe=universe,
        quarantine=quarantine,
        requested_strategies=None,
        engine_run=engine_run,
    )


def _read_report(report_dir):
    path = report_dir / "screening" / "1d" / f"{AS_OF_BAR}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_s1_schema_pin_and_drift(tmp_path, monkeypatch):
    from utils import screening_report

    payload = (ROOT / "config" / "screening-report.v1.schema.json").read_bytes()
    assert hashlib.sha256(payload).hexdigest() == SCHEMA_SHA256
    assert screening_report.load_schema()["title"] == "qp.screening-report.v1"
    path = tmp_path / "schema.json"
    path.write_bytes(payload.replace(b"Daily screening", b"daily screening", 1))
    monkeypatch.setattr(screening_report, "SCHEMA_PATH", path)
    with pytest.raises(screening_report.ScreeningReportError, match="hash mismatch"):
        screening_report.load_schema()
    path.unlink()
    with pytest.raises(screening_report.ScreeningReportError):
        screening_report.load_schema()


def test_s2_quarantine_statement_and_drift(tmp_path, monkeypatch):
    from config import universe

    assert universe.symbol_quarantine_statement() == {
        "sha256_lf": QUARANTINE_SHA256,
        "symbols": QUARANTINED,
    }
    path = tmp_path / "symbol_quarantine.json"
    path.write_bytes(universe.SYMBOL_QUARANTINE_PATH.read_bytes().replace(b"PPGL", b"PPGM"))
    monkeypatch.setattr(universe, "SYMBOL_QUARANTINE_PATH", path)
    with pytest.raises(universe.UniverseContractError, match="hash mismatch"):
        universe.symbol_quarantine_statement()


def test_s3_ok_report(statements, engine_run):
    from utils.screening_report import validate_report

    report = _build_report(statements, engine_run)
    validate_report(report)

    assert report["status"] == "OK"
    assert report["universe"]["n_symbols"] == 647
    assert report["universe"]["membership"] == "current_list_only"
    assert report["generated_at"] == "2026-12-11T20:41:07+07:00"
    assert report["warnings"] == [SIZING_WARNING, "parity with the LITE-001 reference run not yet tested"]
    assert report["risk"] is None
    assert report["rejected"] == []
    assert report["signals"] == [
        {
            "symbol": engine_run.symbols[1], "strategy": "fable_donchian", "side": "BUY",
            "signal_bar": AS_OF_BAR, "bars_ago": 0, "signal_close": 1000, "ref_close": 1000,
            "stop": 950, "stop_basis": "strategy", "sizing": None, "flags": ["LOW_LIQUIDITY"],
        },
        {
            "symbol": engine_run.symbols[0], "strategy": "fable_rsi2", "side": "EXIT",
            "signal_bar": "2026-12-10", "bars_ago": 1, "signal_close": 990, "ref_close": 1000,
            "stop": None, "stop_basis": None, "sizing": None, "flags": [],
        },
    ]


def test_s4_partial_missing_bars_completes(monkeypatch, screening, engine_run, tmp_path):
    mock_engine = Mock(return_value=replace(engine_run, n_symbols_with_bar=len(engine_run.symbols) - 3))
    monkeypatch.setattr(screening, "run_engine", mock_engine)

    screening.screening_1d_flow.fn(AS_OF_BAR, ["fable_donchian"], report_dir=tmp_path)

    mock_engine.assert_called_once_with(AS_OF_BAR, ["fable_donchian"])
    report = _read_report(tmp_path)
    assert report["status"] == "PARTIAL"
    assert len(report["signals"]) == 2
    assert report["warnings"] == [
        f"3 symbols had no bar for {AS_OF_BAR}", SIZING_WARNING, "parity with the LITE-001 reference run not yet tested",
    ]


def test_s5_partial_engine_failure_fails_after_writing(monkeypatch, screening, engine_run, tmp_path):
    run = replace(engine_run, n_symbols_failed=2, warnings=("stub warning",))
    monkeypatch.setattr(screening, "run_engine", Mock(return_value=run))

    with pytest.raises(RuntimeError, match=INCOMPLETE + ": 2 symbols failed in the engine"):
        screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path)

    report = _read_report(tmp_path)
    assert report["status"] == "PARTIAL"
    assert len(report["signals"]) == 2
    assert report["warnings"] == [
        "stub warning", "2 symbols failed in the engine", SIZING_WARNING,
        "parity with the LITE-001 reference run not yet tested",
    ]


def test_s6_unwired_engine_fails_after_writing(screening, tmp_path):
    from utils.screening_report import validate_report

    with pytest.raises(RuntimeError, match=INCOMPLETE + ": status FAILED"):
        screening.screening_1d_flow.fn(AS_OF_BAR, ["fable_donchian"], report_dir=tmp_path)

    report = _read_report(tmp_path)
    validate_report(report)
    assert report["status"] == "FAILED"
    assert report["engine"]["commit"] is None
    assert report["strategies"] == ["fable_donchian"]
    assert report["universe"]["n_symbols"] == 647
    assert report["data"] == {
        "last_bar": None,
        "n_symbols_scanned": 0,
        "n_symbols_with_bar": 0,
        "n_symbols_failed": 0,
        "snapshot_sha256": None,
    }
    assert report["signals"] == []
    assert report["warnings"] == [
        "engine error: EngineUnavailable: TRADING_STRATEGY_COMMIT must be a 40-hex commit",
        SIZING_WARNING,
        "parity with the LITE-001 reference run not yet tested",
    ]


@pytest.mark.parametrize("hash_field", ["list_sha256_lf", "quarantine_sha256"])
def test_s7_universe_hash_mismatch(statements, engine_run, hash_field):
    from utils.screening_report import validate_report

    run = replace(engine_run, **{hash_field: "0" * 64}, n_symbols_with_bar=0)
    report = _build_report(statements, run)
    validate_report(report)

    assert report["status"] == "FAILED"
    assert report["signals"] == []
    assert report["warnings"][0].startswith("universe mismatch: ")
    assert hash_field in report["warnings"][0]
    assert report["warnings"][-2:] == [SIZING_WARNING, "parity with the LITE-001 reference run not yet tested"]


def test_s8_no_bar(statements, engine_run):
    from utils.screening_report import validate_report

    report = _build_report(statements, replace(engine_run, n_symbols_with_bar=0, n_symbols_failed=1))
    validate_report(report)

    assert report["status"] == "FAILED"
    assert report["signals"] == []
    assert report["warnings"] == [
        f"no 1d bar for {AS_OF_BAR}", SIZING_WARNING, "parity with the LITE-001 reference run not yet tested",
    ]


def test_s9_atomic_write_and_explicit_rerun(monkeypatch, screening, engine_run, tmp_path):
    from utils import screening_report

    mock_engine = Mock(return_value=engine_run)
    monkeypatch.setattr(screening, "run_engine", mock_engine)
    replace_file = Mock(wraps=screening_report.os.replace)
    monkeypatch.setattr(screening_report.os, "replace", replace_file)
    path = tmp_path / "screening" / "1d" / f"{AS_OF_BAR}.json"

    screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path)
    assert screening_report.report_path(tmp_path, AS_OF_BAR) == path
    source, destination = replace_file.call_args.args
    assert Path(source).parent == path.parent
    assert Path(source) != path
    assert Path(destination) == path
    original = path.read_bytes()
    assert original.endswith(b"\n") and not original.endswith(b"\n\n")
    assert b"\r" not in original
    assert "RESEARCH —".encode("utf-8") in original

    mock_engine.return_value = replace(engine_run, warnings=("rerun",))
    with pytest.raises(FileExistsError):
        screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path)
    assert path.read_bytes() == original
    assert replace_file.call_count == 1

    screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path, rerun=True)
    assert _read_report(tmp_path)["warnings"] == [
        "rerun", SIZING_WARNING, "parity with the LITE-001 reference run not yet tested",
    ]
    assert list(path.parent.iterdir()) == [path]


def test_s10_invalid_report_is_not_written(monkeypatch, screening, statements, engine_run, tmp_path):
    from utils.screening_report import ScreeningReportError, validate_report

    report = _build_report(statements, engine_run)
    report["label"] = "invalid label"
    with pytest.raises(ScreeningReportError, match="label"):
        validate_report(report)

    monkeypatch.setattr(screening, "run_engine", Mock(return_value=engine_run))
    monkeypatch.setattr(screening, "build_report", Mock(return_value=report))
    with pytest.raises(ScreeningReportError, match="label"):
        screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path)
    assert not list(tmp_path.rglob("*.json"))


def test_s11_active_deployment_entrypoint():
    from prefect.flows import load_flow_from_entrypoint

    deployments = yaml.safe_load((ROOT / "prefect.yaml").read_text(encoding="utf-8"))["deployments"]
    screening, = (deployment for deployment in deployments if deployment["name"] == "screening-1d")
    assert screening["entrypoint"] == "flows/screening_flow.py:screening_1d_flow"
    assert screening["parameters"] == {}
    assert screening["work_pool"] == {"name": "default-agent-pool"}
    assert screening["concurrency_limit"] == {"limit": 1, "collision_strategy": "CANCEL_NEW"}
    assert screening["schedules"] == [
        {"cron": "40 20 * * 1-5", "timezone": "Asia/Jakarta", "active": True},
    ]
    loaded_flow = load_flow_from_entrypoint(screening["entrypoint"], use_placeholder_flow=False)
    assert loaded_flow.fn.__name__ == "screening_1d_flow"


def test_s12_no_engine_or_database_imports():
    forbidden = {"questdb", "psycopg2", "vectorbt", "tradingstrategy", "src"}
    for filename in ("flows/screening_flow.py", "utils/screening_report.py"):
        path = ROOT / filename
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                imports = [node.module] if node.module else [alias.name for alias in node.names]
            else:
                continue
            for name in imports:
                assert name.split(".")[0].lower() not in forbidden, (filename, name)
