"""Offline tests for the screening schedule date and sizing warnings."""

import json
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pendulum
import pytest
from prefect.runtime import flow_run as runtime_flow_run

from scripts.screening_engine_entry import _size_scans
from test_lite003_final import RISK_BLOCK
from test_lite003_screening import AS_OF_BAR, engine_run, screening, statements
from utils.screening_report import JAKARTA, build_report, report_path, validate_report


TUESDAY = pendulum.datetime(2026, 12, 15, 13, 40, tz="UTC")
WEDNESDAY = pendulum.datetime(2026, 12, 16, 13, 40, tz="UTC")
LATE_WALL_TIME = datetime(2026, 12, 16, 8, 3, tzinfo=JAKARTA)
INVALID_STOP_WARNING = "2 signals rejected: invalid_stop"


@pytest.fixture
def mock_engine(screening, engine_run, monkeypatch):
    def run(as_of_bar, strategies):
        return replace(engine_run, last_bar=as_of_bar, signals=())

    engine = Mock(side_effect=run)
    monkeypatch.setattr(screening, "run_engine", engine)
    return engine


@pytest.fixture
def frozen_clock(screening, monkeypatch):
    class FrozenClock(datetime):
        instant = LATE_WALL_TIME

        @classmethod
        def now(cls, tz=None):
            return cls.instant.astimezone(tz)

    monkeypatch.setattr(screening, "datetime", FrozenClock)
    return FrozenClock


@pytest.fixture
def outside_run(monkeypatch):
    monkeypatch.delenv("PREFECT__FLOW_RUN_ID", raising=False)
    monkeypatch.delenv("PREFECT__RUNTIME__FLOW_RUN__SCHEDULED_START_TIME", raising=False)


@pytest.mark.parametrize("scheduled,expected", [
    (TUESDAY, "2026-12-15"),
    (pendulum.datetime(2026, 12, 15, 17, 30, tz="UTC"), "2026-12-16"),
], ids=["same-date", "next-jakarta-date"])
def test_a1_scheduled_time_uses_jakarta_date(screening, scheduled, expected):
    assert screening.scheduled_as_of_bar(scheduled) == expected


def test_a1_naive_timestamp_is_rejected(screening):
    with pytest.raises(ValueError, match="scheduled start time has no time zone"):
        screening.scheduled_as_of_bar(datetime(2026, 12, 15, 20, 40))


def test_a2_late_run_uses_scheduled_date(screening, mock_engine, frozen_clock, monkeypatch, tmp_path):
    monkeypatch.setattr(
        screening, "flow_run", SimpleNamespace(scheduled_start_time=TUESDAY), raising=False,
    )
    screening.screening_1d_flow.fn(None, report_dir=tmp_path)

    mock_engine.assert_called_once_with("2026-12-15", None)
    path = report_path(tmp_path, "2026-12-15")
    assert json.loads(path.read_text(encoding="utf-8"))["as_of_bar"] == "2026-12-15"


def test_a3_explicit_date_never_reads_scheduled_time(screening, mock_engine, monkeypatch, tmp_path):
    class UnreadableSchedule:
        @property
        def scheduled_start_time(self):
            pytest.fail("scheduled_start_time was read for an explicit as_of_bar")

    monkeypatch.setattr(screening, "flow_run", UnreadableSchedule())
    screening.screening_1d_flow.fn(AS_OF_BAR, report_dir=tmp_path)

    mock_engine.assert_called_once_with(AS_OF_BAR, None)
    assert report_path(tmp_path, AS_OF_BAR).is_file()


def test_a4_outside_run_uses_todays_jakarta_date(screening, mock_engine, outside_run, tmp_path):
    before = datetime.now(JAKARTA).date().isoformat()
    screening.screening_1d_flow.fn(None, report_dir=tmp_path)
    after = datetime.now(JAKARTA).date().isoformat()

    if before != after:
        pytest.skip("flow invocation crossed midnight in Jakarta")
    mock_engine.assert_called_once_with(before, None)


@pytest.mark.parametrize("explicit,expected", [
    (None, "as_of_bar=2026-12-15 source=scheduled_start_time scheduled=2026-12-15T13:40:00+00:00"),
    (AS_OF_BAR, "as_of_bar=2026-12-11 source=parameter"),
], ids=["scheduled", "parameter"])
def test_a5_logs_date_source_once(
    screening, mock_engine, frozen_clock, monkeypatch, tmp_path, explicit, expected,
):
    monkeypatch.setattr(
        screening, "flow_run", SimpleNamespace(scheduled_start_time=TUESDAY), raising=False,
    )
    screening.screening_1d_flow.fn(explicit, report_dir=tmp_path)

    messages = [call.args[0] % call.args[1:] for call in screening.get_run_logger.return_value.info.call_args_list]
    assert [message for message in messages if message.startswith("as_of_bar=")] == [expected]


def test_a6_late_and_on_time_runs_write_separate_files(
    screening, mock_engine, frozen_clock, monkeypatch, tmp_path,
):
    schedule = SimpleNamespace(scheduled_start_time=TUESDAY)
    monkeypatch.setattr(screening, "flow_run", schedule, raising=False)
    screening.screening_1d_flow.fn(None, report_dir=tmp_path)

    schedule.scheduled_start_time = WEDNESDAY
    frozen_clock.instant = WEDNESDAY.astimezone(JAKARTA)
    screening.screening_1d_flow.fn(None, report_dir=tmp_path)

    assert [call.args[0] for call in mock_engine.call_args_list] == ["2026-12-15", "2026-12-16"]
    assert report_path(tmp_path, "2026-12-15").is_file()
    assert report_path(tmp_path, "2026-12-16").is_file()


def test_a6_same_report_date_still_collides(
    screening, mock_engine, frozen_clock, outside_run, monkeypatch, tmp_path,
):
    monkeypatch.setattr(runtime_flow_run, "now", lambda _zone: frozen_clock.instant.astimezone(timezone.utc))
    screening.screening_1d_flow.fn(None, report_dir=tmp_path)

    with pytest.raises(FileExistsError):
        screening.screening_1d_flow.fn(None, report_dir=tmp_path)

    assert report_path(tmp_path, "2026-12-16").is_file()


def _warning_from_rejections(reasons):
    rejected = [
        {"symbol": symbol, "strategy": "fable_donchian", "reason": reason}
        for symbol, reason in zip(("AALI.JK", "TLKM.JK", "ASII.JK"), reasons)
    ]
    risk = SimpleNamespace(
        load_equity_config=Mock(return_value=SimpleNamespace(equity_idr=100_000_000)),
        size_signals=Mock(return_value=SimpleNamespace(sized=[])),
        RiskParams=Mock(),
        risk_block=Mock(return_value=RISK_BLOCK),
        to_contract=Mock(return_value=({}, rejected)),
        RiskConfigError=ValueError,
    )
    return _size_scans([], "equity.yaml", risk)[3]


def test_a7_counts_only_invalid_stop_rejections():
    assert _warning_from_rejections(["invalid_stop", "invalid_stop", "liquidity"]) == [INVALID_STOP_WARNING]


def test_a7_liquidity_rejection_has_no_invalid_stop_warning():
    assert _warning_from_rejections(["liquidity"]) == []


def test_a7_sizing_warning_keeps_complete_report_ok(statements, engine_run):
    universe, quarantine = statements
    run = replace(engine_run, risk=RISK_BLOCK, warnings=(INVALID_STOP_WARNING,))
    report = build_report(
        as_of_bar=AS_OF_BAR,
        generated_at=datetime(2026, 12, 11, 20, 41, tzinfo=JAKARTA),
        universe=universe,
        quarantine=quarantine,
        requested_strategies=None,
        engine_run=run,
    )
    validate_report(report)
    assert report["status"] == "OK"
    assert INVALID_STOP_WARNING in report["warnings"]
