"""Offline acceptance checks for OPS-001's schedules and nightly notice."""

from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import UUID

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
WIB = "Asia/Jakarta"
CRONS = {
    "questdb-backup": "5 8 * * 1",
    "backup-copy": "40 8 * * 1",
    "fundamentals-sweep": "0 10 * * 6",
    "valuation-snapshot": "20 8 * * 1-5",
    "nightly-data-check": "35 20 * * 1-5",
    "screening-1d": "40 20 * * 1-5",
    "yfinance-price-update": "35 16 * * 1-5",
    "yfinance-price-verify": "0 20 * * 1-5",
    "intraday-live": "20 9-16 * * 1-5",
    "yfinance-actions": "5 8 * * 2",
}
# Rev 4.1 § 11: observed maxima, except the two owner-approved medians and
# the healthy nightly duration (aborted nightly runs distort its observed maximum).
DURATIONS = {
    "questdb-backup": (28.6, "max"),
    "yfinance-actions": (28.0, "max"),
    "valuation-snapshot": (17.9, "max"),
    "backup-copy": (0.0, "max"),
    "intraday-live": (8.3, "max"),
    "nightly-data-check": (3.6, "healthy"),
    "screening-1d": (0.8, "max"),
    "yfinance-price-update": (28.4, "median"),
    "yfinance-price-verify": (28.4, "median"),
}
PARAMETERS_AT_BASE = {
    "daily-full": {
        "stocks_file": "config/syariah_stocks.txt", "collect_price": True,
        "collect_actions": True, "intraday_days": 120, "skip_intraday": False,
        "skip_validation": True, "update_mode": False, "skip_duplicate_check": False,
    },
    "daily-update": {
        "stocks_file": "config/syariah_stocks.txt", "update_window": 7, "skip_intraday": False,
    },
    "questdb-backup": {"keep_local_backups": 3, "deep_check": True},
    "gap-check": {
        "stocks_file": "config/syariah_stocks.txt", "max_gap_days": 1,
        "lookback_days": 7, "skip_intraday": False,
    },
    "test-run": {
        "stocks_file": "config/syariah_stocks.txt", "collect_price": True,
        "collect_actions": True, "intraday_days": 30, "skip_intraday": True,
        "skip_validation": True, "update_mode": False, "skip_duplicate_check": True,
        "limit": 5,
    },
    "backup-copy": {"latest_only": True},
    "data-quality": {
        "stocks_file": "config/syariah_stocks.txt", "lookback_days": 7,
        "spike_threshold": 0.5, "warn_partition_mb": 200, "run_cleanup": True,
        "run_ohlc": True, "run_symbols": True, "run_partitions": True,
    },
    "fundamentals-sweep": {
        "stocks_file": "config/syariah_stocks.txt", "include_profiles": True, "include_analyst": True,
    },
    "valuation-snapshot": {"stocks_file": "config/syariah_stocks.txt"},
    "data-audit": {},
    "nightly-data-check": {"stocks_file": "config/syariah_stocks.txt"},
    "screening-1d": {},
    "yfinance-price-backfill": {"stocks_file": "config/syariah_stocks.txt", "skip_intraday": False},
    "yfinance-price-update": {
        "stocks_file": "config/syariah_stocks.txt", "update_window": 7, "skip_intraday": False,
    },
    "intraday-live": {"stocks_file": "config/syariah_stocks.txt"},
    "yfinance-actions": {"stocks_file": "config/syariah_stocks.txt"},
    "bulk-eod": {"exchange": "JK", "collect_eod": True, "collect_actions": True},
}
ALLOWED_PATHS = {
    "prefect.yaml",
    "flows/nightly_check_flow.py",
    "docker-compose.yml",
    "tests/test_ops001_schedules.py",
    "tests/test_backup_verification.py",
}
SCHEDULER_ENV = {
    "PREFECT_SERVER_SERVICES_SCHEDULER_MIN_RUNS=1",
    "PREFECT_SERVER_SERVICES_SCHEDULER_MIN_SCHEDULED_TIME=PT0S",
}


def _yaml(name):
    return (ROOT / name).read_text(encoding="utf-8")


@pytest.fixture
def deployments():
    rows = yaml.safe_load(_yaml("prefect.yaml"))["deployments"]
    by_name = {row["name"]: row for row in rows}
    assert len(by_name) == len(rows)
    return by_name


def _cron_values(field, maximum):
    if field == "*":
        return set(range(maximum + 1))
    values = set()
    for item in field.split(","):
        first, _, last = item.partition("-")
        lower, upper = int(first), int(last or first)
        assert 0 <= lower <= upper <= maximum
        values.update(range(lower, upper + 1))
    return values


def _check_windows(deployments):
    assert {name for name, (_, kind) in DURATIONS.items() if kind == "median"} == {
        "yfinance-price-update", "yfinance-price-verify",
    }
    found = set()
    for name, deployment in deployments.items():
        for schedule in deployment.get("schedules", []):
            if not schedule["active"]:
                continue
            assert schedule["timezone"] == WIB
            minute, hour, day, month, weekday = schedule["cron"].split()
            assert (day, month) == ("*", "*")
            assert _cron_values(weekday, 7) <= {1, 2, 3, 4, 5}, name
            assert name in DURATIONS, f"missing duration for {name}"
            found.add(name)
            duration, _ = DURATIONS[name]
            for h in _cron_values(hour, 23):
                for m in _cron_values(minute, 59):
                    start = h * 60 + m
                    if 8 * 60 <= start < 17 * 60 + 30:
                        cut_off = 9 * 60 if start < 9 * 60 else 17 * 60 + 15
                    else:
                        assert 20 * 60 <= start < 21 * 60, f"{name} outside online window"
                        cut_off = 20 * 60 + 55
                    assert start + duration < cut_off, f"{name} misses cut-off"
    assert found == set(DURATIONS)


def test_t1_weekday_windows_and_cutoffs(deployments):
    _check_windows(deployments)


def test_t2_expected_crons_timezones_and_activation(deployments):
    for name, cron in CRONS.items():
        schedule, = deployments[name]["schedules"]
        assert schedule["cron"] == cron, name
        assert schedule["timezone"] == WIB, name
        assert schedule["active"] is (name != "fundamentals-sweep"), name
    verify = deployments["yfinance-price-verify"]
    assert verify["entrypoint"] == "flows/yfinance_price_flow.py:update_flow"
    assert verify["work_pool"] == {"name": "default-agent-pool"}
    assert verify["concurrency_limit"] == {"limit": 1, "collision_strategy": "CANCEL_NEW"}


def _check_scheduler(compose):
    env = compose["services"]["prefect-server"]["environment"]
    assert SCHEDULER_ENV <= set(env)


def _check_no_inert_setting(prefect_yaml):
    assert "max_scheduled_runs" not in prefect_yaml


def test_t3a_scheduler_declarations_and_controls():
    compose = _yaml("docker-compose.yml")
    _check_scheduler(yaml.safe_load(compose))
    for setting in SCHEDULER_ENV:
        missing = yaml.safe_load(compose)
        missing["services"]["prefect-server"]["environment"].remove(setting)
        with pytest.raises(AssertionError):
            _check_scheduler(missing)

    prefect_yaml = _yaml("prefect.yaml")
    _check_no_inert_setting(prefect_yaml)
    with pytest.raises(AssertionError):
        _check_no_inert_setting(prefect_yaml + "\nmax_scheduled_runs: 1\n")


def _check_parameters(deployments):
    parameters = {name: config["parameters"] for name, config in deployments.items()}
    verify = parameters.pop("yfinance-price-verify")
    assert parameters == PARAMETERS_AT_BASE
    assert verify == {**parameters["yfinance-price-update"], "update_window": 5}


def _check_paths(paths):
    assert set(paths) == ALLOWED_PATHS


def test_t4_parameters_and_path_guard_controls(deployments):
    _check_parameters(deployments)
    changed = deepcopy(deployments)
    changed["yfinance-price-update"]["parameters"]["update_window"] = 5
    with pytest.raises(AssertionError):
        _check_parameters(changed)
    _check_paths(sorted(ALLOWED_PATHS))
    with pytest.raises(AssertionError):
        _check_paths([*ALLOWED_PATHS, "collectors/yfinance_price_collector.py"])


def test_t5_started_inside_but_finished_after_cutoff(deployments):
    late = deepcopy(deployments)
    late["nightly-data-check"]["schedules"][0]["cron"] = "54 20 * * 1-5"
    with pytest.raises(AssertionError, match="nightly-data-check misses cut-off"):
        _check_windows(late)


@pytest.mark.parametrize("state", ["RUNNING", "CRASHED", "missing", "api-error", "COMPLETED"])
def test_t6_nightly_notice_and_summary(state, monkeypatch):
    from flows import nightly_check_flow as nightly

    lookup = Mock(return_value=state == "COMPLETED")
    if state == "api-error":
        lookup.side_effect = ConnectionError("unreachable fixture API")
    healthy = {
        "settled": "2026-11-03", "total": 1, "coverage": 1, "coverage_ratio": 1.0,
        "laggards": [], "missing_entirely": [], "stale_days": 0,
    }
    logger = Mock()
    monkeypatch.setattr(nightly, "get_run_logger", lambda: logger)
    monkeypatch.setattr(nightly, "_verification_completed", lookup)
    monkeypatch.setattr(nightly, "self_heal_wal", lambda: 0)
    monkeypatch.setattr(nightly, "check_partition_readability", lambda: 0)
    monkeypatch.setattr(nightly, "heal_adjustments", lambda: {})
    monkeypatch.setattr(nightly, "check_adjustment_consistency", lambda: 0)
    monkeypatch.setattr(nightly, "quality", lambda _table: {})
    monkeypatch.setattr(nightly, "check_completeness", lambda _path: healthy)
    monkeypatch.setattr(nightly, "heal", lambda _candidates: {"healed": 0})

    assert nightly.nightly_check_flow.fn("fixture") == {
        "settled": "2026-11-03", "coverage": 1, "laggards": 0, "healed": 0,
    }
    lookup.assert_called_once_with()
    if state == "COMPLETED":
        logger.warning.assert_not_called()
    else:
        logger.warning.assert_called_once_with("verifikasi belum selesai")


def test_t6_lookup_filters_deployment_wib_date_and_state(monkeypatch):
    from flows import nightly_check_flow as nightly

    run = SimpleNamespace(expected_start_time=datetime(2026, 12, 1, 18, 35, tzinfo=timezone.utc))
    monkeypatch.setattr(nightly.FlowRunContext, "get", lambda: SimpleNamespace(flow_run=run))
    deployment_id = UUID(int=1)
    client = Mock()
    client.read_deployment_by_name.return_value = SimpleNamespace(id=deployment_id)
    client.read_flow_runs.return_value = [object()]
    context_manager = MagicMock()
    context_manager.__enter__.return_value = client
    get_client = Mock(return_value=context_manager)
    monkeypatch.setattr(nightly, "get_client", get_client)

    assert nightly._verification_completed()
    get_client.assert_called_once_with(sync_client=True)
    client.read_deployment_by_name.assert_called_once_with("yfinance Price Update/yfinance-price-verify")
    query = client.read_flow_runs.call_args.kwargs
    assert query["limit"] == 1
    filters = query["flow_run_filter"]
    assert filters.deployment_id.any_ == [deployment_id]
    assert filters.state.type.any_ == [nightly.StateType.COMPLETED]
    bounds = filters.expected_start_time
    assert bounds.after_ == datetime(2026, 12, 1, 17, tzinfo=timezone.utc)
    assert bounds.before_ == datetime(2026, 12, 2, 16, 59, 59, 999999, tzinfo=timezone.utc)
    client.read_flow_runs.return_value = []
    assert not nightly._verification_completed()


def test_t7_window_tracks_update_window_with_both_controls(monkeypatch):
    from collectors import yfinance_price_collector as collector_module

    last = datetime(2026, 11, 3)
    monkeypatch.setattr(collector_module, "YFinanceClient", Mock())
    monkeypatch.setattr(collector_module, "QuestDBClient", Mock())
    monkeypatch.setattr(collector_module.YFinancePriceCollector, "_last_bar", lambda *_: last)
    starts = []

    for days, expected in ((5, "2026-10-29"), (7, "2026-10-27")):
        collector = collector_module.YFinancePriceCollector(update_mode=True, update_window=days)
        result = collector._window_for("FIXTURE.JK", "d")
        assert result == (expected, None, None)
        assert (last.date() - date.fromisoformat(result[0])).days == days
        starts.append(result[0])

    assert starts[0] != starts[1]
