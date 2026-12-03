import json
from datetime import datetime, timezone

import pytest

from scripts import repair_adjustments as repair
from scripts.check_adjustment_consistency import ScaleRun
from test_repair_adjustments import _ReadOnlyConnection, _ReadOnlyProvider, _gate_rows


def _targets(count=70):
    return [repair.RepairTarget(f"S{index:02d}.JK", ("fixture",), False) for index in range(count)]


def _symbols(targets):
    return [target.symbol for target in targets]


def _night(number):
    return datetime(2026, 11, number, 14, tzinfo=timezone.utc)


def _next_batch(directory, targets):
    attempts, skipped = repair.load_last_attempted(directory)
    assert skipped == 0
    return repair.order_targets(targets, attempts)[:repair.ADJUSTMENT_HEAL_CAP]


def _fake_apply(directory, night, selected, *, fail_at=None):
    """Write the reached prefix, checkpointing each symbol before its attempt."""
    record = {"mode": "nightly", "applied_at": night.isoformat(), "targets": [], "errors": []}
    for index, target in enumerate(selected, start=1):
        item = {"symbol": target.symbol, "status": "in_progress"}
        record["targets"].append(item)
        repair._write_json_record(record, directory, night, "nightly")
        if index == fail_at:
            item.update(status="failed", error="synthetic apply failure")
            record["errors"].append(item["error"])
            repair._write_json_record(record, directory, night, "nightly")
            break
        item["status"] = "complete"
        repair._write_json_record(record, directory, night, "nightly")


def _write_fixture(directory, name, applied_at, *targets):
    payload = {"targets": [{"symbol": symbol, "status": status} for symbol, status in targets]}
    if applied_at is not None:
        payload["applied_at"] = applied_at
    (directory / name).write_text(json.dumps(payload), encoding="utf-8")


def _stub_plan_inputs(monkeypatch, directory):
    monkeypatch.setattr(repair, "ADJUSTMENT_REPAIR_DIR", directory)
    monkeypatch.setattr(repair, "fetch_joined_days", lambda _cursor, _interval: {})
    monkeypatch.setattr(repair, "fetch_stale_actions", lambda _cursor: [])
    monkeypatch.setattr(repair, "series_state", lambda _cursor, _symbol, _interval: (1, "hash"))


def test_t1_never_attempted_come_first():
    targets = _targets()
    attempts = dict.fromkeys(_symbols(targets[:25]), _night(1))

    ordered = repair.order_targets(targets, attempts)

    assert ordered[:25] == targets[25:50]
    assert ordered[45:] == targets[:25]


def test_t2_split_breaks_ties_but_does_not_jump_ahead_of_older_attempts():
    dividend = repair.RepairTarget("A.JK", ("dividend",), False)
    split = repair.RepairTarget("Z.JK", ("split",), True)
    targets = [dividend, split]

    assert repair.order_targets(targets, {}) == [split, dividend]
    assert repair.order_targets(targets, {dividend.symbol: _night(1)}) == [split, dividend]
    assert repair.order_targets(targets, dict.fromkeys(_symbols(targets), _night(1))) == [split, dividend]
    assert repair.order_targets(targets, {dividend.symbol: _night(1), split.symbol: _night(2)}) == targets


def test_t3a_complete_batches_record_every_target_by_the_third_night(tmp_path):
    targets = _targets()
    for night, total in enumerate((25, 50, 70), start=1):
        selected = _next_batch(tmp_path, targets)
        assert len(selected) == 25
        _fake_apply(tmp_path, _night(night), selected)
        attempts, skipped = repair.load_last_attempted(tmp_path)
        assert skipped == 0
        assert set(attempts) == set(_symbols(targets[:total]))


def test_t3b_truncated_batch_rotates_only_the_reached_prefix(tmp_path):
    targets = _targets()
    first = _next_batch(tmp_path, targets)
    _fake_apply(tmp_path, _night(1), first, fail_at=10)
    attempts, skipped = repair.load_last_attempted(tmp_path)
    assert skipped == 0
    assert attempts == dict.fromkeys(_symbols(first[:10]), _night(1))

    second = _next_batch(tmp_path, targets)
    assert second[:15] == first[10:]
    assert second[15:] == targets[25:35]
    _fake_apply(tmp_path, _night(2), second)
    attempts, skipped = repair.load_last_attempted(tmp_path)
    assert skipped == 0
    assert attempts == {
        **dict.fromkeys(_symbols(first[:10]), _night(1)),
        **dict.fromkeys(_symbols(second), _night(2)),
    }
    assert len(attempts) == 35


def test_t3c_planning_failure_without_records_keeps_the_next_order(monkeypatch, tmp_path):
    targets = [repair.RepairTarget(target.symbol, ("split",), True) for target in _targets()]
    _fake_apply(tmp_path, _night(1), _next_batch(tmp_path, targets))
    attempts, skipped = repair.load_last_attempted(tmp_path)
    selected_before_failure = _next_batch(tmp_path, targets)
    _stub_plan_inputs(monkeypatch, tmp_path)
    monkeypatch.setattr(repair, "select_targets", lambda *_args: targets)
    monkeypatch.setattr(repair, "load_stored_1h", lambda _cursor, _symbol: [])
    requested = []

    class RateLimitedProvider:
        def get_price_history(self, symbol, interval, **_kwargs):
            requested.append((symbol, interval))
            raise repair.RateLimitedError("synthetic planning rate limit")

    with pytest.raises(repair.RateLimitedError, match="synthetic planning rate limit"):
        repair.plan_repairs(
            _ReadOnlyConnection(), RateLimitedProvider(), cap=25, today="2026-11-02",
        )

    assert requested == [(targets[25].symbol, "1h")]
    assert _next_batch(tmp_path, targets) == selected_before_failure == targets[25:50]
    assert repair.load_last_attempted(tmp_path) == (attempts, skipped)
    assert len(list(tmp_path.iterdir())) == 1


def test_t3_negative_control_alphabetical_batches_starve_later_targets(tmp_path):
    targets = _targets()
    for night in range(1, 4):
        selected = sorted(targets, key=lambda target: target.symbol)[:repair.ADJUSTMENT_HEAL_CAP]
        _fake_apply(tmp_path, _night(night), selected)

    attempts, skipped = repair.load_last_attempted(tmp_path)
    assert skipped == 0
    assert attempts == dict.fromkeys(_symbols(targets[:25]), _night(3))
    assert set(_symbols(targets[25:])).isdisjoint(attempts)


def test_t4_latest_utc_attempt_across_modes_and_statuses(tmp_path):
    _write_fixture(tmp_path, "one_nightly.json", "2026-11-30T20:00:00+07:00",
                   ("A.JK", "complete"), ("B.JK", "in_progress"))
    _write_fixture(tmp_path, "two_cli.json", "2026-11-30T14:00:00Z",
                   ("A.JK", "failed"), ("C.JK", "failed"))
    (tmp_path / "broken_nightly.json").write_text("{", encoding="utf-8")
    _write_fixture(tmp_path, "missing_nightly.json", None, ("MISSING.JK", "complete"))
    _write_fixture(tmp_path, ".record_nightly.json.123.tmp", "2099-01-01T00:00:00Z",
                   ("A.JK", "complete"), ("TEMP.JK", "complete"))
    _write_fixture(tmp_path, "ignored_dry_run.json", "2099-01-01T00:00:00Z",
                   ("IGNORED.JK", "complete"))

    attempts, skipped = repair.load_last_attempted(tmp_path)

    assert attempts == {
        "A.JK": datetime(2026, 11, 30, 14, tzinfo=timezone.utc),
        "B.JK": datetime(2026, 11, 30, 13, tzinfo=timezone.utc),
        "C.JK": datetime(2026, 11, 30, 14, tzinfo=timezone.utc),
    }
    assert skipped == 3


def test_t5_missing_directory_falls_back_to_split_then_symbol(tmp_path):
    targets = [
        repair.RepairTarget("B.JK", ("dividend",), False),
        repair.RepairTarget("Z.JK", ("split",), True),
        repair.RepairTarget("A.JK", ("dividend",), False),
        repair.RepairTarget("Y.JK", ("split",), True),
    ]
    attempts, skipped = repair.load_last_attempted(tmp_path / "missing")

    assert attempts == {}
    assert skipped == 0
    assert _symbols(repair.order_targets(targets, attempts)) == ["Y.JK", "Z.JK", "A.JK", "B.JK"]


@pytest.mark.parametrize("last_attempted", [None, "2026-10-03T14:00:00+00:00"])
def test_t6_plan_adds_queue_fields_to_the_data003_split_fixture(monkeypatch, tmp_path, last_attempted):
    _stub_plan_inputs(monkeypatch, tmp_path)
    run = ScaleRun("SPLIT.JK", "1h", "2026-01-01", "2026-01-20", 20, 0.25)
    monkeypatch.setattr(repair, "fetch_joined_days", lambda _cursor, _interval: {"SPLIT.JK": []})
    monkeypatch.setattr(
        repair, "find_scale_runs",
        lambda _symbol, interval, _rows: [run] if interval == "1h" else [],
    )
    stored, _fresh_rows = _gate_rows(20, 0.25, session=True)
    full_rows = [
        ("SPLIT.JK", "1h", datetime.fromisoformat(row[0]), *row[1:], None, 100, None,
         "intraday", datetime(2026, 7, 21))
        for row in stored
    ]
    monkeypatch.setattr(repair, "load_stored_1h", lambda _cursor, _symbol: full_rows)
    monkeypatch.setattr(repair, "load_splits", lambda _cursor, _symbol: [("2026-02-01", "4/1")])
    if last_attempted is not None:
        _write_fixture(tmp_path, "previous_nightly.json", last_attempted, ("SPLIT.JK", "complete"))

    plan = repair.plan_repairs(_ReadOnlyConnection(), _ReadOnlyProvider(), today="2026-10-04")

    assert plan["ordering"] == "least_recently_attempted"
    assert plan["targets"][0]["last_attempted"] == last_attempted
    assert plan.queue_summary == {
        "total_targets": 1,
        "never_attempted": int(last_attempted is None),
        "oldest_selected": last_attempted,
        "skipped_records": 0,
    }
    original_fields = dict(plan)
    original_fields.pop("ordering")
    original_target = dict(original_fields["targets"][0])
    original_target.pop("last_attempted")
    original_fields["targets"] = [original_target]
    assert original_fields == {
        "mode": "dry_run",
        "today": "2026-10-04",
        "total_targets": 1,
        "target_count": 1,
        "deferred": 0,
        "errors": [],
        "targets": [{
            "symbol": "SPLIT.JK",
            "reasons": ["scale 1h 2026-01-01..2026-01-20"],
            "split_style": True,
            "intervals": {
                interval: {"before": {"rows": 1, "sha256": "hash"}, "after": None}
                for interval in ("d", "w", "m", "1h", "4h")
            },
            "tail_decision": {
                "window_first": "2026-01-02T02:00:00",
                "overlap": 20,
                "edge_run": 20,
                "k": 0.25,
                "split": ("2026-02-01", "4/1"),
                "operation": "multiply",
                "factor": 4.0,
                "tail_bars": 1,
                "reason": "matched split",
            },
            "tail_rows_to_write": 1,
        }],
    }


def test_t7_planner_applies_the_unchanged_cap_after_ordering(monkeypatch, tmp_path):
    targets = _targets(26)
    _stub_plan_inputs(monkeypatch, tmp_path)
    monkeypatch.setattr(repair, "select_targets", lambda *_args: targets)
    _fake_apply(tmp_path, _night(1), targets[:25])

    plan = repair.plan_repairs(
        _ReadOnlyConnection(), None, cap=repair.ADJUSTMENT_HEAL_CAP, today="2026-11-02",
    )

    assert plan["errors"] == []
    assert plan["total_targets"] == 26
    assert plan["target_count"] == repair.ADJUSTMENT_HEAL_CAP == 25
    assert plan["deferred"] == 1
    assert [item["symbol"] for item in plan["targets"]] == ["S25.JK", *_symbols(targets[:24])]
    assert plan["targets"][0]["last_attempted"] is None
    assert plan["targets"][1]["last_attempted"] == _night(1).isoformat()
