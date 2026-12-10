"""Exercise price-flow orchestration with fake data and no Prefect server."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from collectors import yfinance_price_collector as prices
from config.tables import TABLE_PRICES_PRODUCTION
from flows import yfinance_price_flow as flow
from scripts.repair_adjustments import WAL_WAIT_SECONDS, wait_for_wal


@pytest.fixture
def collection(monkeypatch):
    state = SimpleNamespace(
        symbols=["A.JK", "B.JK"],
        last={"A.JK": datetime(2026, 11, 27), "B.JK": datetime(2026, 11, 24)},
        written={"A.JK": 4, "B.JK": 6},
        eod={"A.JK": 3, "B.JK": 3},
        target=TABLE_PRICES_PRODUCTION,
        limited=None,
        events=[],
        log=Mock(),
    )

    def get_price_history(symbol, interval, *, start, end, period):
        state.events.append(("fetch", symbol, interval, start))
        return [{"symbol": symbol}]

    class FakeCollector(prices.YFinancePriceCollector):
        def __init__(self, *, update_mode, update_window):
            super().__init__(update_mode, update_window, target_table=state.target)

        def _last_bar(self, symbol, interval):
            return state.last[symbol]

        def _store(self, symbol, interval, records):
            state.events.append(("store", symbol, interval))
            return state.written[symbol]

        def collect_eod(self, symbol):
            if symbol == state.limited:
                raise flow.RateLimitedError("synthetic rate limit")
            return state.eod[symbol]

        def collect_actions(self, symbol):
            state.events.append(("actions", symbol))
            return 2

        def collect_all(self, symbol, **kwargs):
            state.events.append(("collect", symbol))
            return super().collect_all(symbol, **kwargs)

    monkeypatch.setattr(
        prices, "YFinanceClient",
        lambda: SimpleNamespace(get_price_history=get_price_history, pause_between_symbols=lambda: None),
    )
    monkeypatch.setattr(
        prices, "QuestDBClient",
        lambda: SimpleNamespace(connect=lambda: None, close=lambda: state.events.append(("collection_closed",))),
    )
    monkeypatch.setattr(flow, "YFinancePriceCollector", FakeCollector)
    monkeypatch.setattr(flow, "get_run_logger", lambda: state.log)
    monkeypatch.setattr(flow, "load_symbols", lambda _file, _limit: state.symbols)
    monkeypatch.setattr(flow, "collect_prices", flow.collect_prices.fn)
    return state


def _fake_derivation(monkeypatch, events, *, transactions=((5, 5),), clock_values=None, error=None):
    task = flow.derive_4h_after_update
    connections = []

    class Cursor:
        def __init__(self):
            self.transactions = iter(transactions)

        def execute(self, query):
            assert "wal_tables()" in query and "stock_data" in query

        def fetchone(self):
            pair = next(self.transactions)
            events.append(("poll", pair))
            return pair

    class Connection:
        autocommit = False
        closed = False

        def cursor(self):
            assert self.autocommit
            return Cursor()

        def close(self):
            assert not self.closed
            self.closed = True
            events.append(("wal_closed",))

    def connect():
        connection = Connection()
        connections.append(connection)
        events.append(("wal_connect",))
        return connection

    def poll(cursor):
        times = iter(clock_values) if clock_values is not None else None
        wait_for_wal(
            cursor,
            clock=times.__next__ if times is not None else lambda: 0,
            sleeper=lambda seconds: events.append(("wal_sleep", seconds)),
        )

    def derive(*, since):
        events.append(("derive", since))
        if error is not None:
            raise error
        return 24

    def call_task(since):
        # Model task retries at the Prefect call boundary with no server or wall-clock delay.
        for _ in range(task.retries):
            try:
                return task.fn(since)
            except (RuntimeError, TimeoutError):
                events.append(("retry", task.retry_delay_seconds))
        return task.fn(since)

    monkeypatch.setattr(flow, "sleep", lambda seconds: events.append(("ilp_sleep", seconds)))
    monkeypatch.setattr(flow, "_connect", connect)
    monkeypatch.setattr(flow, "wait_for_wal", poll)
    monkeypatch.setattr(flow, "derive", derive)
    monkeypatch.setattr(flow, "derive_4h_after_update", call_task)
    return task, connections


def _collect(collection, *, skip_intraday=False, skip_actions=True):
    return flow.collect_prices(
        collection.symbols, update_mode=True, update_window=7,
        skip_intraday=skip_intraday, skip_actions=skip_actions,
    )


def _calls(collection, kind):
    return [event[1:] for event in collection.events if event[0] == kind]


def test_t1_earliest_1h_window_is_returned(collection):
    result = _collect(collection)

    assert _calls(collection, "fetch") == [
        ("A.JK", "1h", "2026-11-20"),
        ("B.JK", "1h", "2026-11-17"),
    ]
    assert result["min_1h_start"] == "2026-11-17"


def test_t2_earlier_window_with_zero_writes_does_not_count(collection):
    collection.written["B.JK"] = 0

    result = _collect(collection)

    assert ("B.JK", "1h", "2026-11-17") in _calls(collection, "fetch")
    assert result["min_1h_start"] == "2026-11-20"
    assert result["intraday_bars"] == 4


def test_t3_skip_intraday_does_not_start_derivation(monkeypatch, collection):
    _, connections = _fake_derivation(monkeypatch, collection.events)

    result = flow.update_flow.fn(skip_intraday=True)

    assert result["min_1h_start"] is None
    assert result["derive_4h_since"] is None
    assert result["derive_4h_bars"] is None
    assert _calls(collection, "fetch") == _calls(collection, "derive") == []
    assert connections == []


def test_t4_update_derives_once_after_entire_collection(monkeypatch, collection):
    _fake_derivation(monkeypatch, collection.events)

    result = flow.update_flow.fn()

    assert _calls(collection, "collect") == [("A.JK",), ("B.JK",)]
    assert _calls(collection, "store") == [("A.JK", "1h"), ("B.JK", "1h")]
    assert _calls(collection, "derive") == [(result["min_1h_start"],)] == [("2026-11-17",)]
    assert collection.events.index(("collection_closed",)) < collection.events.index(("ilp_sleep", 5))
    collection.log.info.assert_any_call("4h di-derive ulang sejak 2026-11-17: 24 bar dalam cakupan")


def test_t5_aborted_collection_derives_from_the_first_symbol(monkeypatch, collection):
    collection.symbols.append("C.JK")
    collection.limited = "B.JK"
    _fake_derivation(monkeypatch, collection.events)

    with pytest.raises(RuntimeError, match=r"^RUN TIDAK LENGKAP — update_flow.*aborted"):
        flow.update_flow.fn()

    summary = collection.log.info.call_args.args[0]
    assert summary.startswith("Update result: ")
    assert "'aborted': True" in summary
    assert "'symbols_total': 3" in summary
    assert "'intraday_bars': 4" in summary
    assert _calls(collection, "collect") == [("A.JK",), ("B.JK",)]
    assert _calls(collection, "derive") == [("2026-11-20",)]


@pytest.mark.parametrize("fails", [False, True], ids=["success", "both_attempts_fail"])
def test_t6_derive_failure_propagates_without_retrying_collection(monkeypatch, collection, fails):
    task, connections = _fake_derivation(
        monkeypatch, collection.events, error=RuntimeError("derive failed") if fails else None,
    )
    assert task.retries == 1
    assert task.retry_delay_seconds == 60

    if fails:
        with pytest.raises(RuntimeError, match="derive failed"):
            flow.update_flow.fn()
        assert _calls(collection, "derive") == [("2026-11-17",)] * 2
        assert _calls(collection, "retry") == [(60,)]
    else:
        result = flow.update_flow.fn()
        assert result["derive_4h_since"] == "2026-11-17"
        assert result["derive_4h_bars"] == 24
        assert _calls(collection, "derive") == [("2026-11-17",)]
    assert _calls(collection, "collect") == [("A.JK",), ("B.JK",)]
    assert all(connection.closed for connection in connections)


def test_t7_backfill_derives_from_the_full_mode_window(monkeypatch, collection):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 12, 3)

    monkeypatch.setattr(prices, "datetime", FrozenDatetime)
    _fake_derivation(monkeypatch, collection.events)

    result = flow.backfill_flow.fn()

    assert result["action_records"] == 4
    assert result["min_1h_start"] == "2025-01-02"
    assert result["derive_4h_since"] == "2025-01-02"
    assert _calls(collection, "derive") == [("2025-01-02",)]


def test_t8_collection_retains_existing_summary_fields(collection):
    collection.eod["B.JK"] = 0
    collection.written["B.JK"] = 0

    result = _collect(collection, skip_actions=False)

    assert result.pop("min_1h_start") == "2026-11-20"
    assert result.pop("target_table") == TABLE_PRICES_PRODUCTION
    assert result == {
        "symbols_total": 2,
        "symbols_failed": 1,
        "eod_bars": 3,
        "intraday_bars": 4,
        "action_records": 2,
        "aborted": False,
    }


def test_t9_derivation_runs_only_after_ilp_delay_and_wal_catches_up(monkeypatch, collection):
    events = []
    task, connections = _fake_derivation(
        monkeypatch, events, transactions=((5, 3), (5, 4), (5, 5)),
    )

    assert task.fn("2026-11-17") == 24

    assert events == [
        ("ilp_sleep", 5),
        ("wal_connect",),
        ("poll", (5, 3)),
        ("wal_sleep", 0.5),
        ("poll", (5, 4)),
        ("wal_sleep", 0.5),
        ("poll", (5, 5)),
        ("wal_closed",),
        ("derive", "2026-11-17"),
    ]
    assert len(connections) == 1
    assert connections[0].closed


def test_t10_wal_timeout_retries_only_the_derive_task_and_closes_connections(monkeypatch, collection):
    _, connections = _fake_derivation(
        monkeypatch, collection.events, transactions=((5, 3),), clock_values=(0, WAL_WAIT_SECONDS),
    )

    with pytest.raises(TimeoutError, match="stock_data WAL did not settle"):
        flow.update_flow.fn()

    assert _calls(collection, "collect") == [("A.JK",), ("B.JK",)]
    assert _calls(collection, "ilp_sleep") == [(5,), (5,)]
    assert _calls(collection, "poll") == [((5, 3),), ((5, 3),)]
    assert _calls(collection, "retry") == [(60,)]
    assert _calls(collection, "derive") == []
    assert len(connections) == 2
    assert all(connection.closed for connection in connections)


@pytest.mark.parametrize("target", ["stock_data_compare", TABLE_PRICES_PRODUCTION])
@pytest.mark.parametrize("run_flow", [flow.update_flow.fn, flow.backfill_flow.fn])
def test_t11_only_the_canonical_collection_triggers_derivation(monkeypatch, collection, target, run_flow):
    collection.target = target
    _, connections = _fake_derivation(monkeypatch, collection.events)

    result = run_flow()

    assert result["target_table"] == target
    assert result["min_1h_start"] is not None
    if target == TABLE_PRICES_PRODUCTION:
        assert "derive_4h_skipped" not in result
        assert _calls(collection, "derive") == [(result["min_1h_start"],)]
    else:
        assert result["derive_4h_skipped"] == "non_canonical_table"
        assert result["derive_4h_since"] is None
        assert _calls(collection, "derive") == []
        assert connections == []
        collection.log.info.assert_any_call(f"derive 4h dilewati: target {target} bukan kanonis")
