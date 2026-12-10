"""Exercise the four flow verdicts with fake providers and writers."""

from unittest.mock import MagicMock, Mock

import pytest

from config.tables import TABLE_PRICES_PRODUCTION
from flows import fundamentals_flow, intraday_flow, yfinance_price_flow as price_flow
from test_derive_after_update import _fake_derivation, collection
from test_intraday_hygiene import bar


@pytest.fixture
def price_collector(monkeypatch):
    collector = MagicMock(
        target_table=TABLE_PRICES_PRODUCTION, is_shadowing=False, min_1h_start=None,
    )
    collector.__enter__.return_value = collector
    monkeypatch.setattr(price_flow, "YFinancePriceCollector", Mock(return_value=collector))
    monkeypatch.setattr(price_flow, "get_run_logger", Mock(return_value=Mock()))
    monkeypatch.setattr(price_flow, "load_symbols", Mock(return_value=["A.JK", "B.JK"]))
    monkeypatch.setattr(price_flow, "collect_prices", price_flow.collect_prices.fn)
    monkeypatch.setattr(price_flow, "YF_CIRCUIT_BREAKER", 3)
    return collector


@pytest.fixture
def valuation_io(monkeypatch):
    client = Mock()
    writer = MagicMock()
    writer.__enter__.return_value = writer
    writer.insert_valuation.side_effect = lambda rows, _ts: len(rows)
    monkeypatch.setattr(fundamentals_flow, "YFinanceClient", Mock(return_value=client))
    monkeypatch.setattr(fundamentals_flow, "YFinanceWriter", Mock(return_value=writer))
    monkeypatch.setattr(fundamentals_flow, "get_run_logger", Mock(return_value=Mock()))
    monkeypatch.setattr(fundamentals_flow, "load_symbols", Mock(return_value=["A.JK"]))
    monkeypatch.setattr(fundamentals_flow, "collect_valuation", fundamentals_flow.collect_valuation.fn)
    monkeypatch.setattr(fundamentals_flow, "YF_CIRCUIT_BREAKER", 2)
    return client, writer


@pytest.fixture
def intraday_fetch(monkeypatch):
    fetch = Mock()
    monkeypatch.setattr(intraday_flow, "batch_fetch_1h", fetch)
    monkeypatch.setattr(intraday_flow, "write_and_derive", intraday_flow.write_and_derive.fn)
    monkeypatch.setattr(intraday_flow, "get_run_logger", Mock(return_value=Mock()))
    monkeypatch.setattr(intraday_flow, "load_symbols", Mock(return_value=["X.JK"]))
    monkeypatch.setattr(intraday_flow, "QuestDBClient", Mock(return_value=Mock()))
    monkeypatch.setattr(intraday_flow, "derive_4h", Mock(return_value=0))
    monkeypatch.setattr(intraday_flow.time, "sleep", Mock())
    return fetch


def _failure_message(run_flow, flow_name, reason):
    with pytest.raises(RuntimeError) as exc:
        run_flow()

    message = str(exc.value)
    assert message.startswith(f"RUN TIDAK LENGKAP — {flow_name}")
    assert reason in message
    assert message.endswith("Data yang sudah ditulis tetap ada.")
    return message


@pytest.mark.parametrize("eod", [0, 3], ids=["no_bars", "eod_written_before_error"])
def test_t2_update_without_a_completed_symbol_fails(price_collector, eod):
    price_collector.collect_all.return_value = {
        "eod": eod, "intraday": 0, "actions": 0,
        "error": "intraday failed" if eod else None,
    }

    message = _failure_message(
        price_flow.update_flow.fn, "update_flow",
        "tidak ada simbol yang selesai (eod_bars=0, intraday_bars=0)",
    )

    assert price_collector.collect_all.call_count == 2
    assert "aborted" not in message
    assert "0 bar ditulis" not in message


def test_t3_actions_fails_after_rate_limit(price_collector):
    price_collector.collect_actions.side_effect = [1, price_flow.RateLimitedError("rate limit")]

    message = _failure_message(price_flow.actions_flow.fn, "actions_flow", "aborted")

    assert "rate limit" in message
    assert "action_records=1" in message
    assert price_collector.collect_actions.call_count == 2


def test_t3_actions_fails_with_zero_reported_records(price_collector):
    price_collector.collect_actions.return_value = 0

    _failure_message(price_flow.actions_flow.fn, "actions_flow", "0 action record dilaporkan")


def test_t4_valuation_fails_after_breaker_and_keeps_the_written_row(monkeypatch, valuation_io):
    client, writer = valuation_io
    record = {"symbol": "A.JK", "pe": 12}
    client.get_valuation.side_effect = [record, None, None]
    monkeypatch.setattr(
        fundamentals_flow, "load_symbols", Mock(return_value=["A.JK", "B.JK", "C.JK", "D.JK"]),
    )

    message = _failure_message(
        fundamentals_flow.valuation_flow.fn, "valuation_flow", "aborted",
    )

    assert "circuit breaker" in message
    assert "valuation_rows=1" in message
    assert client.get_valuation.call_count == 3
    writer.insert_valuation.assert_called_once()
    assert writer.insert_valuation.call_args.args[0] == [record]
    fundamentals_flow.get_run_logger.return_value.info.assert_any_call(
        "Done: {'symbols_total': 4, 'valuation_rows': 1, 'aborted': True}",
    )


def test_t4_valuation_fails_with_zero_rows(valuation_io):
    client, writer = valuation_io
    client.get_valuation.return_value = None

    _failure_message(fundamentals_flow.valuation_flow.fn, "valuation_flow", "0 baris valuasi")

    assert writer.insert_valuation.call_args.args[0] == []


@pytest.mark.parametrize("rows", [[], [bar(8, minute=15)]], ids=["empty_fetch", "empty_after_hygiene"])
def test_t5_intraday_fails_with_zero_reported_rows(intraday_fetch, rows):
    intraday_fetch.return_value = rows

    _failure_message(intraday_flow.intraday_flow.fn, "intraday_flow", "0 baris 1h dilaporkan")


def test_t6_update_message_includes_both_failure_reasons(price_collector):
    price_collector.collect_all.side_effect = price_flow.RateLimitedError("rate limit")

    message = _failure_message(price_flow.update_flow.fn, "update_flow", "aborted")

    assert "rate limit/circuit breaker" in message
    assert " ; tidak ada simbol yang selesai (eod_bars=0, intraday_bars=0)" in message


def test_t7_healthy_update_keeps_its_summary(monkeypatch, collection):
    _fake_derivation(monkeypatch, collection.events)

    assert price_flow.update_flow.fn() == {
        "symbols_total": 2, "symbols_failed": 0, "eod_bars": 6, "intraday_bars": 10,
        "action_records": 0, "aborted": False, "min_1h_start": "2026-11-17",
        "target_table": TABLE_PRICES_PRODUCTION, "derive_4h_since": "2026-11-17", "derive_4h_bars": 24,
    }


def test_t7_healthy_actions_keeps_its_summary(price_collector):
    price_collector.collect_actions.side_effect = [1, 2]

    assert price_flow.actions_flow.fn() == {
        "symbols": 2, "action_records": 3, "failed": 0, "aborted": False,
    }


def test_t7_healthy_valuation_keeps_its_summary(valuation_io):
    client, _ = valuation_io
    client.get_valuation.return_value = {"symbol": "A.JK", "pe": 12}

    assert fundamentals_flow.valuation_flow.fn() == {
        "symbols_total": 1, "valuation_rows": 1, "aborted": False,
    }


def test_t7_healthy_intraday_keeps_its_summary(intraday_fetch):
    intraday_fetch.return_value = [bar(8), bar(9)]

    assert intraday_flow.intraday_flow.fn() == {"written": 1, "symbols": 1}


def test_t9_update_with_one_completed_symbol_and_two_errors(monkeypatch, price_collector):
    monkeypatch.setattr(price_flow, "load_symbols", Mock(return_value=["A.JK", "B.JK", "C.JK"]))
    failed = {"eod": 5, "intraday": 0, "actions": 0, "error": "intraday failed"}
    completed = {"eod": 3, "intraday": 0, "actions": 0, "error": None}
    price_collector.collect_all.side_effect = [failed, completed, failed]

    assert price_flow.update_flow.fn() == {
        "symbols_total": 3, "symbols_failed": 2, "eod_bars": 3, "intraday_bars": 0,
        "action_records": 0, "aborted": False, "min_1h_start": None,
        "target_table": TABLE_PRICES_PRODUCTION, "derive_4h_since": None, "derive_4h_bars": None,
    }
