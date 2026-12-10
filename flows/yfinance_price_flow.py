"""
Prefect Flow: production yfinance price collection

Writes OHLCV into stock_data, the source-neutral production price table.
eodhd_stock_data is the frozen legacy EODHD table retained for reconciliation
and historical coverage.

Two entry points:

  backfill_flow  — one-off, fetches everything yfinance will give (decades of
                   d/w/m, ~730 days of 1h). Run once to seed the target table.

  update_flow    — daily incremental, re-fetching a short window so late
                   corrections are picked up. This is the active production
                   price update.

The separate actions_flow writes current yfinance actions to corporate_actions.
Price runs skip actions by default.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import logging
from time import sleep
from typing import Dict, List, Optional

from prefect import flow, task, get_run_logger

from api.yfinance_client import RateLimitedError
from collectors.yfinance_price_collector import YFinancePriceCollector
from config.tables import TABLE_PRICES_PRODUCTION
from config.yfinance_config import YF_CIRCUIT_BREAKER, YF_PRICE_TABLE
from flows.fundamentals_flow import load_symbols
from flows.run_outcome import raise_if_incomplete
from scripts.derive_4h import derive
from scripts.repair_adjustments import _connect, wait_for_wal

logger = logging.getLogger(__name__)

# Heuristic upper bound for the server to commit flushed ILP rows into WAL.
ILP_SETTLE_SECONDS = 5


@task(name="Collect yfinance prices", retries=1, retry_delay_seconds=300)
def collect_prices(symbols: List[str], update_mode: bool,
                   update_window: int, skip_intraday: bool,
                   skip_actions: bool = True) -> Dict:
    log = get_run_logger()

    totals = {'eod': 0, 'intraday': 0, 'actions': 0}
    failures: List[str] = []
    consecutive_failures = 0
    aborted = False

    with YFinancePriceCollector(update_mode=update_mode,
                                update_window=update_window) as collector:
        log.info(f"Writing to {collector.target_table} "
                 f"(shadow={collector.is_shadowing}, update_mode={update_mode}, "
                 f"skip_actions={skip_actions})")

        for i, symbol in enumerate(symbols, 1):
            try:
                result = collector.collect_all(symbol, skip_intraday=skip_intraday,
                                               skip_actions=skip_actions)
            except RateLimitedError as e:
                log.error(f"Aborting at {symbol}: {e}")
                aborted = True
                break

            if result['error'] or (result['eod'] == 0 and result['intraday'] == 0):
                failures.append(symbol)
                consecutive_failures += 1
                if consecutive_failures >= YF_CIRCUIT_BREAKER:
                    log.error(f"Circuit breaker: {consecutive_failures} consecutive "
                              f"symbols returned nothing (last: {symbol}).")
                    aborted = True
                    break
            else:
                consecutive_failures = 0
                totals['eod'] += result['eod']
                totals['intraday'] += result['intraday']
                totals['actions'] += result['actions']

            if i % 50 == 0:
                log.info(f"  {i}/{len(symbols)} — {totals['eod']:,} EOD, "
                         f"{totals['intraday']:,} intraday bars")

    log.info(f"Done: {totals['eod']:,} EOD + {totals['intraday']:,} intraday bars"
             f" + {totals['actions']:,} corporate actions, "
             f"{len(failures)} symbols with no data"
             + (" (ABORTED EARLY)" if aborted else ""))
    if failures:
        log.info(f"  no data: {len(failures)} (sample: {failures[:10]})")

    return {
        'symbols_total': len(symbols),
        'symbols_failed': len(failures),
        'eod_bars': totals['eod'],
        'intraday_bars': totals['intraday'],
        'action_records': totals['actions'],
        'aborted': aborted,
        'min_1h_start': collector.min_1h_start,
        'target_table': collector.target_table,
    }


@task(name="Derive 4h after yfinance price collection", retries=1, retry_delay_seconds=60)
def derive_4h_after_update(since: str) -> int:
    log = get_run_logger()
    sleep(ILP_SETTLE_SECONDS)
    connection = _connect()
    try:
        connection.autocommit = True
        wait_for_wal(connection.cursor())
    finally:
        connection.close()

    bars = derive(since=since)
    log.info(f"4h di-derive ulang sejak {since}: {bars} bar dalam cakupan")
    return bars


def _derive_collected_4h(result: Dict, log) -> None:
    target = result['target_table']
    since = result['min_1h_start']
    result.update(derive_4h_since=None, derive_4h_bars=None)
    if target != TABLE_PRICES_PRODUCTION:
        log.info(f"derive 4h dilewati: target {target} bukan kanonis")
        result['derive_4h_skipped'] = 'non_canonical_table'
    elif since is not None:
        bars = derive_4h_after_update(since)
        result.update(derive_4h_since=since, derive_4h_bars=bars)


@flow(name="yfinance Price Backfill", log_prints=True)
def backfill_flow(stocks_file: str = "config/syariah_stocks.txt",
                  limit: Optional[int] = None,
                  skip_intraday: bool = False) -> Dict:
    """One-off seed of the price table with all history yfinance offers, plus
    the full dividend/split history (skip_actions=False)."""
    log = get_run_logger()
    symbols = load_symbols(stocks_file, limit)
    log.info(f"Backfilling {len(symbols)} symbols into {YF_PRICE_TABLE}")
    result = collect_prices(symbols, update_mode=False, update_window=0,
                            skip_intraday=skip_intraday, skip_actions=False)
    _derive_collected_4h(result, log)
    log.info(f"Backfill result: {result}")
    return result


@flow(name="yfinance Price Update", log_prints=True)
def update_flow(stocks_file: str = "config/syariah_stocks.txt",
                limit: Optional[int] = None,
                update_window: int = 7,
                skip_intraday: bool = False) -> Dict:
    """Daily incremental run for the parallel period."""
    log = get_run_logger()
    symbols = load_symbols(stocks_file, limit)
    log.info(f"Updating {len(symbols)} symbols in {YF_PRICE_TABLE}")
    # Nightly stays lean: prices only. Corporate actions rarely change and a full
    # re-fetch of all symbols would roughly double the yfinance call count and the
    # rate-limit exposure of every evening run. actions_flow refreshes them weekly.
    result = collect_prices(symbols, update_mode=True, update_window=update_window,
                            skip_intraday=skip_intraday, skip_actions=True)
    _derive_collected_4h(result, log)
    log.info(f"Update result: {result}")

    eod_bars = result['eod_bars']
    intraday_bars = result['intraday_bars']
    counts = f"eod_bars={eod_bars}, intraday_bars={intraday_bars}"
    reasons = []
    if result['aborted']:
        reasons.append(f"aborted (rate limit/circuit breaker, {counts})")
    if eod_bars == 0 and intraday_bars == 0:
        reasons.append(f"tidak ada simbol yang selesai ({counts})")
    raise_if_incomplete("update_flow", reasons)
    return result


@flow(name="yfinance Corporate Actions", log_prints=True)
def actions_flow(stocks_file: str = "config/syariah_stocks.txt",
                 limit: Optional[int] = None) -> Dict:
    """
    Collect dividends and splits only, into corporate_actions.

    Separate from the price flows and scheduled weekly, because actions change
    rarely and yfinance returns the whole history per call — nightly collection
    would be wasted API load. DEDUP on the business key makes each run idempotent.
    """
    log = get_run_logger()
    symbols = load_symbols(stocks_file, limit)
    log.info(f"Collecting corporate actions for {len(symbols)} symbols")

    total, failed, aborted = 0, 0, False
    with YFinancePriceCollector(update_mode=True) as collector:
        log.info(f"Writing actions to {collector.actions_table}")
        for i, symbol in enumerate(symbols, 1):
            try:
                total += collector.collect_actions(symbol)
            except RateLimitedError as e:
                log.error(f"Aborting at {symbol}: {e}")
                aborted = True
                break
            except Exception as e:
                log.error(f"{symbol}: {type(e).__name__}: {e}")
                failed += 1
            finally:
                collector.api.pause_between_symbols()
            if i % 100 == 0:
                log.info(f"  {i}/{len(symbols)} — {total:,} action records")

    log.info(f"Done: {total:,} action records, {failed} failures"
             + (" (ABORTED EARLY)" if aborted else ""))

    reasons = []
    if aborted:
        reasons.append(f"aborted (rate limit, action_records={total})")
    if total == 0:
        reasons.append("0 action record dilaporkan")
    raise_if_incomplete("actions_flow", reasons)
    return {'symbols': len(symbols), 'action_records': total,
            'failed': failed, 'aborted': aborted}


if __name__ == "__main__":
    backfill_flow(limit=3)
