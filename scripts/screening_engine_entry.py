"""Screen settled daily bars using the engine venv's tradingStrategy source."""

import json
import math
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import partial


@dataclass
class SymbolScan:
    frame: object = None
    last_bar: date | None = None
    has_bar: bool = False
    fetch_failed: bool = False
    failed_strategies: list[str] = field(default_factory=list)
    signals: list[dict] = field(default_factory=list)


def _strategy_stop(strategy, frame, indicators, position):
    try:
        raw = strategy.get_stop_loss(frame, indicators, position)
        if math.isfinite(float(raw)):
            stop = float(round(raw, 2))
            if stop > 0:
                return stop
    except Exception:
        pass
    return None


def _select_signal(symbol, slug, factory, frame, lookback):
    strategy = factory()
    indicators = strategy.calculate_indicators(frame)
    entries, _ = strategy.generate_signals(frame, indicators)
    if entries is None or entries.empty:
        return None
    recent = entries.iloc[-lookback:]
    hits = recent[recent == True]
    if hits.empty:
        return None

    index = hits.index[-1]
    position = frame.index.get_loc(index)
    close = frame["close"]
    stop = _strategy_stop(strategy, frame, indicators, position)
    return {
        "symbol": symbol,
        "strategy": slug,
        "side": "BUY",
        "signal_bar": index.date().isoformat(),
        "bars_ago": len(frame) - int(position) - 1,
        "signal_close": float(close.iloc[position]),
        "ref_close": float(close.iloc[-1]),
        "stop": stop,
        "stop_basis": "strategy" if stop is not None else None,
        "flags": [],
    }


def _scan_symbol(symbol, *, load_data, strategies, start, day, min_bars, lookback):
    try:
        frame = load_data(symbol, start, day.isoformat(), source="questdb", timeframe="1d")
    except Exception as error:
        if isinstance(error, ValueError) and str(error).startswith("No data found for "):
            return SymbolScan()
        print(f"{symbol}: {type(error).__name__}: {error}", file=sys.stderr)
        return SymbolScan(fetch_failed=True)
    if frame is None or frame.empty:
        return SymbolScan()

    last_bar = frame.index[-1].date()
    scan = SymbolScan(last_bar=last_bar, has_bar=last_bar == day)
    if not scan.has_bar or len(frame) < min_bars:
        return scan
    for slug, factory in strategies:
        try:
            signal = _select_signal(symbol, slug, factory, frame, lookback)
        except Exception as error:
            scan.failed_strategies.append(slug)
            print(f"{symbol}/{slug}: {type(error).__name__}: {error}", file=sys.stderr)
            continue
        if signal is not None:
            scan.signals.append(signal)
    if scan.signals:
        scan.frame = frame
    return scan


def _size_scans(scans, equity_file, risk_module):
    try:
        equity = risk_module.load_equity_config(equity_file)
    except Exception as error:
        return None, [], [], [f"sizing not computed: {type(error).__name__}: {error}"]

    try:
        inputs = []
        for scan in scans:
            if not scan.signals:
                continue
            atr = risk_module.atr_last(scan.frame, 14)
            adv = risk_module.adv_value_last(scan.frame, 20)
            for signal in scan.signals:
                inputs.append(risk_module.SignalInput(
                    signal["symbol"], signal["strategy"], signal["bars_ago"],
                    signal["ref_close"], signal["stop"], atr, adv,
                ))
        result = risk_module.size_signals(inputs, equity.equity_idr)
        risk = risk_module.risk_block(equity, risk_module.RiskParams())
        fields, rejected = risk_module.to_contract(result)
    except risk_module.RiskConfigError as error:
        return None, [], [], [f"sizing not computed: {type(error).__name__}: {error}"]

    sized = [
        {"symbol": item.symbol, "strategy": item.strategy, **fields[item.symbol, item.strategy]}
        for item in result.sized
    ]
    invalid_stop_count = sum(item["reason"] == "invalid_stop" for item in rejected)
    warnings = [f"{invalid_stop_count} signals rejected: invalid_stop"] if invalid_stop_count else []
    return risk, sized, rejected, warnings


def _run(payload):
    import src.risk as risk_module
    from src.data.loader import load_data
    from src.strategies import REGISTRY

    requested = payload["strategies"]
    if requested is None:
        requested = sorted(REGISTRY)
    if not isinstance(requested, list) or not requested or not all(isinstance(slug, str) for slug in requested):
        raise ValueError("strategies must be null or a nonempty list of slugs")
    unknown = set(requested) - REGISTRY.keys()
    if unknown:
        raise ValueError(f"unknown strategy: {', '.join(sorted(unknown))}")
    if len(set(requested)) != len(requested):
        raise ValueError("strategy slugs must be unique")
    symbols = payload["symbols"]
    if not isinstance(symbols, list) or not all(isinstance(symbol, str) for symbol in symbols):
        raise ValueError("symbols must be a list of strings")
    for key in ("signal_lookback", "history_days", "min_bars", "workers"):
        if type(payload[key]) is not int or payload[key] < 1:
            raise ValueError(f"{key} must be a positive integer")
    day = date.fromisoformat(payload["as_of_bar"])

    scan_symbol = partial(
        _scan_symbol, load_data=load_data, strategies=[(slug, REGISTRY[slug]) for slug in requested],
        start=(day - timedelta(days=payload["history_days"])).isoformat(), day=day,
        min_bars=payload["min_bars"], lookback=payload["signal_lookback"],
    )
    with ThreadPoolExecutor(max_workers=payload["workers"]) as executor:
        scans = list(executor.map(scan_symbol, symbols))

    risk, sized, rejected, sizing_warnings = _size_scans(scans, payload["equity_file"], risk_module)
    failures = Counter(slug for scan in scans for slug in scan.failed_strategies)
    warnings = [f"{slug}: {failures[slug]} symbols raised" for slug in requested if failures[slug]]
    last_bar = max((scan.last_bar for scan in scans if scan.last_bar is not None), default=None)
    return {
        "strategies": requested,
        "last_bar": last_bar.isoformat() if last_bar is not None else None,
        "n_symbols_with_bar": sum(scan.has_bar for scan in scans),
        "n_symbols_failed": sum(scan.fetch_failed or bool(scan.failed_strategies) for scan in scans),
        "signals": [signal for scan in scans for signal in scan.signals],
        "risk": risk,
        "sized": sized,
        "rejected": rejected,
        "warnings": warnings + sizing_warnings,
    }


def main():
    started = time.perf_counter()
    try:
        with redirect_stdout(sys.stderr):
            if len(sys.argv) != 1:
                raise ValueError("expected a JSON payload on stdin")
            payload = json.load(sys.stdin)
            if not isinstance(payload, dict):
                raise ValueError("payload must be a JSON object")
            result = _run(payload)
            result["seconds"] = time.perf_counter() - started
            serialized = json.dumps(result, ensure_ascii=False, allow_nan=False)
    except Exception as error:
        reason = " ".join(str(error).splitlines())
        print(f"{type(error).__name__}: {reason}", file=sys.stderr)
        return 2
    print(serialized)
    return 0


if __name__ == "__main__":
    sys.exit(main())
