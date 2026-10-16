"""Pure IDX 1h bar hygiene and volume-quality rules (QCF-014)."""

from datetime import datetime, timezone


SESSION_HOURS = (2, 3, 4, 6, 7, 8, 9)
VOLUME_COMPLETE_MIN = 0.98


def _timestamp(value):
    if isinstance(value, datetime):
        result = value
    else:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if result.tzinfo is not None:
        result = result.astimezone(timezone.utc).replace(tzinfo=None)
    return result


def _extreme(first, second, operation):
    values = [value for value in (first, second) if value is not None]
    return operation(values) if values else None


def _volume_sum(first, second):
    if first is None and second is None:
        return None
    return (first or 0) + (second or 0)


def _earlier_created(first, second):
    if first is None or second is None:
        return None
    return min(first, second)


def clean_1h_rows(rows):
    """Return cleaned writer-order 12-tuples and counts for rules R1–R4.

    Non-1h rows pass through. A closing-auction row is absorbed into the latest
    afternoon bar on its symbol/UTC day, preserving its range and volume.
    """
    stats = dict(off_hour=0, out_of_session=0, merged_into_8=0,
                 merged_into_7=0, merged_into_6=0, relabelled=0)
    kept = {}
    stubs = []
    afternoon_targets = {}
    for index, row in enumerate(rows):
        if row[1] != "1h":
            kept[index] = row
            continue
        ts = _timestamp(row[2])
        if ts != ts.replace(minute=0, second=0, microsecond=0):
            stats["off_hour"] += 1
            continue
        if ts.hour not in SESSION_HOURS:
            stats["out_of_session"] += 1
            continue
        if ts.hour == 9:
            stubs.append((index, row, ts))
        else:
            kept[index] = row
            if ts.hour in (6, 7, 8):
                key = (row[0], ts.date())
                previous = afternoon_targets.get(key)
                if previous is None or (ts.hour, index) > (previous[1], previous[0]):
                    afternoon_targets[key] = (index, ts.hour)

    for index, stub, ts in stubs:
        target_ref = afternoon_targets.get((stub[0], ts.date()))
        if target_ref:
            target_index, hour = target_ref
            target = list(kept[target_index])
            target[4] = _extreme(target[4], stub[4], max)
            target[5] = _extreme(target[5], stub[5], min)
            target[6] = stub[6]
            target[8] = _volume_sum(target[8], stub[8])
            target[11] = _earlier_created(target[11], stub[11])
            kept[target_index] = tuple(target)
            stats[f"merged_into_{hour}"] += 1
        else:
            relabelled = list(stub)
            relabelled[2] = ts.replace(hour=8)
            kept[index] = tuple(relabelled)
            stats["relabelled"] += 1
    return [kept[index] for index in sorted(kept)], stats


def normalise_1h_prices(rows):
    """Clean DATA-003's price-only tuples or provider record dictionaries via D1."""
    writer_rows = []
    originals = []
    for index, row in enumerate(rows):
        is_dict = isinstance(row, dict)
        ts = _timestamp(row["timestamp"] if is_dict else row[0])
        prices = [row[name] for name in ("open", "high", "low", "close")] if is_dict else row[1:5]
        writer_rows.append(("_normalise", "1h", ts, *prices, None,
                            row.get("volume") if is_dict else None,
                            None, index, row.get("created_at") if is_dict else None))
        originals.append(row)
    cleaned, _ = clean_1h_rows(writer_rows)
    result = []
    for row in cleaned:
        original = originals[row[10]]
        ts = row[2].isoformat() if not isinstance(original["timestamp"] if isinstance(original, dict) else original[0], datetime) else row[2]
        if isinstance(original, dict):
            item = dict(original)
            item.update(timestamp=ts, open=row[3], high=row[4], low=row[5], close=row[6], volume=row[8])
            result.append(item)
        else:
            result.append((ts, row[3], row[4], row[5], row[6]))
    return result


def opening_volume_unknown(row):
    """True only for a present on-hour 02:00 1h bar whose volume is zero."""
    if isinstance(row, dict):
        interval, ts, volume = row.get("interval", "1h"), row["timestamp"], row.get("volume")
    else:
        interval, ts, volume = row[1], row[2], row[8]
    ts = _timestamp(ts)
    return interval == "1h" and ts.hour == 2 and ts.minute == ts.second == ts.microsecond == 0 and volume == 0


def volume_completeness(sum_1h, daily_volume):
    """Return intraday/daily volume ratio and the 0.98 completeness predicate."""
    if daily_volume is None or daily_volume <= 0:
        return None, False
    ratio = (sum_1h or 0) / daily_volume
    return ratio, ratio >= VOLUME_COMPLETE_MIN
