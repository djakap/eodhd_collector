#!/usr/bin/env python3
"""Read-only daily-versus-intraday volume report for QCF-014."""

import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2

from config.db_config import (
    QUESTDB_DATABASE, QUESTDB_HOST, QUESTDB_PASSWORD, QUESTDB_PG_PORT, QUESTDB_USER,
)


INTRADAY_DAYS_SQL = """
SELECT symbol, timestamp_floor('d', timestamp) AS day, sum(volume) AS v1h,
       sum(CASE WHEN hour(timestamp)=2 THEN 1 ELSE 0 END) AS n2,
       sum(CASE WHEN hour(timestamp)=2 THEN volume ELSE 0 END) AS v2
FROM stock_data
WHERE interval='1h' AND source='intraday'
  AND timestamp=timestamp_floor('h', timestamp)
  AND hour(timestamp) IN (2,3,4,6,7,8,9)
GROUP BY symbol, day
"""

DAILY_SQL = """
SELECT symbol, timestamp_floor('d', timestamp) AS day, volume
FROM stock_data
WHERE interval='d' AND volume > 0
  AND timestamp >= '2024-08-20' AND timestamp <= '2026-09-25'
"""


def _nearest(values, quantile):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(quantile * len(ordered)) - 1)]


def classify_days(intraday_rows, daily_rows):
    """Join by symbol/day and keep present-zero distinct from absent opening bars."""
    daily = {(symbol, day): volume for symbol, day, volume in daily_rows}
    ratios = []
    classes = {"zero": [], "positive": [], "missing": []}
    multiple_openings = 0
    for symbol, day, v1h, n2, v2 in intraday_rows:
        volume = daily.get((symbol, day))
        if volume is None:
            continue
        ratio = (v1h or 0) / volume
        ratios.append(ratio)
        if n2 > 1:
            multiple_openings += 1
        category = "missing" if n2 == 0 else ("positive" if (v2 or 0) > 0 else "zero")
        classes[category].append(ratio)
    return ratios, classes, multiple_openings


def format_report(ratios, classes, multiple_openings):
    lines = [f"symbol-days with daily volume > 0: {len(ratios)}"]
    for percentile in (5, 25, 50, 75, 95):
        lines.append(f"  p{percentile:02d} sum(1h)/daily = {_nearest(ratios, percentile / 100):.3f}")
    within = sum(0.98 <= ratio <= 1.02 for ratio in ratios) / len(ratios)
    over = sum(ratio > 1.02 for ratio in ratios) / len(ratios)
    lines.append(f"  share within [0.98, 1.02]: {within:.3f} | > 1.02: {over:.2f}")
    labels = (("zero", "opening bar present, volume = 0"),
              ("positive", "opening bar present, volume > 0"),
              ("missing", "opening bar missing"))
    for key, label in labels:
        values = classes[key]
        median = _nearest(values, 0.5) if values else float("nan")
        lines.append(f"  {label}: {len(values)} median ratio {median:.3f}")
    lines.append(f"  multiple hour-2 rows on one day: {multiple_openings}")
    return "\n".join(lines)


def main():
    connection = psycopg2.connect(host=QUESTDB_HOST, port=QUESTDB_PG_PORT,
                                  user=QUESTDB_USER, password=QUESTDB_PASSWORD,
                                  database=QUESTDB_DATABASE)
    try:
        cursor = connection.cursor()
        cursor.execute(DAILY_SQL)
        daily_rows = cursor.fetchall()
        cursor.execute(INTRADAY_DAYS_SQL)
        intraday_rows = cursor.fetchall()
        print(format_report(*classify_days(intraday_rows, daily_rows)))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
