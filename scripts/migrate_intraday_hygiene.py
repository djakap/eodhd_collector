#!/usr/bin/env python3
"""QCF-014 stock_data twin-table hygiene migration.

On a development snapshot run only the default --dry-run. Build, verify and
swap belong to the owner on LINUX after a backup and with writers paused.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
from psycopg2.extras import execute_batch

from config.db_config import (
    QUESTDB_DATABASE, QUESTDB_HOST, QUESTDB_PASSWORD, QUESTDB_PG_PORT, QUESTDB_USER,
)
from collectors.intraday_hygiene import clean_1h_rows
from scripts.derive_4h import BUCKET, derive
from scripts.repair_adjustments import _write_json_record


SRC = "stock_data"
NEW = "stock_data_hygiene"
OLD = "stock_data_prehygiene"
RECORD_DIR = os.getenv("HYGIENE_MIGRATION_DIR", "/backup/hygiene_migrations")
SESSION = "(2,3,4,6,7,8,9)"
ON_HOUR = "timestamp = timestamp_floor('h', timestamp)"
AFTERNOON_SQL = f"""
SELECT symbol, interval, timestamp, open, high, low, close, adjusted_close,
       volume, gmtoffset, source, created_at
FROM {SRC} WHERE interval='1h' AND {ON_HOUR}
  AND hour(timestamp) IN (6,7,8,9)
ORDER BY symbol, timestamp
"""
AFTERNOON_SYMBOL_SQL = f"""
SELECT symbol, interval, timestamp, open, high, low, close, adjusted_close,
       volume, gmtoffset, source, created_at
FROM {SRC} WHERE interval='1h' AND {ON_HOUR}
  AND hour(timestamp) IN (6,7,8,9) AND symbol = %s
ORDER BY timestamp
"""
MERGE_INSERT = f"""INSERT INTO {NEW}
    (symbol, interval, timestamp, open, high, low, close, adjusted_close,
     volume, gmtoffset, source, created_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"""
DDL = f"""CREATE TABLE {NEW} (
    symbol SYMBOL CAPACITY 1024 CACHE, interval SYMBOL CAPACITY 16 CACHE,
    timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE,
    close DOUBLE, adjusted_close DOUBLE, volume LONG,
    gmtoffset INT, source SYMBOL CAPACITY 16 CACHE, created_at TIMESTAMP
) TIMESTAMP(timestamp) PARTITION BY MONTH WAL
  DEDUP UPSERT KEYS(timestamp, symbol, interval)"""


def _connect():
    connection = psycopg2.connect(host=QUESTDB_HOST, port=QUESTDB_PG_PORT,
                                  user=QUESTDB_USER, password=QUESTDB_PASSWORD,
                                  database=QUESTDB_DATABASE)
    connection.autocommit = True
    return connection


def _one(cursor, sql, params=None):
    cursor.execute(sql, params)
    return cursor.fetchone()[0]


def _table_exists(cursor, table):
    return bool(_one(cursor, "SELECT count() FROM tables() WHERE table_name = %s", (table,)))


def dry_run(cursor):
    """Read-only census; also supplies the count expected by V2."""
    cursor.execute(f"SELECT interval, count() FROM {SRC} GROUP BY interval")
    counts = dict(cursor.fetchall())
    on_hour = _one(cursor, f"SELECT count() FROM {SRC} WHERE interval='1h' AND {ON_HOUR}")
    off_hour = counts.get("1h", 0) - on_hour
    lunch = _one(cursor, f"SELECT count() FROM {SRC} WHERE interval='1h' AND {ON_HOUR} AND hour(timestamp)=5")
    out_of_session = _one(cursor, f"SELECT count() FROM {SRC} WHERE interval='1h' AND {ON_HOUR} AND hour(timestamp) NOT IN {SESSION} AND hour(timestamp) != 5")
    cursor.execute(f"""
        SELECT symbol, timestamp_floor('d', timestamp) AS day,
               sum(CASE WHEN hour(timestamp)=9 THEN 1 ELSE 0 END) AS n9,
               sum(CASE WHEN hour(timestamp)=8 THEN 1 ELSE 0 END) AS n8,
               sum(CASE WHEN hour(timestamp)=7 THEN 1 ELSE 0 END) AS n7,
               sum(CASE WHEN hour(timestamp)=6 THEN 1 ELSE 0 END) AS n6
        FROM {SRC} WHERE interval='1h' AND {ON_HOUR}
          AND hour(timestamp) IN (6,7,8,9)
        GROUP BY symbol, day
    """)
    targets = {"merged_into_8": 0, "merged_into_7": 0,
               "merged_into_6": 0, "relabelled": 0}
    stubs = 0
    multiple = 0
    for _symbol, _day, n9, n8, n7, n6 in cursor.fetchall():
        if n9:
            stubs += n9
            multiple += int(n9 > 1)
            key = ("merged_into_8" if n8 else "merged_into_7" if n7
                   else "merged_into_6" if n6 else "relabelled")
            targets[key] += n9
    cursor.execute(f"SELECT symbol, timestamp, {BUCKET} AS bucket FROM {SRC} "
                   f"WHERE interval='1h' AND NOT ({ON_HOUR})")
    off_hour_rows = cursor.fetchall()
    off_hour_symbols = {row[0] for row in off_hour_rows}
    affected = sorted({(symbol, bucket.isoformat()) for symbol, _ts, bucket in off_hour_rows
                       if bucket is not None})
    expected = on_hour - lunch - out_of_session - stubs + targets["relabelled"]
    result = dict(intervals=counts, on_hour=on_hour, off_hour=off_hour,
                  off_hour_symbols=len(off_hour_symbols), lunch=lunch,
                  out_of_session=out_of_session, stubs=stubs,
                  multiple_stubs=multiple, targets=targets,
                  expected_twin_1h=expected,
                  off_hour_affected_4h_rows=off_hour,
                  off_hour_affected_4h_buckets=[{"symbol": symbol, "bucket": bucket}
                                                for symbol, bucket in affected])
    print(f"1h total: {counts.get('1h', 0)}")
    print(f"on-hour 1h: {on_hour} | off-hour: {off_hour} in {len(off_hour_symbols)} symbols")
    print(f"lunch: {lunch} | out_of_session: {out_of_session}")
    print(f"stubs: {stubs} | >1 stub/day: {multiple}")
    print("merge targets 8/7/6/relabel: " + "/".join(str(targets[key]) for key in
          ("merged_into_8", "merged_into_7", "merged_into_6", "relabelled")))
    print(f"expected twin 1h: {expected}")
    print(f"4h buckets affected by off-hour rows: {off_hour} rows, {len(off_hour_symbols)} symbols, "
          f"{len(affected)} buckets")
    print("interval counts: " + ", ".join(f"{key} {counts.get(key, 0)}" for key in ("1h", "4h", "d", "w", "m")))
    return result


def _record(mode, result):
    now = datetime.now(timezone.utc)
    return _write_json_record(dict(mode=mode, at=now.isoformat(), **result),
                              RECORD_DIR, now, mode)


def _last_record(mode):
    candidates = sorted(Path(RECORD_DIR).glob(f"*_{mode}.json"))
    if not candidates:
        return None
    return json.loads(candidates[-1].read_text(encoding="utf-8"))


def _wait_for_twin_wal(cursor, timeout=600):
    """Do not derive 4h until all 1h inserts are visible in the twin."""
    deadline = time.monotonic() + timeout
    while True:
        cursor.execute("SELECT writerTxn, sequencerTxn FROM wal_tables() WHERE name = %s", (NEW,))
        row = cursor.fetchone()
        if row and row[0] == row[1]:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{NEW} WAL did not settle before 4h derivation")
        time.sleep(1)


def _symbols(cursor, table, interval):
    cursor.execute(f"SELECT DISTINCT symbol FROM {table} WHERE interval = %s", (interval,))
    return [row[0] for row in cursor.fetchall()]


def _merge_rows(cursor):
    """Yield changed rows one symbol at a time, preserving source metadata."""
    for symbol in _symbols(cursor, SRC, "1h"):
        cursor.execute(AFTERNOON_SYMBOL_SQL, (symbol,))
        group = []
        group_day = None
        batch = []
        for row in cursor.fetchall():
            day = row[2].date()
            if group and day != group_day:
                if any(item[2].hour == 9 for item in group):
                    cleaned, _ = clean_1h_rows(group)
                    batch.extend(item for item in cleaned if item not in group or
                                 any(src[2] == item[2] and src != item for src in group))
                group = []
            group_day = day
            group.append(row)
            if len(batch) >= 1000:
                yield batch
                batch = []
        if group and any(item[2].hour == 9 for item in group):
            cleaned, _ = clean_1h_rows(group)
            batch.extend(item for item in cleaned if item not in group or
                         any(src[2] == item[2] and src != item for src in group))
        if batch:
            yield batch


def build(connection, cursor):
    if _table_exists(cursor, NEW):
        raise RuntimeError(f"{NEW} already exists; refusing to overwrite it")
    census = dry_run(cursor)
    cursor.execute(DDL)
    cursor.execute(f"INSERT INTO {NEW} SELECT * FROM {SRC} WHERE interval NOT IN ('1h','4h')")
    cursor.execute(f"INSERT INTO {NEW} SELECT * FROM {SRC} WHERE interval='1h' AND {ON_HOUR} AND hour(timestamp) IN (2,3,4,6,7,8)")
    read_cursor = connection.cursor()
    try:
        for rows in _merge_rows(read_cursor):
            execute_batch(cursor, MERGE_INSERT, rows, page_size=500)
    finally:
        read_cursor.close()
    _wait_for_twin_wal(cursor)
    derive(table=NEW)
    path = _record("build", {"dry_run": census, "built_at": datetime.now(timezone.utc).isoformat()})
    print(f"build record: {path}")


def verify(cursor, *, twin=NEW):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", twin):
        raise ValueError("invalid table name")
    if not _table_exists(cursor, twin):
        raise RuntimeError(f"{twin} is absent")
    census = dry_run(cursor)
    failures = []
    counts = {}
    for table in (SRC, twin):
        cursor.execute(f"SELECT interval, count() FROM {table} GROUP BY interval")
        counts[table] = dict(cursor.fetchall())
    for interval in counts[SRC].keys() | counts[twin].keys():
        if interval not in ("1h", "4h") and counts[twin].get(interval, 0) != counts[SRC].get(interval, 0):
            failures.append(f"V1 {interval}: {counts[SRC].get(interval, 0)} != {counts[twin].get(interval, 0)}")
    if counts[twin].get("1h") != census["expected_twin_1h"]:
        failures.append(f"V2 1h: {counts[twin].get('1h')} != {census['expected_twin_1h']}")
    bad_1h = _one(cursor, f"SELECT count() FROM {twin} WHERE interval='1h' AND "
                  f"(NOT ({ON_HOUR}) OR hour(timestamp) NOT IN (2,3,4,6,7,8))")
    if bad_1h:
        failures.append(f"V2 invalid 1h rows: {bad_1h}")

    # V3: fetch aggregate symbol-days from each table for one symbol at a time.
    v3_mismatches = 0
    v3_samples = []
    symbols_1h = sorted(set(_symbols(cursor, SRC, "1h")) | set(_symbols(cursor, twin, "1h")))
    for symbol in symbols_1h:
        daily = {}
        for table in (SRC, twin):
            cursor.execute(f"""SELECT symbol, timestamp_floor('d', timestamp) AS day,
                sum(volume), last(close), max(high), min(low)
                FROM {table} WHERE interval='1h' AND {ON_HOUR}
                AND hour(timestamp) IN {SESSION} AND symbol = %s
                GROUP BY symbol, day""", (symbol,))
            daily[table] = {row[1]: row[2:] for row in cursor.fetchall()}
        for day in daily[SRC].keys() | daily[twin].keys():
            if daily[SRC].get(day) != daily[twin].get(day):
                v3_mismatches += 1
                if len(v3_samples) < 20:
                    v3_samples.append(f"{symbol} {day}")
        del daily
    if v3_mismatches:
        failures.append(f"V3 symbol-days: {v3_mismatches} mismatches")

    # V4: exclude precisely the off-hour rows' own buckets from the dry run.
    affected = {(item["symbol"], item["bucket"])
                for item in census["off_hour_affected_4h_buckets"]}
    one_sided = 0
    v4_mismatches = 0
    v4_samples = []
    symbols_4h = sorted(set(_symbols(cursor, SRC, "4h")) | set(_symbols(cursor, twin, "4h")))
    for symbol in symbols_4h:
        buckets = {}
        for table in (SRC, twin):
            cursor.execute(f"SELECT symbol, timestamp, open, high, low, close, volume "
                           f"FROM {table} WHERE interval='4h' AND symbol = %s", (symbol,))
            buckets[table] = {row[1]: row[2:] for row in cursor.fetchall()}
        one_sided_keys = buckets[SRC].keys() ^ buckets[twin].keys()
        one_sided += len(one_sided_keys)
        for ts in buckets[SRC].keys() & buckets[twin].keys():
            if (symbol, ts.isoformat()) not in affected and buckets[SRC][ts] != buckets[twin][ts]:
                v4_mismatches += 1
                if len(v4_samples) < 20:
                    v4_samples.append(f"mismatch {symbol} {ts}")
        for ts in one_sided_keys:
            if len(v4_samples) < 20:
                v4_samples.append(f"one-sided {symbol} {ts}")
        del buckets
    if v4_mismatches:
        failures.append(f"V4 4h buckets: {v4_mismatches} mismatches")

    # V5: compare transformed target metadata, then discard the symbol's rows.
    v5_mismatches = 0
    v5_samples = []
    for symbol in symbols_1h:
        cursor.execute(AFTERNOON_SYMBOL_SQL, (symbol,))
        source_groups = {}
        for row in cursor.fetchall():
            source_groups.setdefault(row[2].date(), []).append(row)
        expected_created = {}
        for group in source_groups.values():
            if any(row[2].hour == 9 for row in group):
                cleaned, _ = clean_1h_rows(group)
                for row in cleaned:
                    if row not in group:
                        expected_created[row[2]] = row[11]
        cursor.execute(f"SELECT symbol, timestamp, created_at FROM {twin} "
                       "WHERE interval='1h' AND hour(timestamp) IN (6,7,8) AND symbol = %s",
                       (symbol,))
        actual_created = {ts: created for _symbol, ts, created in cursor.fetchall()}
        for ts, value in expected_created.items():
            if ts not in actual_created or actual_created[ts] != value:
                v5_mismatches += 1
                if len(v5_samples) < 20:
                    v5_samples.append(f"{symbol} {ts}")
        del source_groups, expected_created, actual_created
    if v5_mismatches:
        failures.append(f"V5 created_at: {v5_mismatches} mismatches")
    result = dict(passed=not failures, failures=failures, counts=counts,
                  bad_1h=bad_1h, v3_mismatches=v3_mismatches, v3_samples=v3_samples,
                  v4_mismatches=v4_mismatches, v4_samples=v4_samples,
                  v4_one_sided=one_sided,
                  v5_mismatches=v5_mismatches, v5_samples=v5_samples)
    path = _record("verify", result)
    print(f"verify: {'PASS' if result['passed'] else 'FAIL'}; {result}")
    print(f"verify record: {path}")
    return result["passed"]


def swap(cursor, *, writers_paused=False):
    if not writers_paused:
        raise RuntimeError("--swap requires --writers-paused")
    last = _last_record("verify")
    if not last or not last.get("passed"):
        raise RuntimeError("--swap requires a passing --verify in this record directory")
    if _table_exists(cursor, OLD):
        raise RuntimeError(f"{OLD} already exists")
    if not _table_exists(cursor, NEW):
        raise RuntimeError(f"{NEW} is absent")
    cursor.execute(f"RENAME TABLE {SRC} TO {OLD}")
    cursor.execute(f"RENAME TABLE {NEW} TO {SRC}")
    path = _record("swap", {"swapped_at": datetime.now(timezone.utc).isoformat(),
                            "verify_at": last["at"]})
    print(f"swap record: {path}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_true")
    modes.add_argument("--build", action="store_true")
    modes.add_argument("--verify", action="store_true")
    modes.add_argument("--swap", action="store_true")
    parser.add_argument("--writers-paused", action="store_true")
    args = parser.parse_args(argv)
    mode = "build" if args.build else "verify" if args.verify else "swap" if args.swap else "dry_run"
    connection = None
    try:
        connection = _connect()
        cursor = connection.cursor()
        if args.build:
            build(connection, cursor)
        elif args.verify:
            return 0 if verify(cursor) else 1
        elif args.swap:
            swap(cursor, writers_paused=args.writers_paused)
        else:
            census = dry_run(cursor)
            path = _record("dry_run", {"counts": census})
            print(f"dry-run record: {path}")
        return 0
    except Exception as exc:
        _record(mode, {"passed": False,
                       "error": f"{type(exc).__name__}: {exc}"})
        raise
    finally:
        if connection is not None:
            connection.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"migration refused: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
