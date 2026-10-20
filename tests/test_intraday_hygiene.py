"""Deterministic QCF-014 hygiene, migration and volume-rule tests."""

import ast
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from collectors.intraday_hygiene import (
    clean_1h_rows, normalise_1h_prices, opening_volume_unknown,
    volume_completeness,
)
from scripts import derive_4h
from scripts import migrate_intraday_hygiene as migration
from scripts.report_intraday_volume import classify_days


def bar(hour, *, minute=0, second=0, symbol="X.JK", volume=10,
        o=10, h=12, l=9, c=11, created=None):
    ts = datetime(2026, 9, 1, hour, minute, second)
    return (symbol, "1h", ts, o, h, l, c, None, volume,
            None, "intraday", created)


def test_t1_off_hour_is_dropped_but_exact_hour_survives():
    rows, stats = clean_1h_rows([bar(2, minute=55, second=1), bar(2, second=1), bar(2)])
    assert rows == [bar(2)]
    assert stats["off_hour"] == 2


def test_t2_lunch_and_outside_session_are_dropped():
    rows, stats = clean_1h_rows([bar(hour) for hour in (0, 2, 3, 4, 5, 6, 7, 8, 10)])
    assert [row[2].hour for row in rows] == [2, 3, 4, 6, 7, 8]
    assert stats["out_of_session"] == 3


@pytest.mark.parametrize("target_volume,stub_volume,expected", [
    (10, 3, 13), (None, 3, 3), (10, None, 10), (None, None, None),
])
@pytest.mark.parametrize("target_created,stub_created,expected_created", [
    (None, None, None), (datetime(2026, 1, 2), None, None),
    (None, datetime(2026, 1, 2), None),
    (datetime(2026, 1, 3), datetime(2026, 1, 2), datetime(2026, 1, 2)),
])
def test_t3_merge_into_15_preserves_range_volume_and_oldest_created(
    target_volume, stub_volume, expected, target_created, stub_created, expected_created,
):
    target = bar(8, volume=target_volume, created=target_created)
    stub = bar(9, volume=stub_volume, o=13, h=14, l=8, c=13,
               created=stub_created)
    rows, stats = clean_1h_rows([target, stub])
    assert len(rows) == 1
    assert rows[0][3:7] == (10, 14, 8, 13)
    assert rows[0][8] == expected
    assert rows[0][11] == expected_created
    assert rows[0][2] == target[2]
    assert rows[0][7] == target[7]
    assert rows[0][10] == target[10]
    assert stats["merged_into_8"] == 1


@pytest.mark.parametrize("hour,key", [(7, "merged_into_7"), (6, "merged_into_6")])
def test_t4_merge_into_last_available_afternoon_hour(hour, key):
    rows, stats = clean_1h_rows([bar(hour), bar(9, c=14)])
    assert len(rows) == 1 and rows[0][2].hour == hour and rows[0][6] == 14
    assert stats[key] == 1


def test_t4_relabel_lonely_stub_to_15():
    stub = bar(9, volume=None, created=None)
    rows, stats = clean_1h_rows([stub])
    assert rows == [(*stub[:2], stub[2].replace(hour=8), *stub[3:])]
    assert stats["relabelled"] == 1


def afternoon_ohlcv(rows):
    afternoon = [r for r in sorted(rows, key=lambda r: r[2]) if r[2].hour in (6, 7, 8, 9)]
    return (afternoon[0][3], max(r[4] for r in afternoon),
            min(r[5] for r in afternoon), afternoon[-1][6],
            sum(r[8] or 0 for r in afternoon))


@pytest.mark.parametrize("raw", [
    [bar(6), bar(7), bar(8), bar(9, o=13, h=14, l=8, c=13, volume=3)],
    [bar(6), bar(7), bar(9, o=13, h=14, l=8, c=13, volume=3)],
    [bar(9, o=13, h=14, l=8, c=13, volume=3)],
])
def test_t5_afternoon_4h_ohlcv_is_invariant_even_for_nonflat_stub(raw):
    assert afternoon_ohlcv(clean_1h_rows(raw)[0]) == afternoon_ohlcv(raw)


def test_t6_bucket_and_default_sql_are_unchanged(monkeypatch):
    bucket = derive_4h.BUCKET
    assert "(2,3,4)" in bucket and "(6,7,8,9)" in bucket
    assert "5" not in bucket
    statements = []

    class Cursor:
        def execute(self, sql, params=None):
            statements.append((sql, params))

        def fetchone(self):
            return (7,)

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(derive_4h.psycopg2, "connect", lambda **_kwargs: Connection())
    monkeypatch.setattr(derive_4h.time, "sleep", lambda _seconds: None)
    derive_4h.derive()
    default = statements[:]
    expected_insert = f"""
        INSERT INTO {derive_4h.TABLE}
        SELECT symbol, '4h' as interval, {derive_4h.BUCKET} as ts,
            first(open), max(high), min(low), last(close), last(adjusted_close),
            sum(volume), 0, 'derived_4h', now()
        FROM {derive_4h.TABLE}
        WHERE interval='1h' AND hour(timestamp) IN (2,3,4,6,7,8,9) AND open IS NOT NULL
        GROUP BY symbol, {derive_4h.BUCKET}
    """
    assert default[0] == (expected_insert, None)
    derive_4h.derive(table="stock_data_hygiene")
    assert statements[2][0] == default[0][0].replace(derive_4h.TABLE, "stock_data_hygiene")
    assert statements[3][0] == default[1][0].replace(derive_4h.TABLE, "stock_data_hygiene")
    with pytest.raises(ValueError):
        derive_4h.derive(table="stock_data;DROP TABLE x")


def test_t7_store_hygiene_only_on_production_1h(monkeypatch):
    from collectors.yfinance_price_collector import YFinancePriceCollector
    from config.tables import TABLE_PRICES_PRODUCTION, TABLE_PRICES_LEGACY_EODHD

    written = []

    class DB:
        def insert_price_data(self, rows, table):
            written.append((rows, table))

        def upsert_stock_metadata(self, *_args, **_kwargs):
            pass

    collector = object.__new__(YFinancePriceCollector)
    collector.db = DB()
    now = datetime(2026, 9, 1, 9)
    records = [dict(symbol="X.JK", interval="1h", timestamp=now,
                    open=10, high=10, low=10, close=10,
                    adjusted_close=None, volume=3, source="intraday")]
    collector.target_table = TABLE_PRICES_PRODUCTION
    assert collector._store("X.JK", "1h", records) == 1
    assert written[-1][0][0][2].hour == 8
    collector.target_table = TABLE_PRICES_LEGACY_EODHD
    assert collector._store("X.JK", "1h", records) == 1
    assert written[-1][0][0][2].hour == 9
    collector.target_table = TABLE_PRICES_PRODUCTION
    records[0]["interval"] = "d"
    assert collector._store("X.JK", "d", records) == 1
    assert written[-1][0][0][2].hour == 9


def test_t8_live_writer_inserts_cleaned_batch(monkeypatch):
    from flows import intraday_flow
    inserted = []

    class DB:
        def connect(self):
            pass

        def insert_price_data(self, rows, table):
            inserted.extend(rows)

        def close(self):
            pass

    class Log:
        def info(self, *_args):
            pass

    monkeypatch.setattr(intraday_flow, "QuestDBClient", DB)
    monkeypatch.setattr(intraday_flow, "get_run_logger", lambda: Log())
    monkeypatch.setattr(intraday_flow, "derive_4h", lambda **_kwargs: 0)
    monkeypatch.setattr(intraday_flow.time, "sleep", lambda _seconds: None)
    result = intraday_flow.write_and_derive.fn([bar(8), bar(9)])
    assert len(inserted) == 1 and inserted[0][2].hour == 8
    assert result["written"] == 1


def test_t9_volume_rule_and_missing_opening_bar():
    assert opening_volume_unknown(bar(2, volume=0))
    assert not opening_volume_unknown(bar(2, volume=1))
    assert not opening_volume_unknown(bar(3, volume=0))
    assert volume_completeness(98, 100) == (0.98, True)
    assert volume_completeness(97, 100) == (0.97, False)
    assert volume_completeness(100, 0) == (None, False)
    no_opening = [bar(3, volume=7), bar(4, volume=3)]
    assert not any(opening_volume_unknown(row) for row in no_opening)
    assert volume_completeness(10, 100) == (0.1, False)
    ratios, classes, _ = classify_days(
        [("X.JK", datetime(2026, 9, 1), 10, 0, 0)],
        [("X.JK", datetime(2026, 9, 1), 100)],
    )
    assert ratios == [0.1]
    assert len(classes["missing"]) == 1 and not classes["zero"]


def test_t10_dry_run_executes_only_select_and_swap_refuses(monkeypatch, tmp_path):
    source = ast.parse(Path(migration.__file__).read_text(encoding="utf-8"))
    dry = next(node for node in source.body if isinstance(node, ast.FunctionDef) and node.name == "dry_run")

    def statement_literals(tree):
        statements = []
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "execute" and node.args):
                continue
            arg = node.args[0]
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                statements.append(arg.value)
            elif isinstance(arg, ast.JoinedStr):
                statements.append("".join(part.value for part in arg.values
                                          if isinstance(part, ast.Constant)
                                          and isinstance(part.value, str)))
        return statements

    literals = statement_literals(dry)
    assert len(literals) >= 3
    assert all(item.strip().upper().startswith("SELECT") for item in literals)
    negative = ast.parse('cursor.execute("DELETE FROM stock_data")')
    assert statement_literals(negative) == ["DELETE FROM stock_data"]
    assert not statement_literals(negative)[0].startswith("SELECT")

    class ReadOnlyCursor:
        def __init__(self):
            self.sql = ""

        def execute(self, sql, _params=None):
            assert sql.lstrip().upper().startswith("SELECT")
            self.sql = sql

        def fetchone(self):
            return (3,) if "timestamp = timestamp_floor" in self.sql and "hour(timestamp)" not in self.sql else (0,)

        def fetchall(self):
            if "GROUP BY interval" in self.sql:
                return [("1h", 3)]
            return []

    assert migration.dry_run(ReadOnlyCursor())["expected_twin_1h"] == 3
    with pytest.raises(RuntimeError, match="writers-paused"):
        migration.swap(object())
    monkeypatch.setattr(migration, "RECORD_DIR", str(tmp_path))
    with pytest.raises(RuntimeError, match="passing --verify"):
        migration.swap(object(), writers_paused=True)
    monkeypatch.setattr(migration, "_table_exists", lambda _cur, table: table == migration.NEW)
    with pytest.raises(RuntimeError, match="already exists"):
        migration.build(object(), object())


def test_t12_price_adapter_uses_same_core():
    raw = [bar(8), bar(9, c=13)]
    cleaned = clean_1h_rows(raw)[0]
    tuples = [(row[2], *row[3:7]) for row in raw]
    assert normalise_1h_prices(tuples) == [(row[2], *row[3:7]) for row in cleaned]


def test_t14_build_uses_own_insert_and_keeps_null_or_naive_created(monkeypatch, tmp_path):
    from db.questdb_client import QuestDBClient, _as_utc
    from datetime import timezone

    source = [bar(8, created=None), bar(9, created=datetime(2026, 1, 1))]
    source += [bar(8, symbol="Y.JK", created=datetime(2026, 1, 3)),
               bar(9, symbol="Y.JK", created=datetime(2026, 1, 2))]
    source += [bar(9, symbol="Z.JK", created=None)]
    statements = []
    parameters = []

    class Cursor:
        def __init__(self):
            self.rows = []

        def execute(self, sql, params=None):
            statements.append(sql)
            if "SELECT DISTINCT symbol" in sql:
                self.rows = [(symbol,) for symbol in ("X.JK", "Y.JK", "Z.JK")]
            elif sql == migration.AFTERNOON_SYMBOL_SQL:
                self.rows = [row for row in source if row[0] == params[0]]

        def fetchall(self):
            return self.rows

        def fetchmany(self, size):
            raise AssertionError("the per-symbol reader uses fetchall")

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

    monkeypatch.setattr(QuestDBClient, "insert_price_data", lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("client insert used")))
    monkeypatch.setattr(migration, "_table_exists", lambda *_args: False)
    monkeypatch.setattr(migration, "dry_run", lambda _cur: {"expected_twin_1h": 3})
    monkeypatch.setattr(migration, "derive", lambda **_kwargs: 0)
    monkeypatch.setattr(migration, "_wait_for_twin_wal", lambda _cur: None)
    monkeypatch.setattr(migration, "RECORD_DIR", str(tmp_path))
    monkeypatch.setattr(migration, "execute_batch", lambda _cur, sql, rows, page_size: parameters.extend(rows) or statements.append(sql))
    migration.build(Connection(), Cursor())
    assert migration.MERGE_INSERT in statements
    assert "(symbol, interval, timestamp, open, high, low, close, adjusted_close,\n     volume, gmtoffset, source, created_at)" in migration.MERGE_INSERT
    by_symbol = {row[0]: row for row in parameters}
    assert by_symbol["X.JK"][11] is None
    assert by_symbol["Y.JK"][11] == datetime(2026, 1, 2)
    assert by_symbol["Y.JK"][11].tzinfo is None
    assert by_symbol["Z.JK"][11] is None and by_symbol["Z.JK"][2].hour == 8
    assert isinstance(_as_utc(None), datetime)


def test_t16_build_and_verify_data_reads_are_symbol_bounded(monkeypatch):
    statements = []

    def data_reads(sent):
        reads = []
        for sql, params in sent:
            normalized = " ".join(sql.upper().split())
            if not normalized.startswith("SELECT") or "FROM STOCK_DATA" not in normalized:
                continue
            if normalized.startswith(("SELECT DISTINCT SYMBOL", "SELECT INTERVAL, COUNT()",
                                      "SELECT COUNT()")):
                continue
            reads.append((sql, params))
        return reads

    class Cursor:
        def __init__(self):
            self.sql = ""

        def execute(self, sql, params=None):
            self.sql = sql
            statements.append((sql, params))

        def fetchall(self):
            if "SELECT DISTINCT symbol" in self.sql:
                return [("X.JK",)]
            if "GROUP BY interval" in self.sql:
                return [("1h", 0), ("4h", 0)]
            return []

        def fetchone(self):
            return (0,)

    cursor = Cursor()
    assert list(migration._merge_rows(cursor)) == []
    build_reads = statements[:]
    assert data_reads(build_reads)
    assert all("symbol = %s" in sql and params == ("X.JK",)
               for sql, params in data_reads(build_reads))

    statements.clear()
    monkeypatch.setattr(migration, "_table_exists", lambda *_args: True)
    monkeypatch.setattr(migration, "dry_run", lambda _cur: {
        "expected_twin_1h": 0, "off_hour_affected_4h_buckets": [],
    })
    monkeypatch.setattr(migration, "_record", lambda *_args: "/records/fake.json")
    assert migration.verify(cursor)
    checks = {
        "V3": [(sql, params) for sql, params in statements if "sum(volume), last(close)" in sql],
        "V4": [(sql, params) for sql, params in statements if "interval='4h' AND symbol = %s" in sql],
        "V5": [(sql, params) for sql, params in statements
               if sql == migration.AFTERNOON_SYMBOL_SQL or
               "timestamp, created_at FROM" in sql],
    }
    for label, reads in checks.items():
        assert reads, f"{label} sent no per-symbol data SELECT"
        assert all(sql.lstrip().upper().startswith("SELECT") and "symbol = %s" in sql
                   and params == ("X.JK",) for sql, params in reads)
    assert len(data_reads(statements)) == sum(map(len, checks.values()))
    assert all("symbol = %s" in sql and params == ("X.JK",)
               for sql, params in data_reads(statements))
    assert data_reads([(migration.AFTERNOON_SQL, None)])  # rev-5 negative control
    assert "symbol = %s" not in migration.AFTERNOON_SQL


def test_t17_off_hour_rows_exclude_their_own_4h_buckets_only(monkeypatch, capsys):
    morning = datetime(2026, 9, 1, 2)
    afternoon = datetime(2026, 9, 1, 6)
    unaffected = datetime(2026, 9, 2, 2)

    class DryCursor:
        def __init__(self):
            self.sql = ""

        def execute(self, sql, _params=None):
            self.sql = sql

        def fetchone(self):
            return (0,)

        def fetchall(self):
            if "GROUP BY interval" in self.sql:
                return [("1h", 2), ("4h", 3)]
            if "AS bucket FROM" in self.sql:
                assert derive_4h.BUCKET in self.sql
                off_hour_rows = (morning.replace(minute=55), afternoon.replace(minute=30))
                return [("X.JK", ts, ts.replace(hour=2 if ts.hour < 5 else 6, minute=0))
                        for ts in off_hour_rows]
            return []

    census = migration.dry_run(DryCursor())
    assert census["off_hour_affected_4h_buckets"] == [
        {"symbol": "X.JK", "bucket": morning.isoformat()},
        {"symbol": "X.JK", "bucket": afternoon.isoformat()},
    ]
    assert "2 buckets" in capsys.readouterr().out

    class VerifyCursor:
        def __init__(self):
            self.sql = ""

        def execute(self, sql, _params=None):
            self.sql = sql

        def fetchone(self):
            return (0,)

        def fetchall(self):
            if "GROUP BY interval" in self.sql:
                return [("1h", 0), ("4h", 3)]
            if "SELECT DISTINCT symbol" in self.sql:
                return [("X.JK",)]
            if "interval='4h' AND symbol = %s" in self.sql:
                value = 2 if f"FROM {migration.NEW}" in self.sql else 1
                return [("X.JK", ts, value, value, value, value, value)
                        for ts in (morning, afternoon, unaffected)]
            return []

    monkeypatch.setattr(migration, "_table_exists", lambda *_args: True)
    monkeypatch.setattr(migration, "dry_run", lambda _cur: census)
    monkeypatch.setattr(migration, "_record", lambda *_args: "/records/fake.json")
    assert not migration.verify(VerifyCursor())
    assert "V4 4h buckets: 1 mismatches" in capsys.readouterr().out
