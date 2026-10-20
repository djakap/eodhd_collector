# IDX intraday bar hygiene — QCF-014

Canonical 1h bars are on the UTC hour and in IDX session hours 02–04 and
06–08. A 09:00 UTC bar is Yahoo's 16:00 WIB closing-auction stub: merge it into
the last afternoon bar (08:00, else 07:00 or 06:00), or relabel it to 08:00 if
there is no afternoon bar. The target takes the stub's close, expands its high
and low to include the stub's range, and adds its volume. The original
`created_at` is the earlier input value; if either input is NULL, it remains
NULL. Off-hour timestamps and the 05:00 lunch bar are dropped. These are rules
R1–R4 in `collectors/intraday_hygiene.py`.

The 4h series is derived from this cleaned 1h series at 02:00 and 06:00 UTC.
Merging within the afternoon bucket leaves that bucket's OHLCV unchanged;
removing the 107 off-hour live rows can change their affected buckets. The
snapshot dry run counts 1,894,451 source 1h rows, 107 off-hour rows in 99
symbols, 150 lunch rows, and 268,002 auction stubs. It expects 1,630,721
canonical 1h rows, including 4,529 relabelled stubs. These numbers describe
the 2026-09-27 MAC snapshot, not production.

Yahoo itself serves a zero-volume opening (02:00 UTC) bar on 245 of 309
matched bars from CUAN, KDSI, MLPT and FISH; ingestion did not remove that
volume. The rule marks a present zero-volume opening bar as volume unknown and
never fills it. A missing opening bar has no row to mark; it is a separate
class. Across 304,468 snapshot symbol-days with positive daily volume, 233,490
have a present zero-volume opening bar, 61,309 have a positive one, and 9,669
have no opening bar. `sum(1h volume) / daily volume >= 0.98` is the completeness
threshold. Volume-dependent strategies are refused on 1h/4h in tradingStrategy.

The migration tool supports a read-only `--dry-run`, `--build`, `--verify` and
`--swap --writers-paused`; each writes an atomic JSON record under
`HYGIENE_MIGRATION_DIR` (default `/backup/hygiene_migrations`). `--build`
creates a separate DEDUP twin and never changes the source table. `--verify`
checks interval counts, 1h session/row counts, symbol-day OHLCV, existing 4h
buckets and transformed `created_at`. `--swap` requires a passing verify record
in that directory. On the MAC snapshot, run only `--dry-run` and the read-only
volume report; no build, verify or swap.

Production order is owner-operated on LINUX: verify a backup, pause all
`stock_data` writers, deploy the code, then run dry-run, build, verify and swap
in the same memory-capped throwaway-container form of QCF-014 § 16 (not via
`docker compose exec prefect-worker`). Check at least 3 GB host headroom before
the 2 GB-capped container. From the collector directory, use this form for
each mode, adding `--build`, `--verify` or `--swap --writers-paused` in order:

```sh
docker run --rm --memory=2g --memory-swap=2g --network eodhd_collector_default \
    --env-file .env -e QUESTDB_HOST=questdb -e QUESTDB_PG_PORT=8812 \
    -v eodhd_collector_backups:/backup eodhd_collector-prefect-worker \
    python scripts/migrate_intraday_hygiene.py
```

Keep its migration records on the backup volume;
the swap needs the passing verify record in that directory. Resume writers,
then run the DATA-003 repair and inspect the next nightly guard. Old
`stock_data` is retained as `stock_data_prehygiene` for rollback. Results
measured before the swap are not directly comparable with post-swap intraday
research and require re-baselining.
