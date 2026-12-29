# Query MonsterDB from DuckDB

**Implemented** — Run DuckDB SQL over current MonsterDB tables and join the results to local DuckDB tables, CSV or Parquet files. DuckDB owns the query. MonsterDB serves a consistent logical read through its PostgreSQL endpoint, including pending and checkpointed rows. See the [client guide](../docs/duckdb.md).

## Run the verified example

Run [duckdb-scada.sql](../examples/duckdb-scada.sql) from the repository root on the standalone SCADA host. The script installs the official PostgreSQL extension if needed and connects over loopback. For remote use, select an MDB reader identity with database access and verified TLS. DuckDB's `READ_ONLY` limits operations through the attachment. The MDB identity determines server permissions.

```powershell
duckdb :memory: -bail -f examples/duckdb-scada.sql
```

```sql
INSTALL postgres;
LOAD postgres;
ATTACH 'host=127.0.0.1 port=18081 dbname=scada user=scada sslmode=disable connect_timeout=4'
  AS mdb (TYPE postgres, READ_ONLY, SCHEMA 'public');

SELECT count(*) AS samples, count(DISTINCT "measurement") AS channels
FROM mdb.public."events"
WHERE "time" >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
  AND "time" < TIMESTAMPTZ '2026-12-24 00:01:00+00';
```

DuckDB 2.0.0's [PostgreSQL extension](https://duckdb.org/docs/2.0/core_extensions/postgres/overview) uses a binary `COPY (SELECT …) TO STDOUT` scan by default. On the original 0.5.1 installation, setting `pg_use_text_protocol = true` before attaching selected a working `SELECT` path. Setting `pg_use_binary_copy = false` alone still produced a `COPY` request in the lab. The new server supports the default scan.

### Verified results

| Check | Observation |
| --- | --- |
| Live `scada.events`, 2026-12-24 from 00:00 inclusive to 00:01 exclusive UTC | Direct DuckDB scan and native MDB SQL both returned 786 samples across 86 distinct measurement names. |
| DuckDB analysis of the same interval using `postgres_query` | Median 6 samples per measurement and maximum 34. First and last epoch nanoseconds agreed with native MDB SQL. |
| [Disposable fixture](../tests/cluster/fixtures/readings.lp) | Five writes produced four visible points. M7 averaged 22 and M8 averaged 30. A join to a DuckDB temporary lookup table returned three M7 points with mean 22. A bounded scan returned the merged temperature and pressure values. |
| Two synthetic points one nanosecond apart | Both rows arrived, but the normal PostgreSQL timestamp values were identical. Casting to `BIGINT` in MDB preserved both distinct keys. |

The live checks used the text protocol. The binary checks below use a separate instance with a snapshot of the same SCADA table. Confirm behavior again before upgrading DuckDB or its extension.

## Choose where work runs

- **DuckDB SQL over attached tables** is the default for bounded reads. Project the columns needed and give time-series queries a half-open time window. In the lab, the extension sent the requested columns, tag filter and time bounds to MDB. Inspect generated queries before relying on pushdown for more complex expressions.
- **`postgres_query`** gives explicit control over the SQL MDB executes. For a large interval, filter or aggregate there, then use DuckDB for further analysis or joins. For exact time keys, select `CAST("time" AS BIGINT) AS time_ns` inside the remote query. Casting after transfer cannot recover precision lost in the [wire codec](../src/postgres/codec.rs). Use the complete tag set alongside time for point identity.
- **[Logical Parquet exports](../docs/export-import.md)** suit repeated scans of a large fixed snapshot. Export a bounded range and use [DuckDB's Parquet reader](https://duckdb.org/docs/data/parquet/overview). Raw MDB segments can contain superseded values or deletion markers and omit pending writes. Each export pins one table independently.

The [binary COPY handler](../src/postgres/copy.rs) retains the session snapshot, query slot, cancellation and timeout while it sends batches. Its [planner](../src/sql/query.rs) shares the ordinary read-only checks. Interactive results still have a default 100,000-row limit. Separate remote statements can observe different commits. When a join requires one MDB read state, run it inside a single remote query.

## SCADA benchmark results

The optimized Windows x86-64 build ran on a temporary standalone MDB instance. It contained a logical export of `scada.events` for December 24, 2026 UTC, with 1,393,077 points across 152 measurements. The table was reloaded into four native segments. These timings apply to that one-day layout on loopback. A long-running server with more segments, concurrent users or a network hop can behave differently.

Each cell gives the **median of five repeats in milliseconds**, followed by the first execution in parentheses. DuckDB 2.0.0 used two threads and a new process per case and mode. Timing excludes startup, loading the extension and attaching. The first query can include catalog discovery. The OS file cache was left in place. Native SQL used a persistent psycopg connection. All windows start at midnight UTC and exclude the upper bound.

| Window | Points | DuckDB binary | DuckDB text | DuckDB `postgres_query` | DuckDB Parquet | Native MDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One minute | 786 | 18.8 (58.4) | 20.6 (48.7) | 17.0 (17.6) | 8.3 (11.1) | 16.1 (19.9) |
| One hour, `Meter_Input.Watt` | 974 | 11.5 (44.2) | 10.4 (43.2) | 10.3 (11.7) | 6.9 (11.4) | 7.9 (8.4) |
| One hour, all measurements | 44,893 | 34.0 (75.3) | 110.6 (151.9) | 26.2 (31.4) | 9.2 (14.6) | 19.0 (18.7) |
| One day | 1,393,077 | 472.2 (456.8) | Row limit | 66.5 (68.9) | 15.5 (16.4) | 52.7 (54.4) |

All successful queries agreed on total rows, non-null numeric values, distinct measurements and the minimum and maximum numeric values. The full-day text query failed at the normal 100,000-row cap. DuckDB pushed the time bounds, measurement filter and column selection into the attached scans. It requested `time`, `value` and `measurement`.

- **Use the binary attachment for row-level analysis.** At one hour across all channels it was 3.25× as fast as text, with 2,690,746 versus 3,464,361 bytes returned. Small windows were close. The full-day binary scan processed 2.95 million points per second including DuckDB aggregation. Sampled resident memory peaked at 68.4 MiB for MDB and 42.7 MiB for DuckDB during those scans. These are whole-process readings sampled every 10 ms.
- **For a daily summary, aggregate in MDB via `postgres_query`.** It was 7.1× as fast as transferring the rows. The reply used 545 bytes versus 81,303,338 bytes for the attached scan. Counts include protocol replies after catalog discovery, measured in a separate replay.
- **For repeated analysis of a fixed snapshot, consider Parquet.** Re-exporting the day from the temporary node took 264 ms and produced a 5.59 MiB file. Parquet timings exclude this one-time step. New writes require a fresh export.

During five additional daily binary scans (2.60 s), all 36 single-point HTTP writes to a separate disposable table succeeded. Median latency was 11.9 ms and p95 was 30.3 ms. The three-second idle baseline had 41 writes at 9.7 ms median and 36.4 ms p95. The writer waited 50 ms between responses and new requests. This short check confirms concurrent progress. It gives too few samples to estimate sustained ingest throughput or changes to tail latency.

## Repeat the SCADA benchmark

The [benchmark](../scripts/bench_duckdb.py) expects DuckDB 2.0 with the PostgreSQL extension installed, an optimized MonsterDB binary and Python with PyArrow, psycopg 3, PyYAML and psutil. From the repository root, export one closed UTC day to a fresh directory, then run the test. The export is the only command contacting the source. Keep the file private.

```powershell
monsterdb export --server http://127.0.0.1:18083 --database scada --table events --from 2026-12-24 --to 2026-12-25 --out .local/duckdb-day
$env:MONSTERDB_BIN = (Resolve-Path target/release/monsterdb.exe).Path
python scripts/bench_duckdb.py .local/duckdb-day/events.parquet --runs 5
```

The harness starts a temporary standalone node on loopback, loads native time-series segments and re-exports a logical Parquet snapshot. It compares count, non-null count, distinct measurement count, minimum and maximum against native SQL for every successful query. Output is JSON Lines. The separate network replay records SQL and server reply bytes after catalog discovery. The write test targets only a disposable table. No benchmark process opens the live data directory.

## When DuckLake would help

Revisit DuckLake if several independent clients need a shared, versioned historical dataset that stays available while MDB is offline. In that case MDB would publish validated logical snapshots and DuckDB would read them via its [DuckLake extension](https://ducklake.select/docs/stable/duckdb/usage/connecting). The direct client workflow needs neither a second catalog nor a new DataFusion provider.
