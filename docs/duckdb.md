# Query MonsterDB from DuckDB

Use the [DuckDB PostgreSQL extension](https://duckdb.org/docs/2.0/core_extensions/postgres/overview) to query live tables. MonsterDB resolves current rows from memory and Parquet at the session's read snapshot. DuckDB can then join them to its local tables or files.

## Attach a database

Start the [local example](../README.md#five-writes-four-points) and load its five writes. Run this in DuckDB. The extension requires installation only once per DuckDB version.

```sql
INSTALL postgres;
LOAD postgres;
ATTACH 'host=127.0.0.1 port=8087 dbname=lab user=lab sslmode=disable'
    AS mdb (TYPE postgres, READ_ONLY, SCHEMA 'public');

SELECT machine, count(*) AS points, avg(temperature) AS mean_c
FROM mdb.public.readings
GROUP BY machine ORDER BY machine;
```

M7 has three points averaging 22 °C. M8 has one point at 30 °C. Repeating the query after a commit reads the new values. Use `DETACH mdb;` when done.

This example uses the standalone loopback administrator. `READ_ONLY` constrains the DuckDB attachment. Use a scoped reader account and verified TLS for a remote deployment. Follow the [connection and account guide](operations.md). Keep credentials out of saved SQL.

On older MDB builds that reject COPY, run `SET pg_use_text_protocol = true;` after loading the extension and before attaching. This selects the text path and its regular result limits.

## Choose where to aggregate

An attached scan lets DuckDB evaluate the query. Select just the columns needed and filter the time range. Check the actual remote SQL with `SET pg_debug_show_queries = true;` during development. The extension can push supported filters and projections down to MDB.

For wide intervals, execute the aggregate in MonsterDB and pass only the result to DuckDB. The inner SQL uses MDB syntax. This example groups a day of readings on the standalone SCADA database attached as `mdb`.

```sql
SELECT * FROM postgres_query('mdb', $$
    SELECT measurement, count(*) AS samples, avg("value") AS mean_value
    FROM events
    WHERE "time" >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
      AND "time" <  TIMESTAMPTZ '2026-12-25 00:00:00+00'
    GROUP BY measurement
$$) ORDER BY samples DESC;
```

For a consistent join of several MDB tables, put the entire join inside one remote query. Independent scans can use different connections. For repeated analysis of a fixed snapshot, another option is [a logical Parquet export](export-import.md). Raw internal segments can contain superseded values, deletions and only part of the current data.

**Exact timestamps.** PostgreSQL represents timestamps in microseconds. Select `CAST("time" AS BIGINT) AS time_ns` **inside** `postgres_query` to transfer signed UTC epoch nanoseconds. Casting after transfer loses the last three digits. Keep all tag columns when matching point keys. The [SCADA script](../examples/duckdb-scada.sql) demonstrates both query paths.

## Binary COPY

Clients can request a [PostgreSQL binary stream](https://www.postgresql.org/docs/16/sql-copy.html) over the existing PostgreSQL port. Send one command through a COPY-capable client.

```sql
COPY (SELECT machine, temperature FROM readings WHERE machine = 'M7')
    TO STDOUT (FORMAT binary);
```

- Also supported are `COPY readings TO STDOUT (FORMAT binary)` and column lists such as `COPY readings (machine, pressure) TO STDOUT (FORMAT binary)`. A reader with access to the database can use these commands.
- The query runs through the read-only planner. The stream retains the query slot, snapshot and statement deadline until transmission finishes. A slow receiver can time out. On cancellation or any error, discard the partial output. Use `ROLLBACK` after a failed command inside a transaction.
- COPY streams batches and can exceed the interactive `MAX_QUERY_ROWS` and 32 MiB collected-result limits. Ordinary SELECT still enforces both. Query memory budgets and the [configured timeout](operations.md) apply.
- Bind parameters, combined statements, file and program destinations, extra format options, CSV, text and COPY FROM are unsupported. For writes use [ingestion](ingestion.md) or [Parquet import](bulk-import.md).

## Reproduce the checks

Install the postgres extension in DuckDB, build MonsterDB, and run `npm run test:duckdb` from `api`. The [probe](../api/duckdb.mjs) starts a disposable node, verifies reader permissions, compares results with native SQL and observes a correction across a checkpoint. Set `MONSTERDB_BIN` or `DUCKDB_BIN` to an alternate executable. `DUCKDB_EXTENSION_DIRECTORY` selects a local DuckDB 2.0 extension cache.

From the repository root, `cargo test --locked --test process binary_copy_out` checks the wire stream with an independent PostgreSQL driver. See the [SCADA measurements](../plans/duckdb.md#scada-benchmark-results) for the performance comparison.
