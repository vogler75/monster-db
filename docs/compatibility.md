# Compatibility and limits

[Home](../README.md) · [Test plan](testing.md) · [SQL and JSON](json-sql.md) · [Operations](operations.md)

MonsterDB implements the profiles below. All examples use the `lab` database. On the [standalone configuration](../README.md#start-a-local-database), PostgreSQL uses port 8087, Influx and Prometheus use port 8086, and management uses port 8089. The [cluster launcher](../tests/cluster/README.md) uses different ports.

## Client evidence

These checks used fresh local data. The example database, user and client host were `lab`, `lab` and `127.0.0.1`. The suites allocate their own ports. These local results do not measure production or cross-site latency.

| Interface | Client or reference | What was exercised |
|---|---|---|
| PostgreSQL | [DuckDB 2.0.0](duckdb.md) | Read-only attachment, binary COPY, live corrections, local joins, filtered scans, remote aggregation and exact nanosecond keys |
| PostgreSQL | Rust postgres 0.19, tokio-postgres 0.7 and Node pg 8 | Simple and extended commands, binary parameters, JSON types, transactions, error recovery, joins and restart |
| PostgreSQL | psql 17 | Connect, list objects with `\dt`, describe with `\d` and `\d+`, join records to readings |
| PostgreSQL | DBeaver 26.3.0 with its PostgreSQL JDBC driver | Actual desktop connection in an isolated workspace, schema expansion, column types and the [report](../tests/cluster/fixtures/report.sql) in the editor. M7 returned site A, three samples, average 22 and three pressures. M8 returned B, one sample, average 30 and one pressure. The automated test separately covers captured metadata queries. |
| PostgreSQL | PostgreSQL JDBC 42.7.12, psycopg 3.3.11 and Npgsql 10.0.2 | Reused prepared commands for M7 and M8, metadata or typed results, timestamps, JSONB, NULL and errors. See the [driver probes](../tests/clients/). |
| JSON SQL | PostgreSQL 17 reference container | Compare the six SQL examples and additional precision and null checks to MonsterDB |
| JSONB expressions | PostgreSQL 17 reference container | Compare result types and values of 35 expressions over 2,000 document pairs before and after checkpoint and restart |
| Parquet | PyArrow 27.0.0 | Verify all three replicas with an independent C++ reader for JSON and JSONB, Zstandard, Decimal128 and nanosecond UTC timestamps |
| InfluxQL | InfluxDB 1.8.10 | Discovery, quoted identifiers, regex matching, repeated timestamps, windows, gaps, error handling and epoch conversions |
| Dashboard | Grafana 12.4.0 with its built-in InfluxDB data source | Connection and discovery, GET and POST, variables, saved [two-panel dashboard](../tests/grafana/machines.json), independent reference values and leader loss |
| PromQL | Prometheus 3.5.0 with a seeded reference TSDB | Instant and range vectors, labels, lookback, missing data and window boundaries |
| Management | Chrome, GraphQL HTTP and WebSocket clients | Live introspection, all example operations, server-side authorization, desktop and narrow viewport console flows |
| Routing | HAProxy 3.2 | Stable addresses for UI, GraphQL, PostgreSQL and Influx during a partition, failover and restart |

The saved Grafana dashboard is a reproducible fixture. No customer dashboard exports were present in the project. Verify additional queries before migrating a specific installation.

## PostgreSQL interface

Use a normal driver, set the database and username explicitly, and configure verified TLS with a generated token for the secure profile. SQL implements a PostgreSQL-oriented subset over one database per session. Protocol negotiation includes prepared statements, bind/describe/execute, standard result formats and cancellation. The `pg_catalog` and `information_schema` projections target discovery by the clients above. `pg_relation_size`, `pg_table_size`, `pg_total_relation_size` and `pg_database_size` return published Parquet bytes, without data that is still in memory. Indexes have no files of their own, so their size is 0. The version banner is a negotiation value. Do not select PostgreSQL plugins, server internals or administrative tools solely from that value.

| Area | Behavior |
|---|---|
| Tables | `CREATE TABLE` with an explicit primary key, possibly composite. `CREATE TIMESERIES TABLE` with `TIME` and `TAGS`. `CREATE DATABASE` and [`DROP DATABASE`](operations.md#dropping-a-database), adding a column, dropping a table and creating or dropping a [measurement](architecture.md#existing-sql-tables-as-measurements) on an existing table, optionally [joined with a lookup table](architecture.md#measurements-joined-with-a-lookup-table). See [column rules and indexes](#column-rules-and-indexes). DDL inside a transaction [commits at once](#ddl-in-a-transaction). |
| Views | `CREATE [OR REPLACE] VIEW` and `DROP VIEW [IF EXISTS]` for [read-only queries with a name](#views). |
| Property graphs | [SQL/PGQ subset](graphs.md#sql-and-time) with `CREATE PROPERTY GRAPH`, `DROP PROPERTY GRAPH` and `GRAPH_TABLE` in SQL. Use bounded walks, mapped tables and typed signal relations. The [examples](../tests/graph/fixtures/) run with PostgreSQL clients. |
| Relational changes | `INSERT ... VALUES`, `INSERT ... SELECT`, `INSERT ... ON CONFLICT DO NOTHING` or `DO UPDATE`, ordinary single-table `UPDATE` and `DELETE`, including supported `RETURNING` projections. Existing keys give `23505` without `ON CONFLICT`. |
| Queries | Read-only DataFusion plans over registered local sources, projections, predicates, aggregates, sorting, joins, CTEs, grouping and time buckets with `date_bin` or [`time_bucket`](#time-buckets). External file and network table functions are disabled. |
| Text patterns | `LIKE`, `~` and `SUBSTRING(text FROM 'pattern')`. The latter returns the first group of the regular expression, or the whole match without a group. Patterns use the [Rust syntax](https://docs.rs/regex/latest/regex/#syntax), which has no back references. |
| Conversions | `to_char(time, 'pattern')` with years, months, days, hours, minutes, seconds and quoted text, such as `'YYYY-MM-DD"T"HH24:MI:SS'`. Other patterns such as `Month` give `0A000`. `convert_from(bytes, 'UTF8')` reads binary data as text. |
| Transactions | `BEGIN`, `BEGIN READ ONLY`, `COMMIT` and `ROLLBACK`. A snapshot is pinned at begin and includes the session's own writes. An explicit transaction can read time series and write ordinary tables. Autocommit treats each statement independently, including semicolon-separated simple commands. In the extended protocol, all changes of ordinary tables up to `Sync` commit together, as a JDBC batch expects. |
| Conflicts | Written keys are checked against the read index. After a concurrent change to the same key, MonsterDB [runs the statements again](#concurrent-changes). If their results differ, the commit fails with `40001`. Retry the entire transaction then. Disjoint writes can exhibit write skew. Serializable isolation, distributed transactions and savepoints are outside this profile. |
| Time series | Use Line Protocol or SQL `INSERT` in autocommit. The point key is timestamp plus its complete tag set. A supplied field replaces the prior value. An omitted field survives. An explicit nullable SQL field can be cleared with `NULL`. Tags cannot be empty. Omit absent optional tags. Explicit NULL tags are rejected. `DELETE FROM t WHERE time < x` in autocommit [removes old points](#deleting-old-points). |
| Session features | UTF-8, UTC, supported `SET` and `SHOW` options, `RESET`, `DEALLOCATE` and `DISCARD ALL`. See the [actual settings](../src/sql/preferences.rs). |
| Binary export | `COPY (SELECT …) TO STDOUT (FORMAT binary)` and `COPY table (columns) TO STDOUT (FORMAT binary)` stream rows from a single read snapshot. Send COPY as its own command. See [limits and examples](duckdb.md#binary-copy). |
| Binary import | `COPY table (columns) FROM STDIN (FORMAT binary)`, as `CopyFrom` of the Go driver pgx sends it. All rows are one commit of up to 100,000 rows and 16 MiB, or part of an open transaction. |
| Scope | The current engine has no unique indexes besides the primary key, custom PostgreSQL extensions, procedural language such as `DO` blocks, text or CSV COPY, server-side COPY files or cross-database queries. It uses its own control plane for identities and settings. |

SQL types include `BOOLEAN`, `INTEGER`, `BIGINT`, `UINT64`, `REAL`, `DOUBLE PRECISION`, `DECIMAL(p,s)`, `TEXT`, `TIMESTAMPTZ`, `JSON`, `JSONB`, `BYTEA`, `TEXT[]` and `BIGINT[]`. Decimal precision is at most 38. Unqualified `NUMERIC` defaults to precision 38 and scale 12. `SMALLINT` uses the 32-bit type and `VARCHAR(n)` uses text storage. The length modifier does not impose a character limit. PostgreSQL binary timestamps are microsecond values while native timestamps and point identity use signed UTC nanoseconds. Do not use a round trip through a microsecond timestamp to identify points closer together than a microsecond.

### Column rules and indexes

Ordinary tables support the following in `CREATE TABLE`. Time series accept none of it.

| Rule | Behavior |
|---|---|
| `DEFAULT` | A constant, `now()` or `CURRENT_TIMESTAMP`, or `EXTRACT(EPOCH FROM now())::BIGINT` for the time in seconds. `ALTER TABLE ... ADD COLUMN` also accepts it. |
| `SERIAL`, `BIGSERIAL`, `GENERATED ... AS IDENTITY` | Increasing numbers. The leader reserves blocks of 1,000, so gaps are normal, for example after a restart. |
| `CHECK` | A condition on the columns of one row |
| `REFERENCES` | One column that refers to the primary key of another table, with `ON DELETE CASCADE` or without an action |
| `CREATE INDEX` | One or more columns, optionally with a `WHERE` condition. An index makes conditions and `ORDER BY ... LIMIT` faster and keeps its values in memory. `UNIQUE` is not supported. |

[Active/active](active-active.md) rejects identity columns and foreign keys, because both writers could assign the same number or break a reference.

### DDL in a transaction

A statement such as `CREATE TABLE` inside `BEGIN` takes effect immediately, and `ROLLBACK` does not undo it. The server reports this in a notice. After uncommitted changes of rows the statement fails with `25001`. Commit them first. A `REPEATABLE READ` transaction rejects it as well once it has read something, because its snapshot would change.

### Concurrent changes

PostgreSQL waits when two sessions change the same row. MonsterDB detects the conflict at commit and then runs the statements of the transaction again on the current data. It commits only if the client would have seen the same results and row counts. Otherwise the commit fails with `40001`.

- `SET monsterdb.conflict_counts = 'lower'` also accepts an `UPDATE` or `DELETE` that finds fewer rows than the client was told. Use it for clients that ignore these counts.
- `SELECT ... FOR UPDATE` works in an explicit transaction. It does not lock. MonsterDB notices a concurrent change only for rows that the transaction changes itself, so also update the row that you read `FOR UPDATE`. `SKIP LOCKED` never skips a row.

### Deleting old points

`DELETE FROM readings WHERE time < x` removes all older points of a time series at once, whatever their number, and returns how many there were. The condition can use `<=` and an expression without columns, such as `now() - INTERVAL '30 days'`.

- Other conditions, `RETURNING` and explicit transactions are not supported here.
- The disk space is released after a later checkpoint.
- A point that arrives afterwards with an older time is stored as usual.
- Imported history is only deleted in whole files. If `x` lies within one, the statement fails and names the time to use instead.
- [Active/active](active-active.md) does not support it.

### Views

A view gives a query a name. It copies no data and always shows the current rows of its sources.

```sql
CREATE VIEW events AS
  SELECT time, machine AS tag, 'temperature' AS type, temperature AS value FROM readings
UNION ALL
  SELECT time, meter, 'power', CAST(power AS DOUBLE PRECISION) FROM energy;

CREATE OR REPLACE VIEW events_view AS
SELECT events.time, tags.name AS tag, events.type, events.value, tags.alias
FROM events JOIN tags ON events.tag = tags.name;
```

- **Sources.** A view can read tables, measurements joined with a lookup table and other views of its database. System catalogs and parameters are rejected. A view cannot read itself, directly or through other views.
- **Names.** Views share one namespace with tables and measurements. A list such as `CREATE VIEW v (a, b) AS ...` renames the first columns. Column names must be unique.
- **Fixed columns.** `SELECT *` keeps the columns that existed at creation. Replace the view to include later ones. A replacement can add columns at the end. To remove, rename or retype a column, drop the view first.
- **Dependencies.** A table, measurement or view cannot be dropped while a view, [graph projection or signal binding](graphs.md#what-gets-bound), or [Influx database](architecture.md#influx-database-names) depends on it. `CASCADE` is not supported.
- **Roles.** Creating, replacing and dropping a view needs the same role as for tables. Every reader of the database can query it. In active/active mode these changes need the catalog owner and a connection to the other writer.
- **Clients.** Views appear in `information_schema` and `pg_catalog` with their definition. The definition is stored as parsed text, so formatting and comments are lost. The database tree of the web console does not list them.
- **Speed.** Filters reach each source of a view if they compare plain source columns. Always limit the time range of a union over many tables, because every query plans all of its branches. `ORDER BY time DESC LIMIT n` reads only the [newest rows](#newest-and-oldest-rows), also through a view. New tables are not added to a union automatically.

Materialized, temporary and writable views are not supported. More than 64 set operations in one query are accepted only if all of them are `UNION ALL`.

### Example

Connect with a PostgreSQL client to an empty lab. The [web query editor](management.md#changes-in-the-query-editor) runs DDL one statement at a time.

```sql
CREATE TABLE machines (
    machine TEXT PRIMARY KEY,
    site TEXT NOT NULL,
    properties JSONB
);
INSERT INTO machines VALUES ('M7', 'A', '{"model":"Press"}'), ('M8', 'B', '{}');
```

Write the [sample points](../tests/cluster/fixtures/readings.lp) with the command in the [quick start](../README.md#start-a-local-database), then join the two tables.

```sql
SELECT m.machine, m.site, m.properties->>'model' AS model,
       count(*) AS samples, avg(r.temperature) AS mean_c
FROM machines AS m JOIN readings AS r ON m.machine=r.machine
GROUP BY m.machine, m.site, m.properties->>'model'
ORDER BY m.machine;
```

For nested operators, prepared parameters, path policies, typed generated columns and differences between SQL and JSON nulls, use the [JSON guide](json-sql.md). The PostgreSQL OIDs for JSON, JSONB and text are 114, 3802 and 25. JSONB binary values use the PostgreSQL format version byte. Programs handling large integers should use a lossless parser or select `->>` to avoid numeric rounding in the client.

### Time buckets

`time_bucket(width, time)` groups times as in TimescaleDB, for example in Grafana panels:

```sql
SELECT time_bucket('1 minute', time) AS time, machine, avg(temperature)
FROM readings
GROUP BY 1, 2
ORDER BY 1;
```

- The width is an interval or a string such as `'15 minutes'`, `'1 week'` or `'1 month'`.
- Buckets are aligned in UTC. Weeks start on Monday, and months and years on their first day.
- An optional third argument, a timestamp, moves the start of the buckets: `time_bucket('1 day', time, TIMESTAMPTZ '2025-01-01 06:00:00+00')`.
- Time zones, an offset and integer widths are not supported.

`date_bin` does the same with 1970-01-01 as its default origin, so its weeks start on Thursday.

### Newest and oldest rows

`ORDER BY time DESC LIMIT n` needs no time range. The query reads a window at the newest end of the time series and widens it only if the result has fewer than `n` rows. `ASC` starts at the oldest end.

```sql
SELECT events.time, events.tag, events.value, tags.alias
FROM events JOIN tags ON events.tag = tags.name
ORDER BY events.time DESC LIMIT 10;
```

This works with column aliases, filters, joins, `DISTINCT`, `UNION ALL` and views, for up to 65,536 rows including `OFFSET`. The time column of the series must be the first sort column, without an expression around it. Window functions and aggregates that do not group by this column read all rows.

**Filters on tags** keep this fast, even if the tag was last written years ago. With `=`, `IN` or `LIKE 'text%'` on a plain tag column, the windows hold only rows with matching tags, and [imported files](bulk-import.md) without them are skipped:

```sql
SELECT time, value FROM events
WHERE measurement = 'PV.Calc.BurnWatt' AND value IS NOT NULL
ORDER BY time DESC LIMIT 1;
```

Other conditions, such as `value IS NOT NULL` or `value > 100`, are checked on the rows that were read. If fewer than `n` rows match, the query reads all rows with these tags, or the whole series without a tag filter. Add a time range when you search for rare values. After an import, a query opens every file until the server has indexed the tags in the background. [EXPLAIN ANALYZE](management.md#query-plan) shows how many files were skipped.

### Limits

- A SQL request is limited to 8 MiB, 200,000 tokens and 256 statements. An extended-protocol prepared command contains one statement. A session tracks up to 1,024 prepared statements within a 32 MiB text budget.
- Each commit has a 16 MiB logical size estimate and up to 100,000 mutations. The estimate includes key and in-memory cell sizes. Without active/active, a commit can also delete up to 2,000,000 rows. A compact input body can exceed this budget after binding. Split large loads and migrations deliberately.
- An explicit transaction lasts at most five minutes. A timed-out statement inside a transaction requires rollback. PostgreSQL clients receive results of any size, because the server sends rows beyond 32 MiB or the configured row limit while the query runs. The query starts again for this, so a large result takes longer. All other interfaces keep both limits. Use `LIMIT` and a stable key predicate there.
- A query can use about 230 MiB of working memory. A join holds its smaller input in memory, chosen from the row counts of the tables whatever their order in the query. Joining two large tables can fail with `53200`.
- JSON inputs are limited to 1 MiB, nesting depth 64 and 131,072 nodes. A table supports up to 1,024 columns. An encoded key is limited to 16 KiB.

## InfluxDB 1.8 profile

Grafana can use its InfluxDB data source in InfluxQL mode. Set the database, HTTP URL of a data endpoint and method GET or POST. Use a reader account with verified HTTPS and Basic authentication for a secure deployment. When Grafana runs in Docker Desktop and MonsterDB runs on the host in the local lab, use `host.docker.internal` in place of the container's own `127.0.0.1`. Import the [fixture dashboard](../tests/grafana/machines.json) after loading the sample points. See [the mapping example](architecture.md#influxdb-18-and-grafana) for native and read-only views.

| Request | Behavior |
|---|---|
| `GET /ping` | HTTP 204 with Influx profile and MonsterDB version headers |
| `POST /write?db=lab&precision=s` | UTF-8 Line Protocol. Gzip input is accepted. HTTP 204 indicates a committed batch. |
| `GET /query`, `POST /query` | Supply `q`, optional `db` and `epoch` as query parameters or form data. One result per statement. Quoted sources, `autogen`, aliases, regex filters, tag and time predicates, optional grouping, limits and offsets. |
| Database names | A name can point to a MonsterDB database, one shared table or a read-only query. See [Influx database names](architecture.md#influx-database-names). |
| Discovery | `SHOW DATABASES`, `SHOW RETENTION POLICIES`, `SHOW MEASUREMENTS`, `SHOW FIELD KEYS`, `SHOW TAG KEYS` and `SHOW TAG VALUES` |
| Aggregates | `mean`, `sum`, `count`, `min`, `max`, `first`, `last`, `spread` and `stddev` |
| Math | `+`, `-`, `*`, `/`, `%` and parentheses on fields and aggregates in `SELECT`, for example `"value" * -1` or `mean("value") / 1000`. See [math in SELECT](#math-in-select). |
| Windows | `GROUP BY time(duration, offset)` with an optional offset and tag keys. Gap policies include `fill(null)`, `fill(none)`, `fill(previous)`, `fill(linear)` and numeric constants. |

The default time unit for writes is nanoseconds. Supported units include `ns`, `us`, `ms`, `s`, `m` and `h`. Omitted timestamps use one server timestamp per batch. For repeated points, the last supplied value of each field wins. Reordering tags preserves the key. Strings remain text unless a document field was declared explicitly. Generated columns cannot be written directly. The first valid batch can create a native measurement and columns. A bad point rejects the **whole batch**, including its schema changes. The default retention policy name is `autogen` and there is no automatic expiration of measurements.

Use a 16 MiB maximum HTTP body and the commit limits above. The query evaluator has a 64 MiB working budget, up to 50,000 series groups and bounds on output points and buckets. Limit time windows on large datasets. Chunked results, arbitrary InfluxQL, Flux and InfluxDB 2 or 3 management APIs are outside this profile.

### Math in SELECT

Without `AS`, the column is named after the fields and functions used, such as `value`, `mean` or `a_b`. `fill()` applies before the math, so `mean(v) * 2` with `fill(1)` gives 2 in an empty window. A missing operand gives null. Integers divide as floats and division by zero gives 0.

Unlike InfluxDB 1.8, an integer overflow is an error, unsigned fields can become negative and always divide as floats, and a float `% 0` gives null.

Math inside a function such as `mean(v * 2)`, on wildcards or in `WHERE`, and functions such as `abs()` are not supported.

## Prometheus query profile

The read-only `/api/v1` endpoints accept GET and form POST. Use `query` with `time` or `query_range` with `start`, `end` and `step`. Discovery supports `series`, `labels` and `label/{label}/values` with `match[]` selectors. A numeric field becomes `measurement_field`. For example, `readings_temperature{machine="M7"}` at `1735689660` yields 24. A metric name collision is an error. Tags become labels when valid for this profile.

- Instant vector selectors, label matchers, positive and negative offsets, supported range functions and `sum`, `count`, `min`, `max`, `avg` and `group` aggregations are available. The [PromQL planner](../src/prometheus/fusion.rs) builds DataFusion plans for HTTP queries, label discovery and console jobs.
- Range functions include `avg_over_time`, `sum_over_time`, `count_over_time`, `min_over_time`, `max_over_time`, `last_over_time`, `present_over_time`, `stddev_over_time`, `stdvar_over_time`, `changes`, `resets`, `irate` and `idelta`. Range selection excludes the left endpoint and includes the right. See [reference expectations](testing.md#optional-prometheus-profile).
- The latest source point wins inside a millisecond. Instant selectors use a five-minute lookback. Values in the response are strings. Range queries permit up to 11,000 evaluation points per series. The evaluator bounds input samples at two million and output samples at 250,000.
- Full PromQL, Remote Write, Prometheus service discovery and scrape transport are outside this version. Use the supported write interfaces to ingest points.

## Management and retries

[The GraphQL contract](../api/schema.graphql) is the runtime schema. Use the [management guide](management.md) for examples and the [operations guide](operations.md) for live settings and recovery. Jobs can be read through any active voter while their owner remains available. Store result IDs and cursors as opaque strings. Job results expire and are local to the executing node.

| Outcome | Client action |
|---|---|
| SQL commit response received, HTTP write 204 or GraphQL receipt `APPLIED` | The leader has applied the committed change. In cluster mode it met the durable majority requirement. |
| SQL `40001` | Re-read the current state and repeat the entire transaction. |
| Input failure or definite rejection | Correct the cause. For a changed request use a fresh ID. Do not retry a rejected payload with the same ID and different contents. |
| Lost reply, timeout after submission, leadership change or `PENDING` | The operation may have committed. For schema or settings mutations look up `operation(requestId:)` before deciding. For a keyed Line Protocol batch repeat the same database, precision, parameters, body and identity with the original `Idempotency-Key`. |
| Unknown outcome for unkeyed SQL | Reconcile with application records. An application can include a unique operation key in its own transaction. An automatic replay can apply changes twice. |

For a keyed write or administration mutation the retention period is 24 hours. Keys are scoped to a principal. Use a different ID for each logical change and keep the clocks synchronized between nodes. Supplying different content with a live ID is rejected. A validation error before submission may have no receipt. Query jobs have a separate, shorter lifetime. A restored cluster starts a fresh retry history.
