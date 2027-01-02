![MonsterDB — SQL, JSON and time series](docs/monsterdb.svg)

# MonsterDB

**One database for your measurements and everything around them, stored in open Parquet files. You own your data.** MonsterDB combines [time series](docs/ingestion.md), relational tables, [JSON documents](docs/json-sql.md) and property graphs, and a single SQL query can join them. **[Graphs](docs/graphs.md) show how your measurements are connected:** model plants, rooms, sensor groups or power networks as trees and networks, and link them to the readings you already store. Links can have start and end dates, so you can ask which meters a feeder supplied at noon last Tuesday and what they measured, even if the wiring has changed since. Tables are stored as compressed Apache Parquet. [Export any table](docs/export-import.md) while the server is running and open the file in DuckDB or any other tool that reads Parquet.

**It works with the tools you already use.** Write with Influx Line Protocol, query with SQL, InfluxQL or PromQL, and plot the results in Grafana. PostgreSQL clients connect directly, and [DuckDB](docs/duckdb.md) can attach to the live tables. The built-in [MCP server](docs/mcp.md) lets AI clients query your data and build graphs with the permissions you grant. One Rust binary contains the database and its web console, where you can also browse and edit graphs. Run it on a single machine, as a [simple two-node pair](docs/replication-modes.md) (active/passive or active/active), or as a Raft cluster with automatic failover.

[Quick start](#start-a-local-database) · [Ingestion](docs/ingestion.md) · [SQL and JSON](#join-readings-to-machines) · [Grafana](#plot-the-same-points-in-grafana) · [Property graphs](#connect-measurements-with-property-graphs) · [Clustering vs. redundancy](docs/replication-modes.md) · [Test a failover](#test-a-failover) · [Documentation](#documentation)

[Node configuration](docs/configuration.md) | [Standalone YAML](examples/standalone.yaml) | [Generated JSON Schema](schemas/monsterdb-config.schema.json) | [MCP server for AI clients](docs/mcp.md)

## Start a local database

**Version 0.7.0** · [Release notes and upgrade steps](docs/operations.md#upgrading-to-07) · Rust 1.95+ · Native compiler toolchain · CMake

Download a [GitHub release](https://github.com/vogler75/monster-db/releases) for Debian amd64 or Windows x86-64. See [release builds](docs/testing.md#github-releases) for tag and verification instructions.

If you have the Windows ZIP, follow the [packaged quick start](docs/getting-started.md). To build from source, run these commands from the repository root in PowerShell. The console is embedded in the binary.

```powershell
cargo build --locked --release
.\target\release\monsterdb.exe init --dir monsterdb-local
.\target\release\monsterdb.exe serve --config .\monsterdb-local\node.yaml --bootstrap
```

On Linux or macOS, use `./target/release/monsterdb` and forward slashes. Choose an unused directory for `init`. **Use `--bootstrap` only once.** Stop with Ctrl+C and restart with the same `serve` command, omitting `--bootstrap`.

| Local endpoint | What to use |
| --- | --- |
| [Browser console](http://127.0.0.1:8089/ui/) | Browse tables, run SQL and monitor the node |
| `127.0.0.1:8087` | PostgreSQL clients, database `lab`, user `lab`, no password |
| `http://127.0.0.1:8086` | Influx writes, InfluxQL and the supported Prometheus APIs |
| `http://127.0.0.1:8089/graphql` | Manage schema, settings and queries through GraphQL |

The default lab binds to loopback. See [Operations](docs/operations.md) for authenticated TLS deployments.

### Five writes, four points

From a second PowerShell terminal in the repository root, send the [five-line fixture](tests/cluster/fixtures/readings.lp).

```powershell
Invoke-WebRequest -Method Post -Uri 'http://127.0.0.1:8086/write?db=lab&precision=s' -InFile tests/cluster/fixtures/readings.lp -ContentType 'text/plain'
```

Open the [SQL editor](http://127.0.0.1:8089/ui/#query) and run this query.

```sql
SELECT machine, count(*) AS points, avg(temperature) AS mean_c
FROM readings
GROUP BY machine
ORDER BY machine;
```

| machine | points | mean_c |
| --- | ---: | ---: |
| M7 | 3 | 22 |
| M8 | 1 | 30 |

Why four points? The last two lines report temperature and pressure for M7 at the same instant. MonsterDB identifies a point by its measurement, complete tag set and timestamp. The pressure write adds a field and preserves the temperature.

## Join readings to machines

Connect with `psql -h 127.0.0.1 -p 8087 -U lab -d lab` or another [supported PostgreSQL client](docs/compatibility.md). Use the client for transactions and bulk inserts. The web SQL editor also runs single statements that create tables or change rows.

```sql
CREATE TABLE machines (
    machine TEXT PRIMARY KEY,
    site TEXT NOT NULL,
    properties JSONB
);

INSERT INTO machines VALUES
    ('M7', 'Hall A', '{"model":"Press"}'),
    ('M8', 'Hall B', '{"model":"Pump"}');

SELECT m.site, m.properties->>'model' AS model,
       avg(r.temperature) AS mean_c
FROM machines AS m
JOIN readings AS r ON r.machine = m.machine
GROUP BY m.site, m.properties->>'model'
ORDER BY m.site;
```

The result ties the **22 °C** average to the press in Hall A and **30 °C** to the pump in Hall B. This join uses each machine’s current site. If machines move and you need their location at measurement time, keep a location history.

To use the site in Grafana or Prometheus as well, publish the join as a [measurement](docs/architecture.md#measurements-joined-with-a-lookup-table):

```sql
CREATE MEASUREMENT plant ON readings
  LEFT JOIN machines ON machines.machine = readings.machine
  TAGS (site) FIELDS (temperature, pressure);
```

## Plot the same points in Grafana

1. Add Grafana’s built-in **InfluxDB** data source, select **InfluxQL**, and use database `lab`. For Grafana running directly on the same host, set the URL to `http://127.0.0.1:8086`.
2. Import the [example dashboard](tests/grafana/machines.json) and select the data source.
3. Set the time range to **January 1, 2025, 00:00–00:02 UTC**. The fixture uses fixed timestamps, so a relative range such as “last hour” will appear empty.

To send an InfluxQL query to the endpoint directly, run this in PowerShell.

```powershell
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8086/query' -Body @{db='lab'; q="SELECT mean(temperature) FROM readings WHERE time >= '2025-01-01T00:00:00Z' AND time < '2025-01-01T00:02:00Z' GROUP BY time(1m), machine fill(none)"} | ConvertTo-Json -Depth 10
```

The result has one mean per minute and machine: **21 °C** and **24 °C** for M7, **30 °C** for M8.

## Connect measurements with property graphs

Which temperature sensors were in the living room when the readings arrived? Place the same channels in a location tree and a sensor group. The embedded **Graphs** page can intersect the two, chart one-minute means and open the generated SQL in the editor. Dated links also model industrial networks, such as a feeder switching from one meter to another.

[Try the two-tree demo](docs/graphs.md#try-the-two-trees) · [Query a plant with SQL/PGQ](docs/graphs.md#sql-and-time) · [Build a graph through MCP](docs/mcp.md#graph-tools)

## Query MonsterDB from an AI client

The optional [MCP server](docs/mcp.md) lets a client learn the SQL dialect, inspect time-series and relational tables, run SQL, InfluxQL and PromQL, and explain query plans. For example, ask it to find a meter's numeric field, calculate one-minute averages for yesterday and report the server execution time.

Start with the [read-only loopback example](examples/mcp.yaml) and connect over Streamable HTTP at `http://127.0.0.1:18084/mcp`. MCP is disabled until configured. For bearer tokens on a trusted test LAN, see [LAN HTTP](docs/mcp.md#token-access-over-lan-http). To let a client change data or schema, grant explicit scopes and enable [`mcp.auto_approve`](docs/mcp.md#safely-change-data-or-schema).

## Under the hood

| Component | Role |
| --- | --- |
| **Apache Arrow + DataFusion** | Execute SQL, InfluxQL and PromQL over a consistent view of recent writes and Parquet segments. |
| **Parquet + Zstandard** | Store compressed columns. Time bounds and tag filters help skip unrelated data. |
| **OpenRaft** | Order committed changes and recover returning voters through log replay or snapshots. |
| **GraphQL + embedded console** | Inspect replication, create tables, change settings and page through results. |

Ordinary SQL tables support snapshot transactions across multiple tables in one database. Time-series writes use autocommit. DDL takes effect immediately, also inside a transaction. The [Parquet import guide](docs/bulk-import.md) covers creating a table, mapping files to an existing schema and resuming verified uploads. Imported historical ranges are sealed against overlapping writes.

## Choose a replication mode

[Compare clustering, active/passive and active/active](docs/replication-modes.md) to see which writes survive a failure, how to route clients and what happens when a node returns. Each node needs space for the whole dataset.

| Deployment | Who can write during a link failure? |
| --- | --- |
| [Standalone](docs/configuration.md) | The single node keeps one copy. |
| [Active/passive](docs/redundancy.md) | The active can continue with one copy. The passive serves local reads. Switch writers explicitly. |
| [Active/active](docs/active-active.md) | Both writers accept ordinary SQL transactions and eligible measurements. The newest row or delete wins per primary key. The newest value wins per measurement field. |
| [Majority cluster](docs/operations.md) | The side with a majority elects a leader. A three-voter cluster needs two durable copies to acknowledge a write. |

Try [SQL writes on both nodes](docs/active-active.md#try-ordinary-sql-on-both-writers) or the [disconnected write example](docs/active-active.md#try-a-split). It covers duplicate points, complementary fields and conflicting values, where the newest one wins. During an outage, one-copy acknowledgments leave the latest points at risk if that disk is lost.

### Test a failover

After building the release binary, run the [cluster harness](tests/cluster/README.md) from the repository root. This example uses a fresh lab on a separate port range.

```powershell
cargo run --locked --manifest-path tests/cluster/Cargo.toml -- init .local/lab-check 18200
cargo run --locked --manifest-path tests/cluster/Cargo.toml -- check .local/lab-check .\target\release\monsterdb.exe --prometheus
```

Three processes on one computer exercise elections and recovery. They share the same hardware failure risks. Test power loss, storage failures and representative workloads on independent machines before production use.

## Documentation

Guides are in [docs](docs/). Design goals and implementation plans are in [plans](plans/).

| I want to… | Read |
| --- | --- |
| Start from the Windows ZIP | [Getting started](docs/getting-started.md) |
| Configure a node | [Configuration](docs/configuration.md) |
| Find slow or failed queries | [Query log](docs/operations.md#query-log) |
| Write points, batch SQL inserts and retry safely | [Ingestion guide](docs/ingestion.md) |
| Check SQL, driver, InfluxQL and PromQL support | [Compatibility](docs/compatibility.md) |
| Group measurements, traverse networks and query past membership | [Property graphs](docs/graphs.md) · [Validation and benchmarks](docs/graph-validation.md) |
| Work with JSON, JSONB and generated columns | [JSON and SQL](docs/json-sql.md) |
| See which Parquet files a table has and how they are merged | [Parquet files and merging](docs/parquet-files.md) |
| Query existing Parquet files in place | [Read-only external tables](docs/external-parquet.md) |
| Copy tables to Parquet files and back | [Export and import](docs/export-import.md) |
| Run the MQTT broker MonsterMQ on MonsterDB | [MonsterMQ](docs/monstermq.md) |
| Query live tables from DuckDB | [PostgreSQL attachment and binary COPY](docs/duckdb.md) |
| Import historical measurements | [Native Parquet import](docs/bulk-import.md) · [SCADA examples](docs/scada-import.md) |
| Chart rows, download Parquet files or export a time range | [Rows over time](docs/management.md#rows-over-time) · [Exports](docs/management.md#export-a-time-range) |
| Automate the console or explore the API | [Management](docs/management.md) · [API files](api/) |
| Connect an AI client and configure its grants | [MCP server and tool reference](docs/mcp.md) · [MCP tests](docs/testing.md#mcp-server) |
| Choose a replication mode or understand dashboard roles | [Clustering and two-node redundancy](docs/replication-modes.md) |
| Operate, back up or restore a cluster | [Operations](docs/operations.md) |
| Ingest at two disconnected sites and reconcile | [Active-active guide](docs/active-active.md) · [Acceptance tests](plans/active-active.md) |
| Understand storage, indexing and consensus | [Architecture](docs/architecture.md) · [Design goals](plans/design-goals.md) |
| Reproduce tests and performance measurements | [Testing](docs/testing.md) · [Benchmarks](docs/benchmarks.md) |
| Compare Grafana queries on 2.36 billion rows with TimescaleDB | [TimescaleDB comparison](docs/timescaledb-comparison.md) |
| Explore implementation choices and dependencies | [Source guide](docs/references.md) |

For a first development check, run `cargo test --locked --lib`. The [test plan](docs/testing.md) covers protocol clients, crash recovery, Grafana and cluster behavior.
