# Technical references for MonsterDB

[Architecture](architecture.md) · [Test plan](testing.md)

These entry points distinguish libraries for the Rust project from implementations used to study semantics and architecture. MonsterDB has its own database core. Development branch links can change. [Cargo.toml](../Cargo.toml) and [Cargo.lock](../Cargo.lock) identify the actual direct and transitive dependencies of this implementation. The [cluster test harness](../tests/cluster/Cargo.toml) builds independently.

## Implemented components

| Layer | Implementation | Check |
|---|---|---|
| SQL | [DataFusion with a custom table provider](../src/sql/provider.rs), sqlparser PostgreSQL syntax and [JSON expressions](../src/sql/json.rs) | Compare indexed queries against a forced full scan and document operations against PostgreSQL |
| Protocols | [pgwire](../src/postgres/mod.rs) with MonsterDB sessions, [Line Protocol](../src/ingest.rs), a [dedicated InfluxQL implementation](../src/influx/mod.rs) and [promql-parser](../src/prometheus.rs) | Standard clients and real Grafana, InfluxDB and Prometheus reference processes |
| Storage | [Arrow and Parquet](../src/columnar.rs) for rows, [redb](https://github.com/cberner/redb) for the Raft log and checkpoint metadata | Lossless readback, forced restarts and damaged files |
| Replication | [OpenRaft](../src/replication/cluster.rs) with a custom [log](../src/replication/log.rs), [state machine](../src/replication/machine.rs) and [transport](../src/replication/network.rs) | Block durable writes, force elections, stream a snapshot to a new node and compare fingerprints |
| Management | [Axum and async-graphql](../src/management/gql.rs) and [embedded browser assets](../src/ui.rs) | Introspection, subscriptions, settings and a browser test on running nodes |

## 1. InfluxDB 3 Core as a reference for the full data path

[InfluxDB 3 Core](https://github.com/influxdata/influxdb) is the relevant generation. [InfluxDB 2](https://docs.influxdata.com/influxdb/v2/reference/internals/storage-engine/) uses TSM. The [current Rust workspace](https://github.com/influxdata/influxdb/blob/main/Cargo.toml) keeps shared modules under [core](https://github.com/influxdata/influxdb/tree/main/core). The earlier [separate repository](https://github.com/influxdata/influxdb3_core) is archived. The open main project lists MIT or Apache-2.0. The design has no dependency on Enterprise features.

| Source entry point | Investigation |
|---|---|
| [Line Protocol](https://github.com/influxdata/influxdb/tree/main/core/influxdb_line_protocol), [mutable_batch](https://github.com/influxdata/influxdb/tree/main/core/mutable_batch) | Follow text through conversion to typed columns. Test escaping, missing fields, time precision and line-numbered errors against our data. |
| [influxdb3_write](https://github.com/influxdata/influxdb/tree/main/influxdb3_write), [influxdb3_wal](https://github.com/influxdata/influxdb/tree/main/influxdb3_wal) | Trace validation, batching, acknowledgment and transfer to Parquet. Use the Raft log for durability in MonsterDB. Avoid maintaining a second independent WAL. |
| [Catalog](https://github.com/influxdata/influxdb/tree/main/influxdb3_catalog), [Schema](https://github.com/influxdata/influxdb/tree/main/core/schema) | Check tag and field roles, stable table identity and schema evolution. MonsterDB implements relational keys and transaction conflicts. |
| [InfluxQL parser](https://github.com/influxdata/influxdb/tree/main/core/influxdb_influxql_parser), [Rewrite](https://github.com/influxdata/influxdb/tree/main/core/iox_query_influxql_rewrite), [Query planning](https://github.com/influxdata/influxdb/tree/main/core/iox_query_influxql) | First isolate the parser and test real Grafana queries. Determine whether translation can be confined to our catalog. Verify syntax, time windows and result formats separately. |
| [Server](https://github.com/influxdata/influxdb/tree/main/influxdb3_server), [Query executor](https://github.com/influxdata/influxdb/tree/main/influxdb3_query_executor) | Trace the path from a v1 HTTP request to the query plan and back. Compare the [v1 API](https://docs.influxdata.com/influxdb/v1/api/) and [Core write path](https://docs.influxdata.com/influxdb3/core/reference/internals/durability/). |

**Direct dependency risk.** The workspace manifest examined during design contains a Git override of DataFusion. Before importing components, build a small Cargo project with the parser, DataFusion, Arrow and PGWire. Run `cargo tree -d` to detect different Arrow versions. If parsing and execution require different dependency trees, expose only local data types at the boundary. A directory in a monorepo alone does not establish a stable, separately published library.

## 2. Components for the Rust core

| Candidate | Use and smallest meaningful check |
|---|---|
| [Apache Arrow Rust and Parquet](https://github.com/apache/arrow-rs) | Write a RecordBatch with an optional field to Parquet, project columns when reading it and check with an independent reader. The [file format](https://parquet.apache.org/docs/file-format/) describes the footer. Measure [compression codecs](https://parquet.apache.org/docs/file-format/data-pages/compression/). |
| [Apache DataFusion](https://github.com/apache/datafusion/tree/main/datafusion) | Start in `catalog`, `datasource-parquet` and `core`. Build a [custom TableProvider](https://datafusion.apache.org/library-user-guide/custom-table-providers.html) combining a buffer and file. Check with EXPLAIN that a filter cannot make a deleted or superseded version visible again. |
| [pgwire](https://github.com/sunng87/pgwire) and [datafusion-postgres](https://github.com/datafusion-contrib/datafusion-postgres) | Test catalog queries with the DataFusion adapter first. Use pgwire directly if session handling prevents custom commit boundaries. Use the [Rust PostgreSQL driver](https://github.com/sfackler/rust-postgres) as an independent client. |
| [OpenRaft](https://github.com/databendlabs/openraft) and [examples](https://github.com/databendlabs/openraft/tree/main/examples) | Try three processes using the API of a pinned release line. Use [LogStorage](https://docs.rs/openraft/latest/openraft/storage/trait.RaftLogStorage.html) for durable acknowledgments, [StateMachine](https://docs.rs/openraft/latest/openraft/storage/trait.RaftStateMachine.html) for application and snapshots and the [Raft API](https://docs.rs/openraft/latest/openraft/raft/struct.Raft.html) for initialization and current reads. |
| [TiKV raft-rs](https://github.com/tikv/raft-rs) | Alternative if OpenRaft lacks the needed flush or snapshot control. Evaluate both with the same failures. Use one consensus implementation in the server. |
| [Rust PromQL parser](https://github.com/GreptimeTeam/promql-parser) | Translate expressions into syntax trees. Verify evaluation times, lookback, missing values and label mapping. Compare with [Prometheus source](https://github.com/prometheus/prometheus/tree/main/promql) and the [API](https://prometheus.io/docs/prometheus/latest/querying/api/). |

## 3. Architectural references and cross-checks

- **QuestDB** — Study late data and partition boundaries in [TableWriter](https://github.com/questdb/questdb/blob/master/core/src/main/java/io/questdb/cairo/TableWriter.java). Compare storage and query time with [time partitions](https://questdb.com/docs/concepts/partitions/), [symbol columns](https://questdb.com/docs/concepts/symbol) and [Parquet](https://questdb.com/docs/concepts/parquet/). Use the Java implementation as a reference.
- **Apache IoTDB and TsFile** — The [table model](https://iotdb.apache.org/UserGuide/latest-Table/Basic-Concept/Table-Management_apache.html) separates device identity, attributes and fields. Study [TsFile encodings](https://tsfile.apache.org/UserGuide/latest/FileFormat/DataPages/Encodings.html) for time-series ideas. Write only standard Parquet encodings to table files.
- **Apache Iceberg** — Study publication of new file sets and visibility of old snapshots in the [specification](https://iceberg.apache.org/spec/). This leaves the choice of catalog implementation independent of Iceberg.
- **Grafana** — Compare [data source configuration](https://grafana.com/docs/grafana/latest/datasources/influxdb/configure/), the [query editor](https://github.com/grafana/grafana/tree/main/public/app/plugins/datasource/influxdb) and the [backend](https://github.com/grafana/grafana/tree/main/pkg/tsdb/influxdb) with actual HTTP requests from a local Grafana instance. Include the editor's metadata queries.
- **Monster workspace** — [Edge examples](https://github.com/vogler75/monster-mq-edge/blob/main/doc/grafana.md), [HTTP responses](https://github.com/vogler75/monster-mq-edge/blob/main/internal/prometheus/api.go), [selected PromQL support](https://github.com/vogler75/monster-mq-edge/blob/main/internal/prometheus/promql.go) and [Kotlin tests](https://github.com/vogler75/monster-mq/blob/main/broker/src/test/kotlin/PrometheusServerTest.kt) provide additional queries. MonsterDB can use them independently of the brokers' data models.

## 4. JSON in the SQL dialect

The [SQL design](json-sql.md) uses [PostgreSQL types](https://www.postgresql.org/docs/current/datatype-json.html), [JSON operators and SQL/JSON functions](https://www.postgresql.org/docs/current/functions-json.html) and [stored generated columns](https://www.postgresql.org/docs/current/ddl-generated-columns.html) as behavioral references. The examples use [date_bin](https://www.postgresql.org/docs/current/functions-datetime.html) for time buckets.

Check the Rust [SQL parser operators](https://docs.rs/sqlparser/latest/sqlparser/ast/enum.BinaryOperator.html) and [datafusion-functions-json](https://github.com/datafusion-contrib/datafusion-functions-json) against the null and precision tests. The library includes path functions and several PostgreSQL operators. Independently validate the distinction between SQL NULL and JSON null, type identifiers, numeric precision and complete expression planning.

## 5. Selection criteria

The implemented [test suites](testing.md) send real InfluxQL requests, check transaction boundaries with concurrent PostgreSQL sessions and block both follower flushes before allowing a second copy to become durable. [Compatibility](compatibility.md) records the tested clients. The other engines and adapters above remain design references.
