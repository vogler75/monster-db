# MonsterDB design and acceptance criteria

[Project overview](../README.md) · [Architecture](../docs/architecture.md) · [Compatibility](../docs/compatibility.md)

## Requirements

| Area | Goal |
|---|---|
| Independent core | Develop MonsterDB in Rust. Study existing databases as architectural references, implement the features we need and use suitable open-source libraries. |
| Relational data | Support ordinary tables with typed columns and keys. Insert, update, delete and join rows with time series using SQL. |
| JSON storage | Store JSON documents in typed columns in relational and time-series tables. Preserve original text where needed. Read nested objects, arrays, scalars, large numbers and JSON `null` correctly after restarts and replication. |
| JSON queries | Select, filter, cast, group and join nested values using a PostgreSQL-oriented SQL dialect. Expose frequently used measurements from JSON as stored, typed columns for SQL and Grafana. |
| Time series | Represent timestamps, identifying tags and multiple fields per point. Filter and group by time and tags, then aggregate over time windows. |
| Performance | Optimize time-series queries first. Measure individual series and Grafana overviews across many devices during sustained ingestion. |
| Grafana | Prioritize the InfluxDB 1.8 query interface with InfluxQL. Existing Grafana dashboards should work without a custom plugin. Use real dashboards to define the exact scope. |
| Management API | Use GraphQL as the common interface for node status, cluster overview, configuration, table management and queries. |
| Web dashboard | Monitor MonsterDB, edit settings, create tables and run queries in the browser. The UI uses the same API as external management tools. |
| SQL access | Common PostgreSQL clients should connect and query through their standard drivers. Define the scope through [client tests](../docs/testing.md#postgresql-clients). Full PostgreSQL compatibility is outside the scope. |
| Additional interfaces | Keep the model open to other time-series interfaces. Prometheus and PromQL are candidates for an extension. |
| Storage | Store durable table data as compressed Apache Parquet from the first file. A durable, temporary write log and metadata complement the table files. |
| Compression | High lossless compression is a primary design goal. Evaluate disk space, write throughput and query latency together. |
| SQL transactions | Commit several changes to ordinary tables as a unit or roll them all back. |
| Time-series ingestion | Accept measurement batches through a simple write protocol, preferably Influx Line Protocol. The client does not need to open a transaction. |
| Crash safety | Acknowledged changes must survive a restart. Incomplete writes must leave the tables consistent. |
| High availability | Support automatic failover when a cluster node fails. Explicitly define and test data loss, downtime and network partition behavior. |
| Redundancy | A cluster may acknowledge a SQL commit or measurement batch only after at least two distinct nodes have durably stored the changes. This minimum applies to any cluster size and to future sharding. Restore missing copies after a failure. |
| Testability | Run three nodes on one computer with separate data directories. Test SQL, inserts and time-series interfaces against the same dataset before and after a failure. |

## Shared data model

Two logically separate tables share a machine identifier.

| Table | Sample row | Meaning |
|---|---|---|
| Machines | M7, Press, Hall 2 | Machine ID as the primary key, with editable name and location |
| Readings | 10:00:00, M7, 72.4 °C, 4.2 bar | Timestamp, machine ID as a tag, temperature and pressure as numeric fields |

A SQL query can join measurements to a machine's current location. InfluxQL sees the same points as a measurement with one tag and two fields. The Prometheus interface exposes the two numeric fields as separate metrics with the same machine identifier.

The [InfluxDB 1.8 and Grafana mapping](../docs/architecture.md#influxdb-18-and-grafana) shows the same data in Line Protocol and as a table row, the expected editor lists and a query that draws one curve per machine.

A [joined measurement](../docs/architecture.md#measurements-joined-with-a-lookup-table) gives InfluxQL and PromQL the same current location as a tag.

When a machine moves, a regular join also returns its current location for historical readings. To report its location at the time of each measurement, retain location history and look up the latest applicable entry. A temporal join like QuestDB's is a possible extension.

## Implementation

[InfluxDB 3 Core](https://github.com/influxdata/influxdb) serves as the reference for the write path. Its open-source Rust implementation uses Arrow, DataFusion and Parquet. [InfluxDB 2](https://docs.influxdata.com/influxdb/v2/reference/internals/storage-engine/) uses TSM. MonsterDB adds mutable relational tables, SQL transactions and high availability to the Core approach.

### Queries

- The read path builds Apache Arrow batches from pinned row versions. [Apache DataFusion](https://datafusion.apache.org/library-user-guide/custom-table-providers.html) plans SQL and reads a single table from both memory and Parquet files.
- MonsterDB uses [pgwire](https://docs.rs/pgwire/) with its own PostgreSQL sessions and transaction handling. [datafusion-postgres](https://github.com/datafusion-contrib/datafusion-postgres) is a related implementation.
- MonsterDB has a dedicated InfluxQL parser and executor. The [InfluxQL parser and query planner from InfluxDB 3 Core](https://github.com/influxdata/influxdb/blob/main/Cargo.toml) served as a design reference. The Grafana tests cover connectivity, measurement, tag and field selection, time filters, grouping, averages and empty windows.
- Each query sees one consistent snapshot. Moving a row from the buffer into Parquet must neither duplicate the row nor temporarily hide it.

### Writes and recovery

1. Collect SQL changes until commit. Outside an explicit transaction, a single statement is the unit of work. Validate measurement batches separately. MonsterDB rejects a whole batch if any point is invalid.
2. Both write paths share a sequentially numbered write-ahead log (WAL). The redb transaction boundary and checksums protect log records.
3. Publish and acknowledge a complete change only after durable storage and, in cluster mode, a majority decision. Other sessions cannot see open or rolled-back SQL changes.
4. Sort the buffered versions, form Arrow batches and write new immutable Parquet files. Once the files are durable, atomically publish the new file set and corresponding log position in the catalog.
5. On restart, open the last valid catalog state and replay missing changes that Raft committed, even if the client lost the response. A partial log tail must never produce a partial change. Detect and report corruption within the log.
6. Reclaim old files and log sections once active queries, recovery and replication no longer need them. Provide a complete, consistent snapshot for lagging nodes.

The [InfluxDB 3 Core write path](https://docs.influxdata.com/influxdb3/core/reference/internals/durability/) provides background. Its [v3 write API](https://docs.influxdata.com/influxdb3/core/write-data/http-api/v3-write-lp/) permits partial success by default. Document the error and retry rules of each MonsterDB interface.

### Parquet for both table kinds

**Time series** use time partitions. Compare sorting by series and time within a window with sorting by time alone. Fields measured together share the timestamp column. Late values first enter additional files and are merged into sort order later.

**Relational tables** receive a new version of a row under the same key with a commit number. A tombstone hides older versions. For each key, the newest version visible at the query's snapshot wins. A background process merges small files and removes superseded versions once readers release them. Frequent individual changes and fast key lookups are the most important stress cases.

**Compression** depends on sort order, encoding, block size and data distribution. Start by comparing [Parquet with Zstandard and Snappy](https://parquet.apache.org/docs/file-format/data-pages/compression/). Test regular, event-driven and late readings across many devices. Measure bytes per value including indexes, CPU, throughput and query times for a single device and for all devices.

### High availability

The optional [two-node mode](../docs/redundancy.md) trades automatic failover for an operator-controlled switch and permits one-copy writes after timeout. The guarantees below concern the standard cluster.

The standard deployment uses three full replicas in separate failure domains. [OpenRaft](https://docs.rs/openraft/latest/openraft/) handles leader election, log replication and membership. A common order for schema changes, SQL commits and measurement batches allows each node to build its own local Parquet files.

| Situation | Expected behavior |
|---|---|
| Normal operation | The leader acknowledges changes after durable replication to at least two nodes and successful Raft commit. |
| One node fails | The other two continue operating. If the leader fails, writes pause until a new election completes. Open SQL transactions may need to restart. |
| Network partition | Only the majority may acknowledge changes. An isolated node must never present stale data as current. |
| A node returns | It catches up from the log or installs a consistent snapshot followed by log replay. |

Full replication assumes that the entire dataset fits on one node. Distributing data across multiple groups through sharding would affect joins and transactions and requires a separate design. Maintain independent backups.

## Decisions and limits

- A point is unique by measurement, complete tag set and UTC nanosecond time. Omitting a field preserves its previous value. Later assignments in a batch win. Use a stable `Idempotency-Key` for retries inside the 24-hour window.
- Ordinary SQL tables support snapshot transactions across multiple tables in one database. Time-series inserts and DDL use autocommit. A transaction can join a stable snapshot of both kinds of tables. Concurrent changes to the same key can return `40001`.
- Primary keys, time partitions, time buckets and series ranges provide automatic [access paths](../docs/architecture.md#index-strategy). Declare stored typed projections for frequently used JSON paths.
- Each voter must fit the whole dataset. Sharding, cross-cluster synchronization, automatic age-based retention, arbitrary secondary indexes and full PostgreSQL or PromQL emulation are outside this version.
- [Client coverage](../docs/compatibility.md) specifies tested drivers and dashboards. The [benchmark results](../docs/benchmarks.md) describe generated workloads on one machine. Choose deployment targets for capacity, retention and downtime against representative traffic.

## Acceptance criteria

1. **Storage** — Persist measurement batches, query them, write Parquet and recover after forced termination. At each transition check that all acknowledged data returns exactly once.
2. **Grafana and SQL** — Run an existing InfluxQL dashboard against MonsterDB. Use a PostgreSQL driver to join the same data with machine records and compare results.
3. **Transactions** — Commit or roll back two related changes across multiple tables. Test visibility with concurrent readers, restarts and file compaction.
4. **Cluster** — Stop the leader under write load, simulate a network partition and rejoin the failed node. Measure acknowledged data, consistency and downtime. For both write paths, deliberately delay durable storage on the second node. There must be no success response until the second copy is durable. Immediately after acknowledgment, stop the leader and check the data on another node.

## Other architectural references

- [QuestDB](https://questdb.com/docs/concepts/partitions/) for time partitioning, [temporal joins](https://questdb.com/docs/query/sql/asof-join/) and [Parquet tables](https://questdb.com/docs/concepts/parquet/).
- [Apache IoTDB](https://iotdb.apache.org/UserGuide/latest-Table/Basic-Concept/Table-Management_apache.html) for separating device identity, master data and measurements. [Apache TsFile](https://tsfile.apache.org/UserGuide/latest/FileFormat/DataPages/Encodings.html) as a comparison for time-series encoding.
- [Apache Iceberg](https://iceberg.apache.org/spec/) for immutable files and atomic publication of a new table state.
