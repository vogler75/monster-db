# MonsterDB in Rust

[Requirements](../README.md) · [Source code](references.md) · [Test plan](testing.md) · [Three local nodes](../tests/cluster/README.md)

**Implemented architecture.** The standard cluster has one process per node, one Raft group with three full replicas and a single replicated write log. This gives both kinds of tables a common ordering. A SQL transaction can change several tables without a second distributed commit protocol. The constraints are the leader's throughput and the storage capacity of a single node. Distribution across several groups remains open.

## 1. From client to file

```mermaid
flowchart TB
  PG["PostgreSQL client"] --> SQL["SQL session"]
  GF["Grafana"] --> IQ["InfluxQL"]
  LP["Line Protocol"] --> IN["Validate batch"]
  SQL -->|"Changes"| TX["Transaction and write set"]
  TX --> C["Versioned command"]
  IN --> C
  C --> R["Raft log on three nodes"]
  R -->|"Durable majority, commit"| A["Apply changes in order"]
  A -->|"Outcome"| ACK["Reply to client"]
  A --> B["Versioned rows and catalog"]
  B -->|"Checkpoint"| P["Parquet and manifest"]
  SQL -->|"Read"| Q["DataFusion"]
  IQ --> Q
  PR["PromQL"] --> Q
  API["GraphQL and console"] --> TX
  API -->|"Query jobs"| Q
  Q --> V["Shared read snapshot"]
  V --> B
  V --> P
```

Replicate **logical changes**. Each node may choose its own file sizes, compression and compaction schedule. Keep the leader's file paths and local memory addresses out of the log. Two different sets of Parquet files can represent identical table contents.

## 2. Responsibilities in the Rust project

The [server package](../Cargo.toml) builds one executable. The [library](../src/lib.rs) exposes the engine and protocol modules. The [test harness](../tests/cluster/) remains an independent client.

| Module | Responsibility | Contract |
|---|---|---|
| [server](../src/server.rs), [config](../src/config.rs), [tls](../src/tls.rs) | Configuration, startup, separate listeners, role changes and shutdown | Start recovery and Raft first. Enable public writes once ready. |
| [postgres](../src/postgres/), [influx](../src/influx/), [prometheus](../src/prometheus.rs) | Transport, sessions, permissions, error formats and limits | Produce typed requests. Never write raw network input straight to table files. |
| [schema](../src/schema.rs), [DDL](../src/sql/ddl.rs) | Databases, tables, stable column IDs, schemas, tag roles and metric names | Immutable version per read snapshot. DDL goes through Raft. |
| [SQL](../src/sql/query.rs), [InfluxQL](../src/influx/fusion.rs), [PromQL](../src/prometheus/fusion.rs) | Translate reads into DataFusion plans over the [same table provider](../src/sql/provider.rs). Each protocol handles its own result format. | One immutable catalog and data snapshot per query |
| [Graphs](../src/graph/), [management operations](../src/management/graphs.rs) | Bind SQL/PGQ patterns, validate changes and resolve time-dependent signal sets | One graph projection per definition. Discard traversal indexes after each read. |
| [session](../src/sql/session.rs), [ingest](../src/ingest.rs), [receipts](../src/receipts.rs) | Session state, local write set, conflicts and retryable requests | One complete command per transaction or measurement batch |
| [replication](../src/replication/) | OpenRaft, elections, transport, durable log entries and snapshots | Deliver only committed entries in index order |
| [engine](../src/engine.rs) | Deterministic application, versions, conflict checks and publication | Shared state for the catalog, rows, tags and retry records |
| [storage](../src/storage.rs), [table](../src/table.rs), [columnar](../src/columnar.rs) | Arrow batches, Parquet, manifests, recovery and compaction | Read published generations and pin files for active readers |
| [management](../src/management/), [UI](../ui/) | [GraphQL and web dashboard](management.md), node status, settings and monitoring | Separate management access per node. Queries and mutations share the engine used by the data protocols. |

Separate network tasks, blocking file access and CPU-intensive queries. Bound queues and memory per request to protect writes. Throttle compaction and large scans first under load. When log or memory budgets are exhausted, return a retryable error before accepting more batches. Keep Raft traffic independent of query budgets.

## 3. One catalog for two table kinds

| Property | Relational table | Time-series table |
|---|---|---|
| Example | `machines(machine, name, site)` | `readings(time, machine, temperature, pressure)` |
| Initial key | Explicit primary key, possibly composite | Table ID, complete tag set and UTC timestamp in nanoseconds |
| Changes | Insert, replace and mark as deleted | Insert points and merge late fields |
| Initial sort order | Key, version | Partition by UTC day, sort by tag values, time and version |
| Queries | SQL | SQL, InfluxQL and PromQL |
| Transactions | Autocommit or explicit | Atomic batches without an open ingest transaction |

**Identity.** Order tags by stable column ID. Reordering the same tag set preserves the series identity. A hash can speed comparisons, but equality must include the complete tag set. Keep missing tags, empty strings and SQL NULL distinct. Reject empty tags in the initial protocol profile. The receiving node supplies one timestamp for missing times in the batch before replication.

**Field updates.** For the same point, keep previously stored fields when the client omits them. When a field is supplied repeatedly, the last entry in log-index and batch-position order wins. For example, a later pressure reading supplements an existing temperature. Replacing the complete row would lose the temperature. In strict mode a type error rejects the entire batch. The [compatibility guide](compatibility.md) covers strict acceptance. Sparse corrections share column reads across keys with the same missing fields. Complete replacements skip prior values.

**Catalog.** On the first Line Protocol write, the receiving node proposes a measurement, tags and fields. Schema additions and data form a single command. Validate against the catalog present at apply time. A conflict publishes neither columns nor data. Never reuse column IDs after a drop. This release supports adding columns. Renaming is outside its DDL profile. Avoid implicit conversions from text to numbers.

**Time.** Store signed UTC nanoseconds internally. Check for overflow when scaling input. The PostgreSQL binary timestamp uses microseconds. Use InfluxQL with `epoch=ns` for raw nanosecond time. Prometheus picks the last source point within a millisecond.

### JSON documents and derived columns

The [JSON and SQL design](json-sql.md) distinguishes `JSON`, which preserves original text, from `JSONB` for structured operations. Both can be attributes or measurement fields. Time and identity come from dedicated scalar columns. JSON object keys do not alter the catalog. Only explicitly declared typed projections create extra columns.

Validate the complete document on write. Compute the affected stored projections and publish the document and derived values in the same change. The schema includes the projection rule version. Replicas receive typed values, including the computed columns. Local compaction must never recompute them with a different rule. When a partial time-series write omits a document, its projections also remain unchanged. A supplied document replaces the entire previous document. A change to an individual path requires an explicit SQL operation.

### InfluxDB 1.8 and Grafana

A measurement is a table's public time-series view. The catalog records each view's external name, target table ID and column roles. This lets Grafana and SQL read the same points. A field such as temperature can produce a separate curve without a separate SQL table.

| InfluxDB 1.8 | MonsterDB test environment |
|---|---|
| Database and retention policy | `lab` with default policy `autogen`. Both `readings` and `"lab"."autogen"."readings"` resolve to the same view. Unknown policies produce an error. |
| Measurement | `readings` maps to the `readings` time-series table. An explicit alias can preserve an existing dashboard name. |
| Time | Exactly one timestamp column, always called `time` externally. The protocol converts precision on input and output. |
| Tags | `machine` as text. The complete set of tag assignments identifies a series within a measurement. |
| Fields | `temperature` and `pressure` as optional typed measurements. Text columns can also be fields, such as `status`. |
| Point | One row per measurement, tag set and instant. Fields measured together share that row. |

Line Protocol supplies the roles on first write. Tags precede the first unescaped space, followed by fields. For tables created via SQL, users specify roles explicitly in the catalog. An ordinary table such as `machines` stays out of the Influx editor until it receives a mapping. Changing a tag role changes point identity and requires a planned migration.

**One point through both interfaces** at second precision

```text
readings,machine=M7 temperature=20.0,pressure=4.0 1735689600
```

| time (UTC) | machine | temperature | pressure |
|---|---|---:|---:|
| 2025-01-01 00:00:00 | M7 | 20.0 | 4.0 |

**Grafana query for one curve per machine**

```sql
SELECT mean("temperature") AS "avg_c"
FROM "readings"
WHERE time >= '2025-01-01T00:00:00Z' AND time < '2025-01-01T00:02:00Z'
GROUP BY time(1m), "machine" fill(null)
```

The adapter resolves the view, plans the time filter, groups by minute and machine and averages only available temperatures. It fills empty windows for each matching group and returns one Influx series per machine with `name`, `tags`, `columns` and `values`. With `epoch=ms` the first window starts at `1735689600000`. For the [test points](../tests/cluster/fixtures/readings.lp), M7 has 21 and 24, M8 has 30 and null. Filtering a tag alone adds no grouping.

**Editor lists** follow the [InfluxQL schema model](https://docs.influxdata.com/influxdb/v1/query_language/explore-schema/). Apply the same visibility rules as for data queries.

| Request | Expected result | Source |
|---|---|---|
| `SHOW MEASUREMENTS` | `readings` | Registered views |
| `SHOW TAG KEYS FROM "readings"` | `machine` | Tag roles in the catalog |
| `SHOW TAG VALUES FROM "readings" WITH KEY = "machine"` | `M7`, `M8` before the failure test | Distinct visible tag values from memory and files, using indexes and respecting filters |
| `SHOW FIELD KEYS FROM "readings"` | `temperature` and `pressure`, both `float` | Field roles and Influx data types |
| `SHOW RETENTION POLICIES ON "lab"` | `autogen` as default | Database policies |

Verify the adapter's supported InfluxQL expressions and response format with a real [Grafana test](testing.md).

#### Influx database names

The name an Influx client sends as `db` can point to three targets. `SHOW DATABASES` lists all names the user may read.

| Statement | A measurement is | Access |
|---|---|---|
| None, or `CREATE INFLUX DATABASE plant_old ON DATABASE scada` for a second name | A table | Read and write |
| `CREATE INFLUX DATABASE plant ON TABLE plant_data` | A value in the column `measurement` of one table | Read and write |
| `CREATE INFLUX DATABASE machines_ro AS SELECT …` | A value in the result column `measurement` | Read only |

Run the statement in the MonsterDB database that owns the data. A name is unique in the cluster. It may equal its own MonsterDB database and then replaces the default for Influx clients, so `scada` can mean the table `events` in the database `scada`. Permissions are those of the MonsterDB database. `DROP INFLUX DATABASE plant` removes only the name. A table cannot be dropped while a name uses it. Names do not affect PromQL, where a shared table provides metrics such as `plant_data_value{measurement="Door.State"}`.

**Shared table.** A missing table is created in the same commit with `time`, `measurement`, `value DOUBLE PRECISION` and `value_text TEXT`. Append `TAGS ("Type", site)` to create further tags at once. An existing time-series table needs `measurement TEXT NOT NULL` as its first tag. New Influx tags and fields add columns on their first write.

| Written value | Column |
|---|---|
| `value=1.5`, `value=2i`, `value=2u` | `value DOUBLE PRECISION`. Integers beyond 2^53 are rejected. |
| `value="ON"` | `value_text TEXT` |
| `value=true` | `value_bool BOOLEAN` |

- **One field.** Influx clients see a single field `value`. `SELECT value` returns the first kind found among the selected rows, in the order number, text, Boolean. Use `value::float`, `value::string` or `value::boolean` to choose one.
- **Functions and conditions.** `mean`, `sum`, `min`, `max`, `spread` and `stddev` use numbers. A condition uses the column that fits its literal.
- **Overwriting.** A point holds one kind per field. Writing text over a number clears the number. Omitted fields keep their value.
- **Discovery.** Each measurement shows only the tags and fields it has ever used.
- **Reserved names.** A client tag cannot be called `measurement`. One name cannot be a tag in one measurement and a field in another.

`ALTER TABLE plant_data ADD TAG COLUMN site` adds an optional tag with SQL.

**Read-only query.** Any tables can be read through Influx if a query returns this layout. It copies no data.

```sql
CREATE INFLUX DATABASE machines_ro AS
SELECT l.recorded_at AS time, l.sensor AS measurement, m.site,
       l.reading AS value, l.state AS value_text
FROM sensor_log AS l
JOIN machines AS m ON m.id = l.machine_id;
```

| Result column | Role |
|---|---|
| `time`, `TIMESTAMPTZ` | Required time |
| `measurement`, `TEXT` | Required measurement name |
| Any number | Number field, read as a float |
| `<field>_text`, `TEXT` and `<field>_bool`, `BOOLEAN` | Text and Boolean values of `<field>` |
| Any other `TEXT` | Tag. An empty value counts as absent. |

Other types, `SELECT *` and parameters are rejected. Rows without a time or measurement are skipped. If a source table changes so that the result columns differ, create the name again. Time and tag filters reach the storage only where the result column is a plain table column. Wildcards, `SHOW MEASUREMENTS` and the other discovery statements scan the result, so prefer a shared table for large data.

#### Existing SQL tables as measurements

Both paths use the same external contract. A measurement has exactly one non-null timestamp, zero or more text tags and at least one typed field. MonsterDB registers a view automatically for native time series. An existing SQL table can participate through an explicitly registered read-only view. This requires no renaming or copying of stored data.

MonsterDB syntax for mapping a table with different column names

```sql
CREATE MEASUREMENT readings ON sensor_log
  TIME recorded_at
  TAGS (device_id AS machine)
  FIELDS (temp_c AS temperature, bar AS pressure);
```

`DROP MEASUREMENT readings` removes the mapping. `CREATE INFLUX VIEW` and `DROP INFLUX VIEW` from earlier versions still work.

This measurement is an alternative to the native measurement `readings`. The two cannot share a name within a database and retention policy. Initially require time and tags together to include the full primary key of the source table. A one-time duplicate check cannot guarantee uniqueness on future inserts. A conversion that loses information required for uniqueness is invalid. With no tags, time alone must be unique.

Registration validates data types, unique external names, stable column IDs and nonempty tag values. The source must retain those properties after later changes. Initially support direct column mappings, including stored scalar projections from JSON. Keep whole JSON documents outside the measurement. Project time, text tags and fields without lossy conversions. Omit NULL fields and skip rows with no measured values. Source changes become visible from the SQL commit in the shared read snapshot. Prevent removal or incompatible changes to referenced columns while a view depends on them. Dropping the view leaves the SQL data intact.

#### Measurements joined with a lookup table

A lookup table can add tags to a time series. The result is a read-only measurement for InfluxQL, PromQL and SQL. It copies no data.

```sql
CREATE TABLE machines (id TEXT PRIMARY KEY, site TEXT, name TEXT);

CREATE MEASUREMENT plant ON readings
  LEFT JOIN machines ON machines.id = readings.machine
  TAGS (machines.site, machines.name AS asset)
  FIELDS (temperature, pressure);
```

| Interface | Example |
|---|---|
| InfluxQL | `SELECT mean(temperature) FROM plant WHERE site = 'Hall 1' GROUP BY time(5m), asset` |
| PromQL | `avg by (site) (plant_temperature)` |
| SQL | `SELECT time, asset, temperature FROM plant WHERE site = 'Hall 1'` |

- **Current values.** Every point shows the lookup row of the current read snapshot, including points from before a change. After a machine moves, its history appears under the new site.
- **One match at most.** The join must compare the whole primary key of the lookup table, with `AND` for several columns and equal data types. A point therefore never appears twice.
- **Tags.** Lookup tags must be `TEXT` columns. An empty or NULL value means that the tag is absent. All tags of the time series stay part of the measurement, including those added later. A later tag whose name is already in use appears as `readings_<tag>`.
- **Points without a lookup row.** `LEFT JOIN` keeps them without the lookup tags. `JOIN` hides them.
- **Fields** come from the time series. Lookup columns cannot be fields.
- **Relational sources** work too. Add `TIME column` before `TAGS`. The rules above for existing SQL tables still apply.
- **Protection.** Neither table can be dropped before `DROP MEASUREMENT plant`. In SQL the measurement shares its namespace with tables.

A query loads the lookup table first, up to 1,000,000 rows. A filter that requires a lookup value turns into the set of matching source tags, which narrows the scan of the time series. Tag lists and the newest rows with `ORDER BY time DESC LIMIT n` use the same shortcuts as the time series itself. For the newest rows of one site, the query reads [growing time windows](compatibility.md#newest-and-oldest-rows) until it finds enough of them. Filters on the tags of the time series itself make these windows smaller.

### Relationships over measurement history

[Property graphs](graphs.md) separate a physical device, a scalar channel and a time-dependent source binding. A graph can project existing SQL rows or use a protected registry. The registry stores one ordinary primary key per node, edge, signal, binding or revision. A managed edit publishes its catalog operation, row changes and receipt in one command. Replicas reconstruct graph indexes from their visible rows. An instrument replacement or a room change never rewrites readings.

[Raw graph patterns](../src/graph/pattern.rs) preserve path multiplicity. For a [generated selection](../src/graph/templates.rs), the [optimizer](../src/graph/optimize.rs) can instead propagate time intervals by signal ID. [Typed scans](../src/graph/samples.rs) prune candidate series and recheck full tag tuples. SQL still checks exact intervals at sample time. See the [validation report](graph-validation.md) for measured plans, expansion limits and scan counts.

### Index strategy

**Time-series queries have priority.** Each UTC partition has an ordered key map, series prefixes and a minute-to-key map. Full tag sets select a range directly. Partial tags and regex filters select matching prefixes. Short cross-series windows examine the corresponding minutes before applying exact boundaries. Both paths use the same Parquet files. The scanner resolves the visible row versions before batching offsets by file and reading projected columns. Parquet offset indexes and row selection skip unrelated pages when possible. The [priority tests](testing.md#time-series-queries) determine suitable sort order and block size.

The two automatic access paths include data waiting to be written to Parquet. Rebuilding the indexes from scratch must produce the same logical table contents.

| Query | Design | Constraint |
|---|---|---|
| Machine lookup by key | Ordered map from primary key to latest version and location in the buffer or Parquet. Check deletes and concurrent inserts at commit. | Older readers retain access to the version valid at their read index. |
| Device readings in a time window | Prune UTC partitions, then map tag assignments to row groups and time ranges within each partition. Include files holding late values. | A filter on one of several tags can span multiple series. Check all matching ranges. |
| All machines at one location | Optional secondary index from location to primary keys. Remove old entries and publish replacements in the same transaction. | Decide after measuring read benefit, space and write cost. |

The [Parquet page index](https://parquet.apache.org/docs/file-format/pageindex/) can skip parts of files using value ranges. Commit application enforces uniqueness. During compaction exchange the file references and index generation together with the manifest. Existing readers keep their generation. Fall back to a full scan if an optional index is absent or stale. Key checks must work reliably before enabling writes.

## 4. SQL and the shared write path

### Transaction rules

Use snapshot isolation with conflict checks on written keys. Pin the snapshot at `BEGIN`. A session sees its own pending changes. Other sessions see them after commit. Include at most one final mutation per key in a command. Reads from time series use the same snapshot. Initially reject time-series writes in explicit transactions. Execute DDL separately.

If a concurrent transaction changes a written key after the snapshot, the later commit fails with `40001`. Intervening deletes count. A plain INSERT on an existing key returns `23505`. Errors within a transaction require ROLLBACK before new commands. Disjoint writes can violate a shared condition, so this initial isolation level permits write skew. Before it gives up, the server [runs the statements again](compatibility.md#concurrent-changes). Foreign keys are checked while the commit is applied, so a concurrent insert cannot leave a row without its parent.

### Commit sequence

1. The accepting node binds parameters, checks access, obtains a current snapshot, plans the operation and materializes changes. It submits the result to the leader. Evaluate random values, current time and computed SQL expressions ahead of replication. Replicas never re-execute SQL text.
2. The versioned storage record carries the database name, expected schema versions, read snapshot, optional idempotency key and all typed changes. Enforce a size limit before replication. Never commit a partial transaction silently.
3. The Raft log serves as the WAL. The leader transmits the command to followers. A node confirms durable storage only after a successful disk sync. One flush can cover several complete entries. Persist votes and other Raft metadata according to the library contract.
4. In a three-node cluster, two distinct voters must durably hold the entry. Raft must also commit it. Counting received messages alone cannot establish commitment.
5. Apply entries on all nodes in the same order, checking idempotency keys, schema versions and write conflicts. Resolve a conflict with a deterministic error for that index and publish no partial business changes. Remove a node from service on local storage failure.
6. After full application on the leader, publish the entire state and return the result. A successful response means a subsequent current read can see the change.

**Failures.** Before submission to Raft, the server can discard a local write set. After submission, a timeout can leave the outcome unknown. The former leader cannot locally undo a committed change. For requests with stable IDs, replicate the outcome and payload comparison data and retain them in snapshots. Reject reuse of an ID with different content. The window is 24 hours. An ordered expiry index advances from replicated command timestamps. The checkpoint embeds a small tail of outcomes. At 1,024 entries or roughly 256 KiB the tail flushes to compressed Parquet. A learner receives these files, while a backup for a separate cluster excludes the source request IDs. Ordinary SQL clients without request IDs cannot safely retry ambiguous commits automatically.

### Read visibility

For a current read, verify leadership with a Raft read barrier and wait until the corresponding index has been applied. Pin one immutable object containing the catalog, manifest generation, buffer segments and read index for the entire query. Route new requests to the current leader after a leadership change. The test client discovers it through the local management port. A stable address can use the [quorum health probes](operations.md#routing-and-diagnostics).

The DataFusion table provider reads the necessary columns along with key, version and deletion information. Push key and time filters down early. Resolve versions before filtering mutable fields, aggregating or limiting results. Otherwise a search for “Hall 2” might return an obsolete row after a move. A long-running reader pins its generation. Bound the number of old generations through maximum transaction duration and memory pressure controls.

## 5. Parquet, compression and recovery

Each node has a separate locked data directory. The [redb log store](../src/replication/log.rs) uses immediate durability and validates a checksum over each versioned record. The current manifest and Raft progress share this metadata store. The table files are immutable and content-addressed. A [snapshot](../src/replication/machine.rs) pins all referenced files for the lifetime of the transfer.

```text
data/
  node.lock                    Single process lock
  storage.identity             Checksum, cluster, node, default database and mode
  raft.redb                    Votes, WAL records, commit progress and manifest
  tables/<sha256>.parquet      Table or retry blocks referenced by the manifest
  tables/.mdb-segment-*.tmp    Transient unpublished files on the same volume
```

**One checkpoint covers all tables up to a shared index H.** This simplifies recovery for small datasets. Per-table progress markers could later reduce the number of small files. A global progress marker must never advance past a table whose data is still unprotected.

| Step | Durable state and crash behavior |
|---|---|
| Freeze the buffer at H | The next buffer accepts new writes. The prior generation and log remain authoritative. |
| Write files | Generate complete files with footers for each affected partition. Check sizes, checksums, row counts and key ranges. Recovery ignores an incomplete generation. |
| Publish manifest | Sync every referenced file. Include the file list, catalog, last log ID and term, membership, retry state and progress. Switch the reference atomically and durably. |
| Switch read snapshot | New readers use the new generation together with buffered changes after H. Current readers retain their original references. |
| Reclaim resources | Delete unreferenced files after readers, snapshots and backups release them. Truncate the log only after a durable, installable snapshot exists and Raft permits purging. |

Verify file and directory synchronization and atomic replacement separately on Windows and Linux. Put temporary files on the same volume. A successful rename alone cannot establish durability across power loss.

**Restart.** Verify identity and the directory lock. Validate the latest published state and every referenced file. Reject a missing or invalid committed generation. Avoid guessing a replacement from the directory listing. The Raft layer determines the committed range. Apply only entries after H through the durable commit position. A complete yet uncommitted tail remains subject to Raft agreement. If segments are missing or committed data is corrupt, block service and rebuild from a healthy replica.

**Commit position.** Every log append and vote still requires an immediate disk sync. A standalone node and each active-active writer have one permanent voter. They save the local commit position in the append itself. An active/passive pair saves the position separately before applying entries so that a disconnected passive can recover its last readable state.

In a majority cluster each append also saves the latest position Raft has already confirmed. A separate checksummed record identifies the end of the durable log, even when the saved commit position lags. After a crash, the node can vote and replicate while it waits for Raft to confirm the remaining entries or replace an uncommitted suffix. It stays unready and rejects client operations during that wait. A covering checkpoint also satisfies recovery.

**Online integrity.** Each new file handle checks the stored length and modification time. A changed timestamp triggers full verification before data is returned. A background sweep also validates file digests independently of metadata. With [`startup_verification: quick`](operations.md#startup-verification) the first sweep replaces the checksums at startup. Until it reaches a file, a checkpoint or tag index verifies that file before deriving new data from it. Detected corruption quarantines the replica by stopping service. [Recovery procedures](operations.md#return-or-replace-a-member) describe replacement.

**Compaction.** Read and sort several small files from the same partition. Merge visible versions and publish the replacements in one manifest change. Recheck the source generation at swap time to preserve a concurrent checkpoint. Remove tombstones only once no older hidden version can reappear.

**Time slices.** The key index holds only recent points of a time series. A [slice](../src/cold.rs) contains every change of one time range up to a log index H, in Parquet files that are sorted by key and do not overlap. The footer of each file lists its series with their row counts and the time of every 1,024th row, so a lookup decodes only the pages it needs. The segment hash covers this summary, and snapshots and backups contain it. The index keeps what was written to the range after H, and these entries take precedence.

Moving rows out of the index, merging slices and applying late changes are the same operation: write the range again as of a pinned state, then replace the old slices at the next checkpoint and drop index entries up to H. [Background tasks](../src/slices.rs) choose the ranges. Slices never affect the outcome of a commit. The version of a key comes from the index or from the slice, deletion markers included. If a slice cannot be read while a committed change is applied, the node stops instead of skipping the change.

**Conflicts after compaction.** A local compaction schedule must never affect the outcome of a replicated commit. The logical state retains the last modification index of each key. For deleted keys of ordinary tables there is a lower bound, the log index of about ten minutes ago. It follows from the times in the log and is the same on all nodes. A commit that is based on an older snapshot fails if it writes an unknown key. Each node can therefore forget older deletions when it merges the files of the table. Comparisons between nodes ignore deleted keys.

**Deletion by time.** `DELETE FROM t WHERE time < x` is one entry in the log. It removes whole days from the state, and for the last day it records `x` and the log index. Files and slices can still contain older rows. Reads, comparisons and new slices skip them. A write based on an older snapshot fails if it falls into the deleted range.

**Measuring cost.** Compare two sort orders, multiple row group sizes and Zstandard versus Snappy on identical data. Try Parquet statistics and dictionaries for repetitive tags. The ratio between the overall min/max range and the query time window affects how many row groups a dashboard can skip. Better compression can make cross-device queries slower. Use the [measurement plan](testing.md) to choose.

## 6. Cluster operation and boundaries

[Compare replication modes](replication-modes.md) before choosing a topology. The write path in section 1 describes the majority cluster. The two-node modes use different commit rules.

- [Active/passive](redundancy.md) uses a single voter and a read-only learner. The pair monitor verifies the peer identity, role epoch and logical fingerprint. A planned switch fences writes before changing membership. Manual recovery requires external fencing.
- [Active/active](active-active.md) uses two single-voter logs. Each commit includes the local changes and their outgoing sequence. The writers [exchange missing batches](../src/replication/dual.rs) and reconcile [ordinary SQL rows](../src/active/rows.rs) and [time-series fields](../src/active/merge.rs). Compare both origin positions to establish a common state. The local Raft indexes are independent.

The following majority and election guarantees apply to multi-voter clusters.

**First startup.** The standard lab uses a shared cluster ID and three Raft addresses. The replicated profile accepts 3 to 31 voters and uses strict majorities for larger sets. Only node 1, explicitly marked during initial setup, initializes shared membership with all three votes. The others wait for Raft. No node forms a new cluster automatically on a connection failure. On restart, membership comes from persistent Raft storage. An empty replacement node needs a controlled join.

**Failure.** Losing one node leaves two votes. An isolated former leader fails its read barrier. The majority elects a new leader and rejects foreign cluster IDs. A single node can acknowledge neither SQL changes nor batches. A two-voter configuration would stop accepting writes after its first failure. Two durable copies are the minimum acknowledgment condition. Three votes provide availability during a single failure.

### Synchronizing Parquet files

**Guarantee.** An acknowledged value is durably recoverable on at least two distinct nodes. One can hold it in Parquet while another holds it in the Raft log. No surviving node depends on the failed leader's disk. Waiting for two completed Parquet files before acknowledgment would increase the cost of small batches and hurt compression.

| Starting state | Data transfer |
|---|---|
| Returning node with valid identity and enough retained log | Raft finds the last common log position. Replay missing commands and let Raft resolve conflicting uncommitted entries. |
| New node, damaged local state or already truncated log | Install a verified snapshot including the required Parquet files, then catch up from its last log ID. Remove a damaged node from read service before repair. |
| Same logical result with different local compaction | No file exchange required. Check each node's files against its own manifest. |

**Joining while writes continue**

1. Admit an authorized new node with its own identity as a non-voting learner. The existing majority must approve. The fixed three-node startup profile initially tests the return of known members.
2. Pin a fully published checkpoint at index H on a healthy replica. Protect the manifest, catalog, membership at H, conflict and retry data and all referenced files until transfer completes. Later changes continue to enter the log.
3. Transfer a manifest with snapshot ID, cluster ID, format version, last log ID, file sizes and checksums. Accept only files whose contents match. On retry, reuse previously verified files. File names and sizes alone cannot establish a match. Never import foreign absolute paths or the source node's identity or vote files.
4. Stage in temporary files on the target volume. Sync, verify and publish by content hash before installation. Then switch to the full state through Raft snapshot installation. An interrupted transfer leaves the prior generation intact. An empty target stays unavailable until installation succeeds.
5. Replay committed entries from H+1. Retain the needed log range for a bounded period during transfer. If the learner falls too far behind or the range disappears, restart with a more recent full snapshot. Throttle transfer to preserve ingestion and elections.
6. Determine a current comparison index. Serve requests only after reaching that index and verifying the data. Promote a voter through a separate Raft membership change. Maintain a valid majority and the two-copy rule when replacing a failed node.

**Example.** A new node downloads files through index 100 while the cluster advances to 120. It installs state 100 and processes entries 101 through 120, including schema changes and deletes. To compare results, pin both snapshots at 120 and compare catalog, keys, fields, versions and tombstones in a stable order. Comparing file names or row counts could overlook different field values.

**Scope.** The join process concerns members of one cluster. A second independently writable cluster at another site has a separate consensus history. Synchronizing it requires a decision on write direction, conflicts and acceptable data loss. A foreign cluster ID must never trigger automatic import.

### Operations

**Deployment boundaries.** Three local processes demonstrate process failures and recovery. Use independent machines, disks and failure domains for high availability. Create off-cluster backups from consistent snapshots and restore them in an isolated environment. Before exposing services beyond loopback, require encrypted transport, mutual node identification, authorization and restricted access to management ports.

**Diagnostics.** Record per-node role, term, membership, durable log progress, commit, apply and checkpoint indexes, queues, flush latency, snapshot progress and available storage. After each election, measure time to the first successfully acknowledged point. See [measured results](benchmarks.md) for this local setup. There is no production service-level guarantee.

## 7. Implementation stages and acceptance

| Step | Implementation | Exit criterion |
|---|---|---|
| A | In-memory state, logical commands, JSON types and deterministic application | Two independent instances produce identical logical tables, JSON projections and errors from the same commands. |
| B | Local log, Arrow buffer, first Parquet generation and recovery | Termination at each publication boundary preserves all acknowledged changes without duplicates. |
| C | Three processes, OpenRaft, fixed membership and snapshots | No success with one copy. A member can rejoin after log truncation. |
| C1 | GraphQL on each node and an initial web overview | Local diagnostics and cluster-wide status remain clearly distinguishable during elections. |
| D | DataFusion, PGWire, Influx Line Protocol and Grafana queries | Basic inserts and queries against the [shared dataset](testing.md) yield the same results before and after a leader change. |
| E | Multiple SQL sessions, versions, conflicts and compaction | Full `check` run with commit and rollback. No visible partial commit or reappearing deletion. Stable older snapshots. |
| E1 | GraphQL catalog, configuration, queries and web editor | Create a table in the browser, populate it with SQL and query the same values through the browser and Grafana. |
| F | Prometheus profile, reference dashboards and benchmarks | A compatibility matrix and measurement results guide release and optimization decisions. |

Use the [recorded throughput, log bandwidth and data sizes](benchmarks.md) together with deployment measurements before committing to sharding. One extension could use independent Raft groups per database or tenant. This keeps common joins and transactions local. Cross-group reads, global snapshots, partition migration and distributed commits would need a separate design.
