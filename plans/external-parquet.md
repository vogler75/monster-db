# External Parquet tables

**Status** — Planned. Nothing is implemented yet.

**Goal** — Create a read-only SQL table from an existing Parquet file without copying its data into MonsterDB. In a cluster the file must be available on every node, as a local copy or through a shared file system.

```sql
CREATE EXTERNAL TABLE weather STORED AS PARQUET LOCATION 'weather.parquet';

SELECT station, avg(temperature) FROM weather GROUP BY station;

DROP TABLE weather;
```

## Starting point

`monsterdb serve --archive` already [serves Parquet files directly](../docs/scada-import.md#stage-a-legacy-archive). The [archive reader](../src/archive.rs) is a DataFusion table provider that can be extended. A trial with version 0.5.1 confirmed queries, aggregates and joins with ordinary tables. It also showed these limits:

| Today | External tables |
| --- | --- |
| One table per server process | Any number, in any database |
| Set up with a server option, two JSON files and a restart | One SQL statement on a running server |
| Startup fails for `SMALLINT`, `DATE` and microsecond timestamps | Values are converted while reading |
| `CREATE VIEW` over the table fails | Views and Influx queries can use it |
| `CREATE TABLE` with the same name hides it silently | The name is reserved in the catalog |
| Skips whole files by time | Also skips row groups by column statistics |

[Importing](../docs/export-import.md) remains the better choice for data that needs writes, replication, backups or time-series indexes.

## Decisions

### Location

- A new optional setting `storage.external_dir` names the directory for external files. Without it, `CREATE EXTERNAL TABLE` is refused. Each node has its own setting, so the paths may differ between nodes.
- `LOCATION` is a relative path with `/` as separator, resolved below `external_dir` on each node. Absolute paths, `..`, URLs and links that lead outside the directory are rejected. Check the resolved path each time a file is opened, not only at creation.
- Only administrators can create and drop external tables. Reading follows the normal database permissions.
- `external_dir` must not overlap `data_dir` or `export_dir`.
- MonsterDB never writes, renames or deletes anything in this directory.

### Catalog

The replicated catalog stores a separate object with ID, revision, name, location, columns, row count and file identity. It is not a `Table`, because it has no primary key, versions or checkpoints. The name shares one namespace with tables and views.

- `CREATE EXTERNAL TABLE` takes the columns from the file. Explicit column lists are not part of the first version.
- `DROP TABLE` removes only the catalog entry. It is refused while a view or Influx query uses the table, as for ordinary tables.
- `INSERT`, `UPDATE`, `DELETE`, `ALTER TABLE` and imports fail with a message that the table is read-only.
- In active/active mode only the catalog owner can create or drop external tables.

### File identity

The identity is the file size and the SHA-256 of the Parquet footer. The footer holds the schema, row counts, offsets and usually statistics, and reading it is fast even for huge files. Modification times are unsuitable because they differ between copies.

This detects a replaced or different file. It does not detect every damaged data page. A full checksum would read the whole file and is left out.

### Clusters

**The file must exist on every node.** Two setups are supported:

| Setup | Operator's task |
| --- | --- |
| Local copies | Put identical files below `external_dir` on every node before creating the table. |
| Shared file system, such as NFS or SMB | Mount it on every node and point `external_dir` to it. |

- The leader reads and checks the file, then commits the definition through Raft. Applying the entry **never opens the file**. Otherwise a missing file could stop replication or make nodes diverge.
- Every node compares its own file with the committed identity before use. If the file is missing or different, queries on that table fail and name the node and location. Other tables and the readiness of the node are not affected.
- The management API and the dashboard show the state of each external table on the responding node: `AVAILABLE`, `MISSING`, `MISMATCH` or `NOT_CONFIGURED`.
- A new node receives the definitions but not the files.

A shared file system adds two rules:

- **Slow or unreachable mounts** — File access runs on blocking threads with a time limit for the caller. Startup, Raft and queries on other tables never wait for it. Limit concurrent opens, because a thread stuck in a network file system cannot be cancelled.
- **Replaced files** — Publish a new version by writing a temporary file and renaming it. An overwrite in place can break running queries. The changed identity makes later queries fail until the table is dropped and created again.

### Backup

A backup contains the definition, not the Parquet file. The backup command names the external files that need their own backup. Restore works without them, and the tables stay unavailable until the files are present.

### Types

| Parquet or Arrow type | Column type |
| --- | --- |
| Boolean | `BOOLEAN` |
| Integers up to 32 bits signed or 16 bits unsigned | `INTEGER` |
| 64-bit signed and 32-bit unsigned integers | `BIGINT` |
| 64-bit unsigned integers | The existing unsigned 64-bit type |
| 16-bit and 32-bit floats | `REAL` |
| 64-bit floats | `DOUBLE PRECISION` |
| Decimals up to 38 digits, scale 0 or more | `DECIMAL(p, s)` |
| Text, also dictionary-encoded | `TEXT` |
| Dates and timestamps | `TIMESTAMPTZ` in nanoseconds. Without a time zone they count as UTC. |
| MonsterDB JSON columns | `JSON` or `JSONB` |
| Binary, time of day, lists, maps and structures | Rejected with the column name |

A date outside the nanosecond range, about the years 1677 to 2262, causes an error in the query instead of a wrong value. External data can contain NaN and infinity. Test that every output format handles them.

### Reading

- Read only the requested columns, stream batches and use the memory limits of ordinary queries.
- Skip row groups with min/max statistics for comparisons on numbers, text and timestamps. Statistics only exclude data, and DataFusion still evaluates every filter. Compare **after** the type conversion. Missing statistics and NaN must never exclude rows.
- Read the footer once per file and keep it in a bounded cache. Check size and modification time at each query and compare the identity again if they changed.
- Keep one open file per scan, so a renamed replacement cannot mix two versions.

Decide at the start of phase 1 whether to extend the archive reader or to use DataFusion's Parquet source, which already includes pruning. The latter must keep the path checks, file identity and limits.

## Phases

### Phase 1: read-only tables on all deployments

- [ ] Setting `storage.external_dir` with validation, regenerated schema, examples and guide
- [ ] Syntax, administrator check and safe path resolution
- [ ] Catalog object with create, drop, snapshots, backup and logical fingerprint. Snapshots of older versions still load.
- [ ] Reader with type conversion and row group pruning
- [ ] `information_schema`, PostgreSQL catalog, SQL views, Influx queries, MCP, table export and GraphQL list the table and can read it
- [ ] State per node in the API and dashboard
- [ ] Clear errors for writes, missing files, different files and unsupported types
- [ ] Guide in `docs/` with local copies and shared file systems

### Phase 2: convenience

- [ ] A directory or pattern of files with the same schema as one table
- [ ] `REFRESH EXTERNAL TABLE` to accept a replaced file without dropping dependent views
- [ ] A choice of columns, so files with unsupported columns can be used
- [ ] Replace `--archive` with external tables, with a migration note

### Later: writes

Parquet files cannot be changed in place. `INSERT` could add new files to a directory, which needs a manifest and one designated writer, especially on a shared file system. `UPDATE` and `DELETE` are not planned. Import the data into an ordinary table instead. This needs its own plan.

## Tests

| Area | Expected result |
| --- | --- |
| Files from DuckDB, PyArrow and MonsterDB export | Same rows and values as the source tool, for every supported type including NULL |
| Pruning | Same results with and without statistics, and fewer bytes read for a selective filter |
| Paths | `..`, absolute paths, URLs and links to the outside are refused. The error does not reveal whether the target exists. |
| Permissions | Readers and writers cannot create or drop. Readers can query. |
| Three nodes, file missing or different on one | The definition replicates, only this node reports an error, and it recovers once the file is correct. |
| Active/passive and active/active | Definitions replicate, and the peers' fingerprints match. |
| Shared directory on three nodes | All nodes return the same rows, also after a leader change and a restart. |
| Unresponsive file system | Startup, replication and other queries continue. |
| File replaced during a query | The query returns one version or an error, never a mix. |
| Backup and restore without the file | Restore succeeds, and the table works after the file is added. |
| `DROP TABLE` | The file is unchanged. |

## Open questions

1. Should `CREATE EXTERNAL TABLE` also ask the other reachable nodes for the file and warn about missing copies? The proposal is a warning only, so an offline node does not block the statement.
2. How long may opening a file take before the query fails? The proposal is 10 seconds.
