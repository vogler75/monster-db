# Query an existing Parquet file

An external table gives a single Parquet file a SQL name. MonsterDB reads the file in place, so the file must remain available. Administrators can register multiple tables without restarting the server after setup. For writable data, use [import](export-import.md) or the [native loader](bulk-import.md).

## Set up the directory

Choose a directory dedicated to source files. Give the server read access and reserve write access for the people who publish files. Anyone with database read access can query the registered data and see its relative location. Keep secrets and unrelated files outside this directory.

Add `external_dir` under `storage` in each [node configuration](configuration.md) and restart that node. This example uses three sibling directories beside the YAML file.

```yaml
storage:
  data_dir: data
  export_dir: exports
  external_dir: incoming
```

You can also use an absolute path, such as `/mnt/history` or `'D:\History'`. Keep the external directory separate from the data and export directories, including their parents, children and link targets. Omit the option to disable access. The server never creates the directory or modifies its files.

## Register and query

Put `weather.parquet` in `incoming`. The file in this example has a text column named `station`, a timestamp named `observed` and a numeric column named `temperature`. Connect to the desired database as an administrator and run the first statement. Ordinary readers can then query it.

```sql
CREATE EXTERNAL TABLE weather STORED AS PARQUET LOCATION 'weather.parquet';

SELECT station, avg(temperature)
FROM weather
GROUP BY station;

CREATE VIEW station_means AS
SELECT station, avg(temperature) AS mean_temperature
FROM weather
GROUP BY station;

CREATE INFLUX DATABASE climate AS
SELECT observed AS time, station AS measurement, temperature FROM weather;
```

Use a single quoted relative path with forward slashes, for example `'reports/2025/weather.parquet'`. Absolute paths, URLs, empty components, `.`, `..`, backslashes and links that escape the directory are refused. The server checks the path on every open. Columns come from the file. Quote mixed-case names in SQL.

The [Influx database](ingestion.md) in this example exposes each station as a measurement. You can also join external tables to native tables, inspect the columns through `information_schema` and `pg_catalog`, and query them through GraphQL and MCP. MCP discovery uses kind `EXTERNAL`. The dashboard shows an external table's columns, file state and available actions under **Databases**.

External tables have no primary key or write path. Inserts, updates, deletes, schema changes and imports into the table are refused. [Export](export-import.md) can write the converted rows to another Parquet file. For a time range, choose a timestamp column. To import these rows into a native table, create a destination with a suitable key first.

## Local copies and shared mounts

All nodes need the same bytes at the same relative path. The configured root can differ per node.

- **Local copies** — Copy the file to every replica, including learners, before registering it. Preserve its name and contents. Modification times may differ.
- **NFS or SMB** — Mount the same directory on every host and grant the server account read access. Prefer a read-only mount. Check it from the service account on each machine.

The leader reads the schema and records the row count, byte length and SHA-256 of the serialized Parquet footer metadata. PostgreSQL clients receive a notice if the writer cannot verify a peer promptly. A missing peer copy does not veto creation. The normal replication requirements still apply. In active/passive mode create and drop on the active node. In active/active mode use the connected catalog owner.

Replication, startup and snapshot installation use only the saved definition. A scan checks the local copy. It opens a single file handle, projects the requested columns and uses compatible min/max statistics to skip row groups before evaluating filters. Each node caches decoded metadata for up to 128 files within 64 MiB. The maximum footer size is 64 MiB. Changes to file identity, size or modification time trigger another footer check. This check does not verify every data page.

## Check availability

Connect to each node's management endpoint. Find the table ID in `tables(databaseId: ...)` and run the [ExternalFileStatus query](../api/examples/dashboard.graphql) with that ID. A catalog listing itself does not access the mount.

| State | Action |
| --- | --- |
| `AVAILABLE` | This node has the expected file. |
| `MISSING` | Check the mount, relative path, permissions and access time. A busy or unreachable file system can also produce this state. |
| `MISMATCH` | Restore the original copy or register a new version. |
| `NOT_CONFIGURED` | Set `storage.external_dir` on this node and restart it. |

External reads use up to eight dedicated workers per node. A query stops waiting after ten seconds without progress, or earlier if its own timeout expires. A stalled system call keeps its worker until the OS returns. Other tables and replication continue independently. After restoring the file, use **Check again** or rerun the query.

## Data types

| Source | SQL result |
| --- | --- |
| Boolean | Boolean |
| Signed integers through 32 bits and unsigned through 16 bits | Integer |
| Signed 64-bit and unsigned 32-bit | Bigint |
| Unsigned 64-bit | Unsigned 64-bit, reported as numeric to PostgreSQL |
| 16-bit and 32-bit floats | Real |
| 64-bit float | Double precision |
| Decimal with 1–38 digits and scale from zero through precision | Decimal with the same precision and scale |
| Text, including dictionary encoding | Text |
| MonsterDB JSON and JSONB | Original document type |
| Date and timestamp | Timestamp with time zone, in nanoseconds |

Dates are midnight UTC and timestamps without a zone are interpreted as UTC. Values outside the nanosecond range (roughly 1677–2262) fail when that column is read. Binary values, time of day, lists, maps and structs are unsupported. Registration identifies the offending column. JSON results represent non-finite floats with the strings `NaN`, `Infinity` and `-Infinity` to distinguish them from nulls.

## Back up, replace or remove

[Backups](operations.md#backup-and-restore) include the definitions. Back up the source files separately. The server logs each external location during backup and `monsterdb verify --backup FILE` lists them in `externalFiles`. A restore can start with the files offline. Restore the matching files under each node's root to make the tables readable again.

Publish replacements under new names or by atomic rename. Never overwrite an open file in place. To change the registered identity, remove dependent objects first and register the replacement. Only an administrator can drop the table.

```sql
DROP INFLUX DATABASE climate;
DROP VIEW station_means;
DROP TABLE weather;
```

The Parquet file remains on disk. Existing `serve --archive` deployments can keep using their separate archive manifests.
