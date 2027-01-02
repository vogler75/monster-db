# GraphQL and the web dashboard

[Schema](../api/schema.graphql) · [Dashboard operations](../api/examples/dashboard.graphql) · [Example variables](../api/examples/variables.json) · [JSON and SQL](json-sql.md)

Every node exposes the same GraphQL API at `/graphql` on its management port and serves the embedded UI at `/ui/`. The UI uses relative URLs. Give a cluster a stable address in front of the reachable nodes. Keep individual node addresses for direct diagnostics. While a node starts, the dashboard shows the [startup progress](operations.md#progress-during-startup). The local [cluster environment](../tests/cluster/README.md) uses management ports 18083, 18093 and 18103. The test harness can call `GET /cluster/status` independently of GraphQL.

## Active and passive pairs

[Compare modes and check a running deployment](replication-modes.md#check-a-running-deployment) with one GraphQL query. Read readiness alone cannot tell you where to write.

On [paired nodes](redundancy.md) open Redundancy in either dashboard. The page shows the current writer, local and remote log positions, last successful comparison, contact time, snapshot progress and acknowledgment timeout. The query editor stays available for local reads. To switch, use the active dashboard while both nodes are synchronized. The button requires cluster administration rights.

Read `redundancy` on either node and subscribe to `redundancyChanged` for updates. Standalone and majority deployments return null for the status query. Administrative requests include a unique request ID, the pair ID and the current epoch. Update settings with the expected revision. Poll `redundancyOperation(requestId: ...)` if the response is lost. Each node retains up to 128 recent receipts. The operation examples include explicit confirmations for disaster recovery. Only submit these after the old writer has been fenced externally.

## Active-active writers

**Writer + catalog** identifies the configured catalog owner. Both writers accept ordinary SQL changes and eligible measurements. [Check which operations need the catalog owner](replication-modes.md#the-catalog-owner) before routing administrative requests.

In the [active-active deployment](active-active.md), open **Active-active** in either console. Check that the two applied positions match the last verified positions. A green local process alone says nothing about the remote disk. Pausing delivery on either node persists across restarts. Allow the queues to drain before reviewing alternatives on the catalog owner. If a writer is destroyed, `declareWriterLost` lets the survivor [export its data for a new pair](active-active.md#recover-after-losing-a-writer-for-good).

Read `activeActive`, subscribe to `activeActiveChanged` or wait for a batch token with `activeActiveBatch`. A monitor sees delivery counters. A set `clockWarning` means that the [host clocks differ](active-active.md#clock-differences) or that changes are held back because of it. The `olderSqlRowsSkipped` count is local to the receiver. It counts incoming rows and deletes superseded by newer SQL writes. `olderFieldsSkipped` counts measurement values superseded by newer ones. A reader can inspect `sharedWrites` and `mergePolicy` on each authorized table. A cluster administrator can set the local pause flag. The [example operations](../api/examples/dashboard.graphql) include each call. In other deployment modes the status is null.

In strict two-copy mode, checking `operation(requestId: ...)` on the originating writer returns `PENDING` until the peer confirms the batch. The local change can already be visible. Reuse the same request ID and arguments when retrying. Both dashboards can inspect cluster and per-node settings. Submit changes on the catalog owner.

## GraphQL CORS

Set `graphql.allowed_origins` in each node's YAML configuration. Validate the file with `monsterdb validate --config node.yaml` and restart the node. Apply the same settings across nodes behind a load balancer.

```yaml
graphql:
  allowed_origins: ["https://console.example.com", "http://localhost:5173"]
```

Omit the section or use `[]` for same-origin only. Entries match the entire origin, including scheme and any non-default port. Omit paths and trailing slashes. Custom desktop schemes are supported. Only use `["*"]` for test data that any reachable website may read. It includes opaque origins such as `null`. Partial wildcards and mixing `*` with specific entries are invalid.

The policy applies only to the management listener's `/graphql` endpoint. It covers POST requests, OPTIONS preflight and the Origin check for WebSocket subscriptions. Browser clients can request custom headers, including Authorization. Credentialed browser requests using cookies are unsupported. Host and subnet checks still apply.

- Passwordless nodes give cross-origin callers a reader identity for the configured LAN database or the node's default database. This includes requests to localhost. Introspection, monitoring and read-only query jobs are available. Changes to tables, databases and settings are denied. Job ownership is separated by origin and, on the LAN, source address.
- Secure nodes still require authentication and apply the authenticated account's permissions. A preflight does not require credentials.
- Same-origin requests and native clients sending no Origin retain the normal listener permissions. CORS cannot authenticate native clients. Keep passwordless administration restricted to the local machine.

For browser regression tests, set `MONSTERDB_BIN` to the server executable and run `node api/cors.mjs` with the API test dependencies and Chrome installed. The tests use temporary nodes.

## Features

| Page | GraphQL operations in the example catalog | Behavior |
|---|---|---|
| Overview | `Dashboard`, `NodeHistory`, `WatchCluster` | Leader, quorum, minimum copies, reachability, replication lag, snapshot progress, CPU history, node activity, throughput, latency and storage |
| Databases | `DatabaseList`, `NewDatabase`, `ExploreDatabase`, `RemoveDatabase` | Paginated databases and tables, sizes and estimated row counts. [Dropping a database](operations.md#dropping-a-database) is available through the API and SQL. |
| Influx databases | `ExploreDatabase` | [Influx database names](architecture.md#influx-database-names) of the selected database with their target and access. Create and drop them with SQL. |
| Table storage | `RowsOverTime`, `SegmentPeriods`, `TableSegments`, `SegmentLayout`, `ExportRange`, `ExportStatus`, `CancelExport`, `CompactionPreview`, `StartCompaction`, `CompactionStatus`, `CompactionJobs`, `CancelCompaction`, `AutomaticMerge` | Rows per year, month or day, Parquet file details, downloads, time-range exports, [combining small files](#combine-files) and the [progress of automatic merging](parquet-files.md#watch-the-progress) |
| Tables | `InspectTable`, `ExternalFileStatus`, `NewTable`, `ExtendTable`, `RemoveTable` | Column types, keys, indexes and external file state. Confirm name and revision before dropping a table. |
| Measurements | `PublishMeasurement`, `RemoveMeasurement` | Expose an existing table as a read-only measurement, or [add tags from a lookup table](architecture.md#measurements-joined-with-a-lookup-table) with `lookup`. Removing the measurement preserves the data. |
| [Graphs](graphs.md) | `Graphs`, `Graph`, `GraphNodes`, `Neighborhood`, `GraphLinks`, `Memberships` | Browse a tree or network at a UTC instant and look up a signal across projections. |
| Graph editing | `GraphSources`, `PreviewBinding`, `NewMappedGraph`, `PreviewGraph`, `ApplyGraph`, `DropGraph`, `CheckGraphOperation` | Inspect and validate bindings, apply a batch and recover its receipt. |
| Graph queries | `ResolveGraph`, `Execute`, `Poll`, `Results`, `Cancel` | Resolve groups into channels, inspect paths and send the generated SQL with its typed parameters to a query job. |
| Query editor | `Execute`, `RunStatement`, `RunningQueries`, `Poll`, `Results`, `Cancel`, `WatchQuery` | SQL, InfluxQL and PromQL. Run time, [query plan](#query-plan), cancellation, tables, time charts and bounded results. [SQL changes](#changes-in-the-query-editor) after a confirmation. |
| Query log | `SqlStatements` | [Recent and slow SQL, InfluxQL and PromQL statements](operations.md#query-log) of any node, with filters, details and errors |
| Settings | `Configuration`, `PreviewConfiguration`, `SaveConfiguration`, `CheckOperation` | Show validity and restart requirements. Display configured and active values separately. |

The embedded [console](../ui/index.html) loads the same operation catalog as external clients and polls status every five seconds. It keeps access tokens in memory. You can also [host it separately](#host-the-dashboard-separately). Configure accounts in the node YAML file and use the authenticated [membership and backup endpoints](operations.md) for operator tasks.

### Select the database

Databases, Graphs and the query editor share one selector in the top bar. The choice applies to all three pages. Other pages do not show it.

The address contains the database and what is open, so reload, Back and shared links work:

| Page | Address |
|---|---|
| Databases | `#databases?db=lab&table=readings`, optionally with `tab=storage`, `tab=structure` or `tab=measurements`, or `influx=` with an Influx database name |
| Graphs | `#graphs?db=lab&graph=home`, optionally with `node`, `asOf`, `start` and `end` to open a node and a time range once |
| Query editor | `#query?db=lab`, optionally with `table` to start with an example for it |

Encode names as in any URL query. A link without `db` keeps the current database, or opens the first one in a new page. If a database, table or graph of a link does not exist or you have no access to it, the page says so and opens nothing else.

In the query editor, selecting another database keeps the statement, language, parameters and limits. Only an example that you have not edited changes. A running query stays with its database. Every result names its database and is marked if another one is selected. The confirmation of a change names the database that was selected when you started it.

### Host the dashboard separately

With Node.js 22 or later and a checkout of this repository, serve the console from its own process. It needs no build step or npm packages. Pass the management address of a running node.

```sh
node api/dashboard.mjs http://127.0.0.1:8089 --port 8100
```

Open `http://127.0.0.1:8100/ui/`. The address and port in the example are the defaults. The process reads the console from `ui/` on each request, so changes appear after a reload of the page. It forwards GraphQL requests and file downloads to the node. Use a checkout of the same version as the server.

A node without TLS treats a local connection as the administrator and grants other rights by network address. All users of the separate dashboard share the rights of the computer it runs on. It therefore accepts only local connections. To open it to others, use a node with HTTPS and accounts and add `--listen` with an IP address of this computer. The dashboard itself speaks HTTP, so place an HTTPS proxy in front of it to protect the sign-in. For a private certificate authority, set `NODE_EXTRA_CA_CERTS` to its certificate file.

### Editing and querying graphs

Open **Graphs** or follow **Used in graphs** from a table. The [walkthrough](graphs.md#try-the-two-trees) shows how a signal can appear in both a room and a sensor class. Use an effective UTC instant to browse the topology. A separate chart interval controls which readings are loaded.

For external clients, start with the [examples and fragments](../api/examples/dashboard.graphql) and [input values](../api/examples/variables.json). Use the database ID from `DatabaseList`. A returned `graphId` selects the named projection. Include its current `id` as `definitionId` when editing to guard against a replacement with the same name. Supply `expectedRevision` and, for shared changes, `expectedRegistryRevision`. Both values are opaque. To recover a lost graph change reply, use `CheckGraphOperation` with the original request ID and `graphDatabaseId` on the submitting node.

A resolved SQL template covers all qualifying signals. Keep its parameters separate from the SQL text. Pagination limits the visible inventory, independent of how many signals the SQL query evaluates. If a revision changes, reload the selection before replay. See [diagnostics](graphs.md#inventory-and-diagnostics) for invalid links, missing data and stale readers.

## Parquet files per table

For [external tables](external-parquet.md), select **External** under **Databases**. The detail panel shows the file path and status on this node. Use **Check again** after a repair. In GraphQL, filter the items from `tables` by `kind: EXTERNAL` and call `externalFile(tableId: ...)` on each node for its local status. Use the query editor to register a file with SQL.

Open **Databases** and select a table. **Time series** and **Relational** above the table list show only that kind of table. **Influx databases** lists the names created with `CREATE INFLUX DATABASE`. Select one to see its table or query. A table shows the names that use it, which must be dropped before the table. The table list shows compressed Parquet bytes.

The details of a table are in three tabs:

| Tab | Content |
|---|---|
| **Storage** | [Rows over time](#rows-over-time) and [Table settings](#combine-files) of a time series, and the Parquet files |
| **Structure** | Columns and indexes |
| **Measurements** | Measurements that read the table, and Influx databases that use it |

A time series opens with **Storage** and an ordinary table with **Structure**. The tab you choose stays when you select another table. External tables have no tabs.

For a time series, the **Parquet files** section is collapsed and shows the number of files and their size. Open it to browse them.

With more than 100 files, the section first groups them by year, then by month and day, with files, stored rows and size per period. A period with up to 100 files lists them, newest first, with their UTC time range, stored rows, size and source. **List files** skips the grouping. A period opened in **Rows over time** also applies here. Hover over a start time for the file name and over a size for exact bytes.

Files with the same time range share one row with their number, total rows and total size. Select it to see the files. Such files are normal and hold different data:

- Rows are sorted by series first and then by time, and are split into files by row count. The files of one checkpoint therefore cover the same period with different series.
- Finished days are merged into slices in the background. Each file of a slice shows the time range of the whole slice, not its own first and last point.

You can page through the list while data is written. Files that are merged in the meantime can move or disappear. If a page cannot be loaded, the current one stays visible and **Reload files** starts again at the first page.

Run this SQL in the database that owns the table.

```sql
SELECT database_name, table_name, file_name, source, row_count,
       size_bytes, min_time, max_time
FROM monsterdb.segments
WHERE table_name = 'readings'
ORDER BY min_time, file_name;
```

For GraphQL use the table ID from `ExploreDatabase`. The [TableSegments example](../api/examples/dashboard.graphql) requests 25 files per page, sorted by start time.

```graphql
query Storage($id: ID!, $after: String) {
  segments(tableId: $id, first: 25, after: $after) {
    totalCount totalBytes totalRows minTime maxTime
    items { databaseName tableName fileName source rowCount sizeBytes minTime maxTime }
    pageInfo { hasNextPage endCursor }
  }
}
```

Pass `endCursor` as `after` while `hasNextPage` is true. A cursor holds the position of the last file, so it stays valid while checkpoints and merges change the list. It belongs to one user, table and filter. Any other use returns `STALE_CURSOR`. Totals cover all pages.

`segmentGroups` returns the rows of the console, with files of the same time range combined and the newest first. A group with a single file includes it as `file`. For the files of a larger group, pass its `minTime` and `maxTime` to `segments`. In both queries `totalCount` counts files.

Pass `within` as `YYYY`, `YYYY-MM` or `YYYY-MM-DD` to select files whose time bounds touch that UTC period. `segmentPeriods` returns the totals per year, or per month or day inside `within`. A file that crosses a boundary counts in each period it touches. `undatedCount` counts files without time bounds.

Each row represents a file reference on the responding node. The source is `checkpoint` for newly saved rows, `slice` for older rows that were [moved out of the memory index](operations.md#memory-for-time-series) or combined, `bulk` for imports and `archive` for a mounted archive. A slice replaces checkpoint files once they have no other current rows. Until then both are listed and their time ranges can overlap. Stored rows can include older versions and deletion markers. Pending writes appear after checkpoint. Time bounds are null for ordinary tables and files without usable timestamp statistics. Sizes count compressed file bytes per table, excluding logs, indexes in memory and obsolete files. Shared files can contribute to multiple tables. Compaction may produce different files on each node.

### Combine files

Cluster administrators can [combine the small files](operations.md#combine-files-manually) of a table in the same section, for all periods or for the one that is open. **Merge now** lists each kind of file with its number now and after merging. **Merge…** asks for confirmation and starts a background job, and the section shows its progress. The responding node does the work.

**Table settings** is a separate card for time series, in the same tab. It decides whether the server [stores finished days by day or by month](parquet-files.md#daily-or-monthly-files) from now on and [how many days it waits first](parquet-files.md#when-a-day-is-merged). It starts no merge. The card also shows the [progress of automatic merging](parquet-files.md#watch-the-progress), from the GraphQL query `automaticMerge`.

With GraphQL, pass the `id` of `previewCompaction` and a new request ID to `startCompaction`, then poll `compactionJob`. Repeat the same request ID after a lost reply. For bulk uploads, `maxFileBytes` and `filePeriod` of the preview set the size and the period of the new files. A changed table or an expired preview returns `REVISION_CONFLICT`, and a node that already runs a job returns `BUSY`. `compactionJobs` lists the recent jobs of all reachable nodes and `cancelCompaction` stops one. The [examples](../api/examples/dashboard.graphql) contain all five operations. Jobs are kept in memory until the node restarts.

`publishedGroups`, `filesBefore` and `filesAfter` count only files that a checkpoint already uses. `filesAwaitingRemoval` counts replaced files that still have readers.

After merging bulk uploads, `segments` and `monsterdb.segments` list the new file instead of the uploads. `GET /bulk` still returns every upload.

### File details and download

**File details** reads the file footer and lists row groups, compression and the size of each column. GraphQL offers the same through `segment`. Administrators can download a listed file with the button beside it or over HTTP on the management port.

```sh
curl -OJ http://127.0.0.1:8089/tables/TABLE_ID/files/FILE_NAME.parquet
```

Secure nodes need the `Authorization` header. A download requires `DATA_EXPORT`, which only administrators have. Raw files can contain replaced and deleted values that queries no longer return, plus internal `__mdb_` columns. Passwordless LAN readers cannot download files. Request the file from the node that listed it. Compaction can retire a file at any time, so reload the list when a file is no longer found.

## Rows over time

A time series shows its live rows per UTC year, month or day, including writes that are still pending. Select a year or month to open it. **Automatic** picks the interval from the covered time. `rowHistogram` returns the same counts and omits empty periods. A result has at most 1,000 periods.

Counts come from the state of each day and the bulk manifest. The time column is read only for bulk files that cross a period boundary, and those counts are kept in memory. The first daily view of a large bulk history can therefore take longer.

## Export a time range

To write files on your own computer or export whole tables, use the [export command](export-import.md).

**Export** writes one Parquet file with the rows from an inclusive start to an exclusive end. Times are UTC. The file contains the current table columns without internal ones, sorted by time and then by tags or primary key. For a relational table choose a timestamp column. Tables without one have no export.

The file goes to `storage.export_dir` on the responding node, by default `exports` inside the data directory. The server derives the name from the database, table and range, and adds a number instead of replacing an existing file. It never accepts a path from a client. MonsterDB does not delete exports.

Exports run in the background from one consistent snapshot. Each node runs one at a time and only administrators can start them. Large ranges sort on disk in the export directory, so keep free space of at least the uncompressed size of the range. A failed or cancelled export leaves no file. A restart ends a running export and can leave a `.mdb-export-` folder that is safe to delete. Poll `exportJob` with the ID from `startExport`. Any node can answer while the exporting node is reachable. A range without rows fails with `NO_DATA`.

## Connect a client

For a standalone test, open [the console](http://127.0.0.1:8089/ui/) after following the [quick start](../README.md#start-a-local-database). On a secure installation use HTTPS and an `Authorization: Bearer <token>` header. Check both the HTTP status and the GraphQL `errors` array. GraphQL can return a successful HTTP status with a failed field.

```sh
curl -sS http://127.0.0.1:8089/graphql -H "Content-Type: application/json" -d '{"query":"{ localNode { id version ready } viewer { displayName permissions } capabilities { languages maxPageSize subscriptions } }"}'
```

For live updates, connect to `/graphql` over WebSocket with `graphql-transport-ws`. Pass the same header in `connection_init.payload.authorization` for a secure browser session. Wait for `connection_ack` before sending `WatchCluster` or `WatchQuery`. Fetch current state once after reconnection. Owner failure causes the loss of that node's in-memory jobs.

| Limit | Default or maximum |
|---|---|
| POST body and WebSocket frame | 2 MiB and 1 MiB |
| GraphQL depth and complexity | 16 and 500 |
| Page size and metric sample count | 500 records and 1,440 samples |
| Query without explicit limits | 1,000 rows and 10 seconds |
| Default cluster ceilings | 100,000 rows and 30 seconds. Discover active values via `capabilities`. |
| Completed results | 32 MiB per result, 256 MiB aggregate budget and 4,096 jobs per process. Finished jobs expire after ten minutes. |

## Requests and ownership

- `POST /graphql` accepts JSON with `operationName`, `query` and `variables`. Send the selected operation and the fragments it uses. The matching entry in the [variables file](../api/examples/variables.json) provides examples. In operation, obtain IDs and revisions from previous responses.
- `localNode` always describes the process receiving the request. `cluster` returns a timestamped overview. Represent missing data as unknown or unreachable. A minority may offer local diagnostics but must never claim a current cluster view.
- In a pair either peer can read the other's node status and metric history through the private observation endpoint. This endpoint accepts only `localNode` and `metrics` with the original identity and the usual pair and epoch checks. General control requests still require a voting peer. Missing peer samples stay unknown.
- `latest.cpuCores` and `metrics.cpuCores` measure process CPU in logical cores, sampled once a second. The first reading can be null. Divide by `logicalCpus` to obtain the share of available CPU capacity. `backgroundTasks` lists concurrent work. `tagIndexes.current` reports a live bulk-table index scan and its segment counters. Database and table names are null without read access to that database. See [pair activity](redundancy.md#interpreting-activity-on-both-nodes).
- In a majority cluster, voters forward catalog changes and cluster settings to the leader through the same replicated write path as SQL. In active/passive, submit them to the active node. In active/active, use the catalog owner.
- The explicit node ID determines the target of node-specific settings. MonsterDB replicates desired values with that ID. Only the addressed process activates them. Identity, data path, transport addresses and secrets stay outside this API.
- `QUERY_TIMEOUT_MS` and `MAX_QUERY_ROWS` apply cluster-wide. `COMPACTION_WORKERS` and `FLUSH_BATCH_BYTES` tune a node. Changes may never move acknowledgment ahead of required synchronization. Recheck values, permissions and revisions before committing settings together.
- On a version conflict return `REVISION_CONFLICT` and reload current state. Keep `requestId` stable for a given request and identity. Reject the same ID with different content. Within the advertised retention period, `operation` checks the result of settings and catalog changes. `PENDING` and unknown outcomes carry no confirmation of a change.

## From schema to chart

1. Select the database and read its revision. `NewTable` with [series.json](../api/examples/series.json) creates a native time series. It requires one timestamp column, optional text tags and at least one field. Tags and time determine the key.
2. Alternatively create the relational table from [variables.json](../api/examples/variables.json). `InspectTable` returns stable column IDs. `PublishMeasurement` maps them according to the [Influx contract](architecture.md#existing-sql-tables-as-measurements). Both examples use the same measurement name, so run them in separate test databases.
3. Write measurements using Line Protocol for the native series or PostgreSQL for the relational source. Typed mutations and `RunStatement` handle DDL. Bulk data uses the direct data interfaces.
4. `startQuery` validates exactly one read-only statement at the plan level, binds typed parameters and pins a snapshot. Prevent file, network and write operations through SQL functions. The executing node owns the job. Route pages, status and cancellation there by job ID and check authorization on every call.
5. On success `queryPage` returns columns and rows in matching order. Provide one cell per column and use null for missing values. Use strings for large integers and decimals and UTC nanosecond text for timestamps. Expose Influx tags as named columns for time charts. Bind cursors to user, job and snapshot. Indicate the result limit with `truncated`. For expired results or owner failure, explicitly ask the user to rerun the query.

## Query plan

The query editor shows how long the server worked on a query, without the way to the browser. To see which part takes the time, select **Explain** instead of **Run query**. It runs `EXPLAIN ANALYZE` and lists each step with its time, share, rows and details. The slowest step is bold. Data flows from the bottom to the top.

- **Reading a table** is usually the largest part. `selected_by` in its details lists the columns that limit what is read, such as `time` and a tag. Filters on other columns apply only after reading. If a tag of your `WHERE` clause is missing there, the scan reads the rows of all tags. This happens if the tag is inside a function or combined with another column by `OR`.
- **Rows** of a table read are the rows that left it, before the filter above.
- **Imported files.** For a time series with [bulk history](bulk-import.md), the text output shows `imported_files_read` and `imported_files_skipped`. A file is skipped if its time range or its tags cannot match. Files that were opened only to find the newest or oldest rows can be missing from the count.
- Times add up the work of parallel workers. They can exceed the run time.
- **Explain** runs the query with its row limit and timeout, but returns only the plan. `EXPLAIN` without `ANALYZE` shows the steps without running them.

Every PostgreSQL client can run `EXPLAIN ANALYZE` too. **Text** shows the original output.

## Changes in the query editor

The query editor also runs `INSERT`, `UPDATE`, `DELETE` and catalog statements such as `CREATE TABLE` or `DROP TABLE`. It shows the statement and asks for confirmation before anything runs.

| Role | Allowed in the editor |
|---|---|
| `reader` | Queries |
| `writer` | Queries, `INSERT`, `UPDATE` and `DELETE` |
| `admin` | All of these and catalog statements |

- Each run accepts one SQL statement in autocommit mode. Use a PostgreSQL client for transactions, session settings and `RETURNING`.
- Changes cannot be cancelled. The server stops waiting after `timeoutMs`, at most 50 seconds.
- API clients call `executeStatement`. Its `commandTag` matches PostgreSQL, for example `UPDATE 3`. The confirmation is part of the console, not the API.
- After an unknown outcome, repeat the same input with the same `requestId` or check `operation`. The change is applied at most once.
- `startQuery` stays read-only and fails with `25006` for a change.

## JSON in tables and results

For `NewTable`, [telemetry.json](../api/examples/telemetry.json) represents the [SQL example](json-sql.md). `ColumnSpec.dataType` accepts `JSON` and `JSONB`. For a derived column, `generatedJson` specifies its source, path and behavior on missing or invalid values. The target column type determines the return type. `InspectTable` returns the stable ID of the source. Generated columns are read-only. Reject unknown sources, cycles, nonscalar targets and expressions outside the supported path subset.

Input parameters and result cells of type `JSON` or `JSONB` carry serialized document text in a GraphQL string. A GraphQL cell with `null` means SQL NULL. The string `"null"` carries the JSON literal null. The string `"\"null\""` carries the JSON string value “null”. This allows the editor to display numbers beyond JavaScript's safe integer range exactly. A tree view must never change the raw view or export by serializing rounded JavaScript values.

## Protection and operations

Restrict local test mode to loopback. External deployment requires authenticated, encrypted access and permission checks for each target resource. `viewer.permissions` guides the UI. The server also checks indirect access through views, query IDs and cursors. Log changes with identity, target and outcome. Keep sensitive parameters and secrets out of status and logs. Limit query depth, field count, result size, concurrent jobs and run time. See [GraphQL security practices](https://graphql.org/learn/security/).

The [resolver layer](../src/management/gql.rs) loads the schema via [async-graphql](https://github.com/async-graphql/async-graphql) and runs on Axum. [Live tests](../api/live.mjs) compare server introspection with the checked-in contract. The [existing Edge API](https://github.com/vogler75/monster-mq-edge/blob/main/internal/graphql/schema/schema.graphqls) is a reference for dashboard integration. MonsterDB has a separate database contract.

## Acceptance

In `mdb/api`, run `npm ci --ignore-scripts` and `npm test` to verify the schema, operations, variables and sample responses. The [server and browser suites](testing.md) exercise resolver business rules across running nodes. Their acceptance criteria follow.

- Contact a follower and create a table through the leader. Reuse the same request ID after a lost response. Exactly one table should exist.
- Keep local monitoring available during an election. Prevent acknowledged changes without quorum.
- Reject stale settings, an invalid tag key and another user's job ID. Activate a valid local value on its target node alone.
- Retrieve two pages from one snapshot while new data arrives. Check for duplicate rows. Test cancellation, expiration, result limits and failure of the executing node separately.
- Exercise both paths to a chart with the [reference dataset](testing.md). The editor, SQL driver and Grafana must return the same values for equal time bounds and grouping.
