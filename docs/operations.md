# Operating MonsterDB

[Quick start](../README.md) · [Compatibility](compatibility.md) · [Cluster lab](../tests/cluster/README.md) · [Storage model](architecture.md#5-parquet-compression-and-recovery)

## Deployment choices

[Compare clustering, active/passive and active/active](replication-modes.md) before choosing a profile. The profile determines who can accept writes, which copies have to be durable and how to recover from an outage.

| Profile | Listeners and credentials | Replication |
|---|---|---|
| `standalone` | Loopback by default, optional [LAN password logins](configuration.md#password-logins-without-tls). Created by `monsterdb init`. | One voter and one copy |
| `secure-standalone` | TLS, configured accounts and a private peer identity | One voter and one copy |
| [`local-pair`](redundancy.md) | Loopback by default, optional [LAN data grants](configuration.md#two-node-test-pairs) | One active and one passive |
| [`secure-pair`](redundancy.md) | TLS, accounts and peer fingerprints | One active and one passive |
| [`local-active-active`](active-active.md) | Loopback by default, optional [LAN data grants](configuration.md#two-node-test-pairs) | Two independent writers |
| [`secure-active-active`](active-active.md) | TLS, accounts and peer fingerprints | Two independent writers |
| `local-test` | Loopback, no credentials. Created by the cluster launcher. | Three voters in the standard lab |
| `lan-read-test` | Test cluster with an explicit [anonymous reader](configuration.md#passwordless-lan-reads) | 3 to 31 initial voters |
| `secure` | TLS, configured accounts and mutually authenticated Raft RPC | 3 to 31 initial voters |

With three voters a successful commit is durable on at least two distinct nodes. One can retain a command in the replicated log while the other has already written a Parquet checkpoint. Place the nodes on independent hosts with separate storage and failure domains. Keep a separate backup. A shared physical disk, OS failure or power loss can bring down an entire local lab.

The local profiles give local callers administrator access. Use them only on a trusted development computer. Keep management and Raft listeners private even when using TLS. Restrict network reachability of each peer port to the configured members. Give a service account exclusive control of its data directory and private keys.

## First start and restart

The commands below assume `monsterdb` is on the executable search path. On Windows, `.\target\release\monsterdb.exe` works from the source directory. Use `.\monsterdb.exe` from the extracted Windows bundle.

```powershell
monsterdb init --dir lab-one --database lab --base-port 8086
monsterdb validate --config lab-one/node.yaml
monsterdb serve --config lab-one/node.yaml --bootstrap
```

`init` creates a fresh directory, a random cluster ID and a standalone `node.yaml`. It leaves storage initialization to `serve`. Use an existing parent directory and a base port between 1 and 65532. The four ports, in order, carry time-series HTTP, PostgreSQL, Raft and management. The data path and TLS files resolve relative to the configuration file. Keep the node ID, cluster ID, database name and replication mode stable across restarts.

After the first successful startup stop the process with Ctrl+C. Unix builds also handle SIGTERM. Restart with the same configuration.

Each start immediately logs the version to standard output, then every startup step. While Parquet files are loaded, a progress message appears about every five seconds. The last startup message gives the total time. By default every referenced file is checksummed on up to eight threads, so this grows with the stored data. [Startup verification](#startup-verification) can move the checksums to the background.

```powershell
monsterdb serve --config lab-one/node.yaml
```

For a **fresh three-voter cluster**, prepare a distinct directory and configuration on each host. Start nodes 2 and 3 first without `--bootstrap`. Start only node 1 with `--bootstrap` once. Raft initializes the shared voter set. Install the service command without this flag for every normal startup. Never initialize another cluster to fix a failed election. Keep the original data directories and restore the missing quorum or recover a backup to a separate identity.

For two machines follow the [active/passive startup](redundancy.md#start-a-local-pair) or [active/active startup](active-active.md#start-two-fresh-writers). A fresh active/passive pair bootstraps once on node 1. Two fresh active/active writers each bootstrap their own log.

For three development processes on one computer, the [launcher](../tests/cluster/README.md) does the first-start ordering and remembers whether startup has occurred.

```powershell
cargo build --locked --release --manifest-path tests/cluster/Cargo.toml
.\tests\cluster\target\release\mdb-cluster-test.exe init .local\plant 18080
.\tests\cluster\target\release\mdb-cluster-test.exe up .local\plant .\target\release\monsterdb.exe
```

Create the parent `.local` directory first if needed. The management endpoints in this lab are `http://127.0.0.1:18083`, `http://127.0.0.1:18093` and `http://127.0.0.1:18103`. Append `/ui/` for the console. Use any active voter for reads or writes. A follower confirms a current read position through the leader and forwards write commands. There is no client-side write redirection.

## Joined measurements and earlier versions

Version 0.2.0 and earlier cannot open a database in which a [joined measurement](architecture.md#measurements-joined-with-a-lookup-table) was created. Take a [verified backup](#backup-and-restore) before the first one if you may need to go back. Update all nodes of a cluster first.

## Dropping a database

`DROP DATABASE` removes a database with all its tables, measurements and rows. It cannot be undone. Take a [verified backup](#backup-and-restore) first if you may need the data again. Connect to another database as an administrator and use autocommit. Active/active deployments [require stable schemas](active-active.md#write-and-query-contract) and reject this operation.

```sql
DROP DATABASE IF EXISTS staging;
```

- The database you are connected to, the default database from the node configuration and a database with a mounted archive are refused with `55006`.
- Other open connections do not block the drop. Their next statement fails with `3D000`. Line Protocol does not recreate the database.
- In GraphQL use `dropDatabase` with the `catalogRevision` of the database as `expectedRevision` and its name as `confirmName`.

Update all nodes of a cluster before the first use. Version 0.2.0 and earlier cannot read this change from the replication log.

## Upgrading to 0.7

MonsterDB **0.7.0** runs the sessions, queues, retained messages and users of [MonsterMQ and MonsterMQ Edge](monstermq.md) over the PostgreSQL interface.

| Area | New in 0.7.0 |
|---|---|
| Tables | [Defaults, increasing numbers, checks, foreign keys and secondary indexes](compatibility.md#column-rules-and-indexes), and the types `BYTEA`, `TEXT[]` and `BIGINT[]` |
| SQL | `INSERT ... ON CONFLICT`, table changes inside transactions, `to_char`, `convert_from` and binary `COPY ... FROM STDIN` |
| Transactions | After a [concurrent change](compatibility.md#concurrent-changes), MonsterDB runs the statements again instead of failing at once. |
| Time series | [Delete old points by time](compatibility.md#deleting-old-points). |
| Memory | Deleted keys leave the memory, and [a limit for ordinary tables](#memory-for-ordinary-tables), `storage.table_memory_bytes`. |

**You may not be able to go back.** Once you use one of the new features or delete from an ordinary table, an older version cannot open the data any more. In a majority cluster, the first write is enough. Take a [verified backup](#backup-and-restore) before the upgrade.

From 0.6.x, keep your configuration and data directories. Stop all nodes, install [the same version on every node](#one-version-on-all-nodes) and restart without `--bootstrap`. From 0.5.x or earlier, also read the [0.6 notes](#upgrading-to-06) below.

## Upgrading to 0.6.1

MonsterDB **0.6.1** writes fewer and larger Parquet files and makes them easier to browse.

| Area | New in 0.6.1 |
|---|---|
| Storage | A [checkpoint file](#checkpoints-and-small-files) holds up to 1,048,576 rows or about 64 MiB instead of 32,768 rows. Merged time slices wait for the next checkpoint, which avoids many tiny files with many tables. |
| Memory | When the [time-series index](#memory-for-time-series) approaches its limit, the oldest minutes of all tables move first. The current minute stays in memory unless the limit is close. |
| Console | The [list of Parquet files](management.md#parquet-files-per-table) can be paged while data is written. Files with the same time range form one group, and slices have their own source, `slice`. |
| GraphQL | `segmentGroups` returns the grouped files. Clients that filter files by the source `checkpoint` should also accept `slice`. |
| Dashboard | [Host it separately](management.md#host-the-dashboard-separately) with Node.js from a checkout of the repository. |

From 0.6.0, keep your configuration and data directories. Stop all nodes, install [the same version on every node](#one-version-on-all-nodes) and restart without `--bootstrap`. From 0.5.x or earlier, also read the [0.6 notes](#upgrading-to-06) below.

## Upgrading to 0.6

MonsterDB **0.6.0** limits the memory for time series and adds property graphs.

| Area | New in 0.6.0 |
|---|---|
| Memory | [A limit for the time-series index](#memory-for-time-series), `storage.index_memory_bytes`. Late points and short queries across all series are slower in moved data. See the [measurements](benchmarks.md#memory-limit-for-time-series). |
| Graphs | [Temporal property graphs](graphs.md) that connect assets and signals with time series. |
| Startup | [Optional quick verification](#startup-verification) and [progress in the dashboard](#progress-during-startup). |
| SQL | Faster search for the newest rows of rarely written tags, and binary `COPY` results for [DuckDB](duckdb.md). |
| Console | Names and targets of Influx databases. |

From 0.5.x, keep your configuration and data directories. Stop all nodes, install [the same version on every node](#one-version-on-all-nodes) and restart without `--bootstrap`. From 0.4.x or earlier, follow the [0.5 upgrade steps](#upgrading-to-05) below, especially for active/active pairs.

## Upgrading to 0.5.1

MonsterDB **0.5.1** adds a built-in [Model Context Protocol (MCP) server](mcp.md) for AI clients. It is disabled by default. Start with the [read-only example](../examples/mcp.yaml) to explore tables, run SQL, InfluxQL and PromQL, and inspect query plans.

- **Access.** Choose anonymous loopback access, bearer tokens or OAuth. The server [recognizes its own hostname and IP addresses](mcp.md#server-hostnames-and-addresses) when you omit `allowed_hosts`.
- **Writes.** Clients need [explicit write scopes](mcp.md#safely-change-data-or-schema) and `mcp.auto_approve: true`. If you tried a development build, remove `approval_token_hash` and per-grant `preauthorize` before validating the configuration.
- **Query log.** Select [Language → MCP](#query-log) to inspect tool names, arguments, duration and status. Queries appear separately in their own language. Bound values are masked. SQL literals remain visible.

From 0.5.0, keep your data directories and restart without `--bootstrap`. Install [the same version on every node](#one-version-on-all-nodes). From 0.4.x or earlier, follow the [0.5 upgrade steps](#upgrading-to-05) below, especially for active/active pairs.

## Upgrading to 0.5

**Active/active pairs cannot be upgraded in place.** The newest measurement value now always wins, and the review of disputed fields is gone. Version 0.5.0 refuses to open the data of an earlier pair and leaves it unchanged. Resolve open disputes and export a backup with the old version, then [restore it into two fresh writers](active-active.md#upgrade-a-pair-from-040-or-041).

For a standalone server, a majority cluster or an active/passive pair, follow the [steps for 0.4](#keep-a-standalone-server-or-majority-cluster) and install 0.5.0 on every node. Take a [verified backup](#backup-and-restore) first if you may need to go back.

The [upgrade test](testing.md#upgrade-check) passed from 0.4.0 to 0.5.0 on Windows for a standalone database and a three-voter cluster.

| Area | New in 0.5.0 |
|---|---|
| Active/active | [The newest value wins per measurement field](active-active.md#different-values-for-one-measurement), also with required fields. Limits for [clock differences](active-active.md#clock-differences) and [recovery after losing a writer for good](active-active.md#recover-after-losing-a-writer-for-good). GraphQL no longer has the conflict and resolve operations, `conflictCount` and `ownerOnlyReason`. |
| Active/passive | Optional [two-copy writes](redundancy.md#require-two-copies). |
| Clusters | [Leader handover before maintenance](#move-the-leader-before-maintenance), [version checks between nodes](#one-version-on-all-nodes) and snapshot transfers that survive interruptions. |
| SQL | [Views](compatibility.md#views), [`time_bucket`](compatibility.md#time-buckets) and `SUBSTRING` with a pattern. |
| InfluxQL | [Math in `SELECT`](compatibility.md#math-in-select) and configurable database names. |
| Tools | [Export and import tables](export-import.md) of a running server. |
| Console | [Query log](#query-log) for SQL, InfluxQL and PromQL, the run time and [plan of a query](management.md#query-plan). |
| Access | [Password logins without TLS](configuration.md#password-logins-without-tls) for trusted networks. |

## Upgrading to 0.4

MonsterDB **0.4.1** lets both local active-active writers accept anonymous LAN reads and writes scoped to a database and allowed network ranges. Access remains disabled by default. Active/active pairs from 0.4.0 or 0.4.1 need a [backup and restore](active-active.md#upgrade-a-pair-from-040-or-041) for later versions. Upgrade both writers before enabling LAN grants and validate each configuration.

MonsterDB **0.4.0** adds two ways to replicate data between two machines. [Compare the replication modes](replication-modes.md) to choose which sites can keep writing during a network outage.

- **[Active/passive](redundancy.md)** gives one writer a readable standby. Switch roles while synchronized or recover manually after fencing a failed writer. The passive rejects writes and can serve stale reads. The active can acknowledge a single durable copy during an outage unless you [require two](redundancy.md#require-two-copies).
- **[Active/active](active-active.md)** lets both sites write ordinary SQL rows and eligible time series while disconnected. Tables qualify automatically from their schema. After reconnection, the newest row or delete wins per primary key. Complementary measurements merge and the newest value wins per field. One writer owns the catalog.
- **[Dashboard and GraphQL](management.md)** show node activity, replication lag, pending deliveries and skipped older values. Operators can switch the active node and pause or resume active/active delivery. Peer outages and recoveries are logged once per transition.

### Keep a standalone server or majority cluster

The [upgrade test](testing.md#upgrade-check) passed from 0.3.1 to 0.4.0 on Windows for both a standalone database and a three-voter cluster. It checked Parquet data, recent log entries, JSON projections and retry history through two restarts.

1. Stop application writes and make a [verified backup](#backup-and-restore) with the old binary. Keep the existing YAML files and data directories.
2. Stop all nodes. Install the same 0.4.x version on every node and run `monsterdb validate --config node.yaml` against each existing configuration. Use a coordinated restart for a cluster.
3. Start each node with `monsterdb serve --config node.yaml` without `--bootstrap`. Check the version and readiness in the dashboard, verify quorum for a cluster and confirm recent rows and measurements before resuming writes.

### Move existing data to two nodes

Restore the verified backup under a new cluster ID into fresh directories. For active/passive, restore only node 1 and let the empty passive catch up. For active/active, restore the **same archive on both nodes**. Start restored nodes without `--bootstrap`. Wait for `IN_SYNC` or `VERIFIED` before routing clients. Keep the old installation offline to avoid independent writes to the original dataset.

The archives include [pair.yaml](../examples/pair.yaml) and both active/active examples for [writer 1](../examples/active-active-1.yaml) and [writer 2](../examples/active-active-2.yaml). These are loopback examples. Use the [secure profiles](#deployment-choices) on separate hosts.

## Upgrading to 0.3

Version 0.3.0 reads existing 0.2 data files and configurations without changes. Stop all nodes and restart them together with the new executable, following the [steps for 0.2](#upgrading-to-02). Take a [verified backup](#backup-and-restore) first if you may need to go back.

| Area | New in 0.3.0 |
|---|---|
| Console | Dark theme. The query editor also runs [single SQL changes](management.md#changes-in-the-query-editor) after a confirmation. |
| SQL and GraphQL | [`DROP DATABASE`](#dropping-a-database), [measurements joined with a lookup table](architecture.md#measurements-joined-with-a-lookup-table) and the `executeStatement` mutation with the `DATA_WRITE` permission. |
| Line Protocol | Optional passwordless writes from listed LAN clients with `security.anonymous_write_access`. |
| Startup | The log and the console explain a missing `--bootstrap`. |

**Version 0.3.1** additionally merges the [small Parquet files of finished days](#checkpoints-and-small-files). Existing fragments are merged during the first checkpoints after the upgrade. The data format is unchanged from 0.3.0.

## Upgrading to 0.2

Version 0.2.0 reads existing 0.1 data files without migration. Change these clients and settings before the upgrade.

| Area | Change in 0.2.0 |
|---|---|
| Node configuration | JSON files are replaced by [grouped YAML](configuration.md#upgrading-an-existing-node). `security.lan_reader` is now `security.anonymous_read_access` with explicit client networks. |
| GraphQL | `influxViews`, `createInfluxView` and `dropInfluxView` are now `measurements`, `createMeasurement` and `dropMeasurement`. Their types are renamed to match. |
| SQL | `CREATE MEASUREMENT` and `DROP MEASUREMENT` are the preferred names. `CREATE INFLUX VIEW` and `DROP INFLUX VIEW` still work. |

The [upgrade test](../api/upgrade.mjs) covers a stopped standalone node and a stopped three-voter cluster. Use a coordinated restart for this update. Mixed-version rolling upgrades have no compatibility guarantee.

1. Stop application writes and scheduled queries. Take a [verified backup](#backup-and-restore) and keep the original configuration files and credentials in a protected location.
2. Stop all nodes. Extract the new release into a separate directory. Keep the existing data and configuration directories in place. If the original database lives inside the old release folder, keep that folder.
3. [Regroup any old flat configuration](configuration.md#upgrading-an-existing-node) before starting the new version. Check the new executable with `monsterdb --version`. Run `monsterdb validate --config <existing-node.yaml>` on each host. Check the absolute configuration paths and stored node IDs.
4. Start every node with the new executable and its validated YAML configuration. Use `monsterdb serve --config <existing-node.yaml>` without `--bootstrap`. For a launcher lab already using YAML, run the new `mdb-cluster-test.exe up <existing-lab> <new-monsterdb.exe>` with absolute paths.
5. Confirm the elected leader and ready voter count. Compare table counts, recent measurements and stored projections with the pre-upgrade results. Check `SELECT '42'::jsonb ->> 0 AS result` returns the text 42. Resume applications once checks pass.

## Secure deployment

Provision a separate client-facing certificate and private key on each host. Use a dedicated peer trust chain and a distinct peer certificate and key for every node. The peer certificates need client and server usage and the peer IP address in the subject alternative names. Clients should verify the public service address against the public CA. Use the same public service name on the certificates of all backends for TLS passthrough. Use PEM files, with the leaf first in each certificate chain.

Run `monsterdb token` for each service identity. It prints a random token and its lowercase SHA-256 digest. Give the token to the client through a secret store and put only `token_hash` in the node configurations. Do not hash a human password with SHA-256. Use [`monsterdb password`](configuration.md#passwords-of-your-own) if people need to choose their own. For peer fingerprints, take the SHA-256 digest of the DER leaf certificate. For example, take the hex value printed by `openssl x509 -in peer1.pem -noout -fingerprint -sha256`, remove the separators and use lowercase.

The production template shows node 1. Substitute actual addresses, certificates, token digests and fingerprints before validation. The placeholders fail validation deliberately. On nodes 2 and 3 change `cluster.node_id`, the four listener IPs and the public and peer credential paths. Give every node the same ordered voter list, cluster ID, default database, access policy and peer fingerprints. For custom port assignments provide complete `cluster.peers` entries for those IDs. Each entry has `http`, `postgres`, `raft` and `admin` socket addresses. Each initial node's `raft` address must agree with its position in `cluster.voters`.

See the [secure YAML configuration](../examples/production.yaml) and [configuration reference](configuration.md).

`validate` checks local configuration, key loading and local peer identity before the node binds any listeners. Confirm remote reachability and trust by starting the cluster, checking voter progress and testing real client connections. Administrative identities, transport and secrets live in the local configuration. To change them, coordinate the policy across hosts and restart one voter at a time, waiting for quorum and catch-up before proceeding.

### Roles and login

| Role | Access |
|---|---|
| `monitor` | Diagnostics, cluster state and metrics |
| `reader` | Monitoring and read-only queries on granted databases |
| `writer` | Reader access, SQL DML including the query editor, and Line Protocol writes to granted databases, including measurement schema discovery |
| `admin` with a database list | Writer access, catalog changes and query administration within that list |
| `admin` with an empty or omitted list | All databases, node and cluster configuration, membership and backup |

Every non-administrator needs an explicit database list. Use a PostgreSQL account ID as the username and its token as the password over verified TLS. For HTTP use `Authorization: Bearer <token>` or HTTP Basic with the username and token. [Chosen passwords](configuration.md#passwords-of-your-own) need the username. The console keeps the credential in memory. Keep credentials out of URLs and command histories. The secure profile requires distinct node identities and rejects test controls. Production builds omit the fault-injection routes entirely.

## Routing and diagnostics

The probe descriptions below apply to **majority clusters**. For [active/passive](redundancy.md#compatibility-and-monitoring), route writes to the active and allow for stale reads on the passive. In [active/active](replication-modes.md#check-a-running-deployment), each node leads its own log. Both can pass the leader probe even when disconnected. Use the local writer for each site and the catalog owner for administration.

[examples/haproxy.cfg](../examples/haproxy.cfg) is a working TCP passthrough configuration for the default three-node lab. It exposes management on `127.0.0.1:28083`, PostgreSQL on `127.0.0.1:28081` and time-series HTTP on `127.0.0.1:28080`. Use `haproxy -c -f examples/haproxy.cfg` before starting it on the lab host. [HAProxy's configuration manual](https://docs.haproxy.org/3.2/configuration.html) describes health checks and TLS options. For secure nodes, use private backend addresses and configure the checks themselves to use TLS with CA and service-name verification. Use redundant routing infrastructure if the entry point itself must tolerate failure.

| Management path | Use |
|---|---|
| `GET /health/leader` | Empty HTTP 200 after leadership and a quorum read barrier. Other nodes return 503. |
| `GET /health/ready` | Empty HTTP 200 when a voter can obtain a current read position and apply it locally. Otherwise 503. |
| `GET /cluster/status` | Local identity, role, term, leader, membership and log, apply, checkpoint and transfer progress. A fast diagnostics snapshot can be stale during partitions. |
| `POST /graphql` | [Management contract](management.md) with cluster diagnostics, schema, settings, query execution and paging |
| `GET /ui/` | Embedded browser application |
| `POST /graphql` with `transferLeadership` | [Move the leader](#move-the-leader-before-maintenance) before maintenance, by a cluster administrator |
| `POST /cluster/membership` | Explicit membership operations by a cluster administrator |
| `POST /cluster/backup` | Binary backup stream by a cluster administrator |

The two content-free health probes, HTTP `/ping` and console assets are public on their respective listeners. The load balancer checks the management port independently for every backend. An isolated leader fails its quorum check. Existing sessions can be closed during failover. Reconnect using the stable address, re-establish session settings and resolve ambiguous outcomes before retrying. Never transparently replay a SQL transaction after a lost commit response. The [compatibility guide](compatibility.md) describes idempotent request handling.

Use `RUST_LOG=monsterdb=info,openraft=warn` for operational logs, including catalog and settings changes. Explicit filters at `warn` or above can suppress these events. Capture the process output, restrict access to logs and monitor available disk, pending data, log flush latency, progress gaps and quorum. The dashboard reads recent per-process metrics. Export externally for a longer audit history. Use the same binary version on all nodes. [Other versions are refused](#one-version-on-all-nodes). Test upgrades and restores on isolated copies before changing production storage.

### Query log

Each node keeps its last 1,000 statements and MCP tool calls in memory by default. Open **Query log** to filter by language, state or text. The page updates every five seconds and can show any node of the cluster. API clients call `sqlStatements`.

Or read them with SQL from any client:

```sql
SELECT started_at, duration_ms, state, row_count, user_name, sql
FROM monsterdb.query_log
ORDER BY duration_ms DESC LIMIT 20;
```

| Column | Meaning |
| --- | --- |
| `id` | Number of the statement since the start of the node |
| `started_at`, `duration_ms` | Start in UTC and time on the server. For a running statement, the time so far |
| `state` | `running`, `succeeded`, `failed` or `cancelled`. A timeout is `failed` with code `57014`. |
| `row_count` | Rows returned or changed. For PromQL over HTTP, the number of samples |
| `sql`, `language`, `parameter_count` | The first 4,096 bytes of the text, its language (`sql`, `influxql`, `promql` or `mcp`), and the number of parameters or top-level tool arguments. Longer entries end in an ellipsis and may contain incomplete JSON. |
| `user_name`, `database_name`, `application_name`, `client_address` | Who sent the statement. For InfluxQL and PromQL over HTTP, the application is the `User-Agent`. The address is unknown for the console, GraphQL and TLS connections over HTTP. |
| `source` | `postgres`, `http` for the InfluxDB and Prometheus endpoints, `api` for the console and GraphQL, or `mcp` for tool calls and statements they execute |
| `in_transaction` | Whether the statement ran inside an open transaction |
| `error_code`, `error_message` | Code and message of a failed statement |

Select **Language → MCP** to see tool calls, including catalog requests, previews and page fetches. Click a row to inspect the JSON arguments. The tool name is also in `application_name`. A tool that runs a query creates a separate entry for the statement in its own language. Both entries have `source = 'mcp'`. Tool duration and state describe the call itself. A query returned as a running job can finish later.

```sql
SELECT started_at, application_name AS tool, sql AS call_json, state, duration_ms
FROM monsterdb.query_log
WHERE language = 'mcp'
ORDER BY id DESC LIMIT 20;
```

- **MCP visibility.** Calls without a database, such as `get_status`, appear to unrestricted administrators. The log masks bound parameter values and error messages. It retains SQL literals and other tool arguments. Invalid argument sets are omitted.
- **Size.** Set [`query_log.entries`](configuration.md#query-log) from 0 to 10,000. 0 turns the log off.
- **Access.** Administrators see all statements in their databases. Other accounts see only their own. A console opened from the network without signing in is an anonymous reader and shows only the queries of that browser's computer. Sign in as an administrator to see everything. Constants in the text of a statement are visible, so use parameters for sensitive values.
- **Own entries.** Reading `monsterdb.query_log` is a statement too and appears in the log. The console page and `sqlStatements` do not add entries.
- **Scope.** The log is local to the node that ran the statement and is empty after a restart. Line Protocol writes and Prometheus lookups of series and labels are not included. A dashboard that refreshes often can fill the log quickly, so raise `query_log.entries` if needed.
- **Prepared statements.** Each execution is one entry. Its duration excludes the earlier planning. A statement that fails during planning is logged too.

### Configuration limits

The following settings in `node.yaml` require a restart. Place them under `storage`. Write numbers without quotes.

Set the optional path `export_dir` in the same section to choose where [time-range exports](management.md#export-a-time-range) go. It defaults to `exports` inside `data_dir`.

| Field | Default | Effect |
|---|---:|---|
| `checkpoint_interval` | 2,048 | Log entries per automatic Raft snapshot trigger |
| `retained_logs` | 512 | Target number of historical entries retained after a snapshot. Raft controls actual purging. |
| `checkpoint_seconds` | 30 | Periodic checkpoint trigger for pending data, from 1 to 86,400 seconds |
| `snapshot_bytes_per_second` | 33,554,432 | Shared outgoing file transfer budget per node, from 256 KiB/s to 1 GiB/s |
| `scrub_seconds` | 86,400 | Target time for a sweep of published files, from 1 second to 7 days, averaging at most 32 MiB/s of file reads |
| `startup_verification` | `full` | Checks of the Parquet files [before the node becomes ready](#startup-verification), `full` or `quick` |
| `index_memory_bytes` | 1,073,741,824 | [Memory for the key index](#memory-for-time-series) of time series, from 1 MiB to 1 TiB |
| `table_memory_bytes` | 0 | [Memory for ordinary tables](#memory-for-ordinary-tables), up to 1 TiB. 0 means no limit. |

The configuration editor uses optimistic revisions. Reload after a conflict. The four live settings are validated and replicated before activation.

| Scope | Key | Default | Range |
|---|---|---:|---|
| Cluster | `QUERY_TIMEOUT_MS` | 30,000 | 100 to 300,000 |
| Cluster | `MAX_QUERY_ROWS` | 100,000 | 1 to 250,000 |
| Node | `FLUSH_BATCH_BYTES` | 16 MiB | 64 KiB to 128 MiB |
| Node | `COMPACTION_WORKERS` | 1 | 1 to 8 |

### Startup verification

`storage.startup_verification` selects what a node checks before it becomes ready. It applies to every replication mode and to this node only.

| Value | Before the node is ready | Afterwards |
|---|---|---|
| `full` | Size and SHA-256 of every file | Regular sweep within `scrub_seconds` |
| `quick` | Every file exists and has the expected size | A first sweep starts immediately and verifies all checksums at up to 32 MiB/s, then the regular sweep |

Both values build the key index of recent rows from the files before the node is ready, so `quick` saves only the time for the checksums. The small files with retry records and undelivered active-active changes are always verified in full.

**Queries can return wrong data with `quick`** if a file was damaged without changing its size, until the first sweep reaches that file. The sweep then stops the node, as it does at any other time. At 32 MiB/s it takes about 11 minutes for 21 GB. A restart begins again, so let the first sweep finish. Keep `full` if a wrong result is worse than a longer start, in particular on a standalone node without a replica.

- The log says at startup whether files were verified or only checked for size, and reports the start and the end of the first sweep.
- Merging files and building a tag index verify the source files first, so damaged values never receive a new valid checksum.
- Snapshot installation and backup verification always check full checksums. A backup exported before the first sweep has finished can contain a damaged file, which `monsterdb verify --backup` detects.

The messages about loading, verification and leftover files use the log target `monsterdb::storage`. The filter `RUST_LOG=monsterdb=info` includes them.

### Progress during startup

The dashboard at `/ui/` is available as soon as the server process runs. While the node opens its data, it shows the current step, the elapsed time and, for the Parquet files, a progress bar with the number and size of files. It opens the overview by itself when the database is ready. A dashboard that was already open shows the progress in its notice bar.

- Until then, all other paths on the management port return HTTP 503 with code `57P03`, including `/health/ready` and `/graphql`. The other ports accept connections but answer only once the node is ready.
- `GET /ui/startup.json` returns the same progress for scripts, and 404 once the node is ready.
- With TLS, or without access from the network, only the step, the percentage and the elapsed time are visible. The number and size of files stay hidden, because nobody has signed in yet.
- If the server stops during startup, for example because of a damaged file, the dashboard says that it does not answer. The log contains the reason.

### Checkpoints and small files

[Parquet files and merging](parquet-files.md) gives an overview of all kinds of files with an example.

A checkpoint writes at least one Parquet file for every changed table and UTC day. A file ends at 1,048,576 rows or about 64 MiB. Frequent checkpoints with slow sensors therefore create files with only a few rows. MonsterDB merges them in two steps.

- **Current data:** a checkpoint that adds data to a day can rewrite its files into as few as possible. It does so when there are too many files for the amount of data, but at least six, or when more than a third of the rows are old versions. Small tables keep up to six files with old versions.
- **Finished days:** a checkpoint merges a past UTC day of a time series when its files have not changed for an hour. Each checkpoint limits this work to about one million rows or 256 days across all tables, so a backlog takes several checkpoints. The result is one file, or several full ones for a day above 1,048,576 rows or 64 MiB. A large day keeps up to four small files with late points, because a complete rewrite costs more than these files. Days that were [moved out of the key index](#memory-for-time-series) become one slice instead. A table can also [share files between the days of a month](parquet-files.md#daily-or-monthly-files).

**Many tables** share each checkpoint, so every table gets only its part of the rows. A checkpoint starts after `FLUSH_BATCH_BYTES` of new data, `checkpoint_seconds` or `checkpoint_interval` log entries, whichever comes first. Moving rows [out of the key index](#memory-for-time-series) also starts one. A low `index_memory_bytes` therefore creates smaller files.

Checkpoints need pending writes. An idle node merges finished days after the next write. Raise both `checkpoint_seconds` and `checkpoint_interval` to write fewer files and rewrite the current day less often. Acknowledged writes remain in the synchronized Raft log until then. A restart replays more entries.

**In a cluster** each node merges its own files at its own time. Merging keeps every key, version and deletion marker and adds nothing to the Raft log. File names, counts and sizes can differ between nodes while the logical contents are equal. A node that has fallen too far behind installs the files of the leader.

### Combine files manually

Background merges leave small files behind when a day is large, when it changed recently or when history arrived in many [bulk uploads](bulk-import.md). A cluster administrator can combine the files of one table on one node. Open the table under **Databases**, expand **Parquet files**. **Merge now** lists the kinds of files in the open period, how many there are and how many remain after merging. Choose **Merge…** beside one of them.

| Kind | Files | Result |
|---|---|---|
| **Checkpoint files** (`MERGE_CHECKPOINTS`) | Two or more checkpoint files of a past UTC day, or of an ordinary table | One Parquet file per day or table. It keeps every stored key, version and deletion marker. |
| **Slices** (`MERGE_SLICES`) | The [slices](#memory-for-time-series) of a past UTC day, together with its checkpoint files | One slice per day, in several files only above 2,097,152 rows or 256 MiB each. Its rows leave the key index. |
| **Bulk uploads** (`MERGE_BULK`) | Neighbouring bulk uploads | One Parquet file for up to 128 MiB and 1,024 uploads, with the columns of the table. It can be combined again with later uploads. |

For a time series, the period opened in the file list also limits the work to that UTC year, month or day. An ordinary table has no periods and is always combined as a whole. The list only reads metadata and changes nothing. It also names the files that stay as they are and why. The confirmation shows the data to read and the free space needed. The current day, days that are already one slice, and checkpoint files above 1,048,576 rows or 64 MiB together are left alone. A day above this limit counts as already combined once it has as few files as possible. A file that crosses the start or end of the open period is left out, so open the month instead of a single day for uploads that cross midnight. With the API, a preview is valid for ten minutes and for the node that created it.

- **Queries and writes continue.** The job works on a fixed state beside them. New data is never blocked, also not for the day being combined. A late value takes precedence over the combined file. If its source files were merged, deleted or replaced in the meantime, a group stays as it is and is counted as changed.
- **Progress** appears below the list and continues after a reload of the page. The overview shows the node as **Compacting Parquet files**. Any node of a majority cluster can show or cancel the job.
- **Limits.** One job runs at a time on each node, with up to 8 GiB and 256 groups. Start another merge for the rest. It needs room for the new files while the old ones exist, plus 256 MiB in reserve.
- **Cancel** stops after the current step. Files that a checkpoint already uses stay combined. After a restart the job is gone, unfinished files are removed and finished ones stay in use.
- **Old files** are deleted after the checkpoint and their last reader. A long query, backup or transfer can delay this. The job reports how many are left.

In a cluster, repeat the job on each node that needs it. Replicas keep their own file layout with equal contents. Do not combine files as routine maintenance, because finished days already merge on their own.

**Choose the size and period of merged uploads.** A file takes neighbouring uploads up to 64, 128, 256 or 512 MiB. This counts the uploads as they were stored, and the new file is usually smaller. **One per day**, **one per month** (the default in the console) or **one per year** also starts a new file with each UTC period, and a period above the size becomes several files. An upload stays whole and belongs to the period in which it begins. The list shows how many files result. 128 MiB suits most tables. Larger files save more files, but a query has to read more metadata from each one. Merged files can become larger later but are never split again.

Merging uses up to four processor cores and at most a quarter of them, so that queries and writes keep the rest.

**Merged uploads keep their identity.** The table still records the checksum, time range and row count of every upload. A repeated upload affects zero rows, its time range stays closed, and the gaps between uploads stay open. Small uploads are sorted together by tags and time. Larger ones keep their own row groups, so a query for a short period still reads only a part of the file. The node reads each new file back and compares all rows before it replaces the uploads. The uploaded files themselves are then deleted, so keep the source files if you need their exact bytes.

**There is no way back to an older version once a node has merged uploads.** It refuses the data directory, and backups with merged uploads. Take a [verified backup](#backup-and-restore) before the first merge. Merged checkpoint files have no such restriction.

### Memory for time series

Each node keeps an index of recent time-series points in memory. `storage.index_memory_bytes` limits its size for all databases together. Before the index reaches the limit, the node moves the oldest minutes of all tables into **time slices**, which are Parquet files that queries search without the index. The current minute stays in the index unless the limit is close. All points stay available, and late points, corrections and deletes still work for any time.

- **Choose the limit** with about 250 bytes per point, plus the length of long tags. The default of 1 GiB holds about four million points, which is seven minutes at 10,000 points per second. The process needs more memory than this for queries, checkpoints and pending writes.
- **A higher limit** keeps more recent data in the index. Queries for one series in a slice read a few pages, similar to indexed rows in a file. Late points in a slice cost a lookup in its files, so they are slower.
- **Slices are combined in the background**, in the end to one slice for a finished UTC day. If one slice already has more than 90% of the rows, smaller ones and remaining checkpoint files join it once the day has not changed for 24 hours. Days with more than 4,194,304 rows keep them until you [merge them yourself](#combine-files-manually). Expect each point to be written several times in total. Combined slices replace the old ones at the next checkpoint, so both need disk space until then. If they take more than about 1 GiB, a checkpoint follows immediately.
- **When writes are faster than the disk**, the node first delays them. If the index exceeds its limit by a quarter, writes fail with `53300` or HTTP 503 and can be repeated.
- **Only time series count.** Ordinary tables and the series history of bulk imports are not part of this limit.

The `indexBytes` and `indexLimitBytes` metrics show the current size and the limit. The dashboard shows the size as **Time series index**. The limit applies to one node and is not replicated. Nodes of a cluster can use different values and still hold the same data.

Lowering the limit takes effect at the next start, which then moves the oldest rows before the node is ready. The first start after an upgrade does the same if the existing points exceed the limit. It handles one day at a time and needs memory for the largest one.

**There is no way back to an older version once a node has slices.** It refuses the data directory and backups with slices instead of returning incomplete results. Export a backup before the upgrade.

### Memory for ordinary tables

**After the first `DELETE` from an ordinary table, versions up to 0.6.1 cannot open the data any more**, because the node then stores when it may forget deleted keys. The same applies to the new [column types, rules and indexes](compatibility.md#column-rules-and-indexes) and to [deletion by time](compatibility.md#deleting-old-points). Take a [verified backup](#backup-and-restore) before the upgrade.

Every key of an ordinary table stays in memory, together with the values of its indexes. Expect about 250 bytes per row and roughly the same again for each index. Use a time series for data that grows without an end.

- **Deleted keys** stay in memory for 10 to 20 minutes, so that older transactions still notice the deletion. The next checkpoint that merges the table then removes them.
- **`storage.table_memory_bytes`** limits the total of all ordinary tables. Beyond it, new rows fail with `53200`, while updates and deletes still work. In a majority cluster, the leader applies its own value to the writes of all clients. Set the same value on every node.
- **`tableKeyBytes` and `tableKeyLimitBytes`** in the metrics show the current size and the limit.

## One version on all nodes

Nodes name their MonsterDB version in every internal request and answer, and refuse a peer with another version. A mixed cluster could otherwise interpret the same log entry differently. This applies to majority clusters and to both two-node modes. Releases before this check do not name a version. They are refused as `unknown`.

- The log contains one error with both versions, and a message once the versions match again.
- `/cluster/status` lists refused peers with their version in `incompatible_peers`. GraphQL and the console show the node as `INCOMPATIBLE`.
- A refused node keeps its data. Install the matching version, start it without `--bootstrap` and it catches up.

Upgrade with a coordinated restart as described [above](#keep-a-standalone-server-or-majority-cluster). Replacing the version on one node at a time leaves that node outside the cluster. A cluster of three stops accepting writes once two versions split it without a majority.

## Move the leader before maintenance

Move the leadership away before stopping the leader of a majority cluster. Clients then see a short pause instead of an election after a failure. Open **Overview → Move leadership** in the console or send this mutation to any voter as a cluster administrator.

```graphql
mutation {
  transferLeadership(input: { clusterId: "plant-a", expectedLeaderId: "1", targetNodeId: "2" }) {
    leaderId
    term
  }
}
```

1. The leader waits until the selected voter has caught up. Then it holds new writes, transfers the last entries and hands over. Waiting writes continue on the new leader.
2. Check `leaderId` in the answer. Then stop the old leader and do the maintenance.
3. Start it without `--bootstrap` and wait until it is ready before you continue with the next node.

Acknowledged writes are never lost. Statements normally just wait. Open transactions can fail and have to be retried. If the selected voter fails, the remaining nodes elect a leader as usual. After an unclear answer check `cluster.leaderId`. A repeated request succeeds once the selected node leads.

## Return or replace a member

This procedure applies to **majority clusters**. For two nodes follow [active/passive recovery](redundancy.md#switch-and-recover) or [active/active recovery](active-active.md#backup-and-recovery). A returning active/active writer may hold the only copy of changes made offline.

Restart a healthy, previously active member with its original directory. It catches up through log replication or a snapshot and subsequent replay. A snapshot pins the manifest and files at a specific index. Transfers validate file length and SHA-256, reuse already verified files and protect active readers. Verification can take as long as it needs while files are being completed. A retry continues with the files that were already checked. Local compaction can produce different files on different members. Compare logical contents at a common index.

If the process reports a damaged segment, a damaged log, a missing metadata store or an identity error, remove it from traffic and preserve its directory. Do not copy live Raft metadata between nodes or edit the data files. Verify the majority's state before replacing a member. With fewer than a majority of healthy original voters, prioritize recovering the original disks. Restore a verified external backup to a separate cluster if necessary.

For example, to replace failed voter 3 with node 4 in a three-voter cluster, take these steps.

1. Provision node 4 with an unused ID, unique certificate, fresh empty directory, the original `cluster.voters` list, matching default database, account order, server version and cluster ID. Add its complete listener map under `cluster.peers[4]` and its fingerprint to the configurations in advance. Use the same map on all nodes. Plan spare identities before losing a voter so updating the trust configuration does not interrupt the surviving majority.
2. Start node 4 **without** `--bootstrap`. Connect to the management port of an active voter with an unrestricted admin token. Read `/cluster/status` for the current voter set. Always use that exact set as `expected_voters`. Do not edit the initial voter list on disk to simulate a membership change.
3. Submit the following JSON to `POST /cluster/membership` with `Content-Type: application/json`. Replace `plant-a` with the actual cluster ID.

```json
{"cluster_id":"plant-a","action":"learn","node_id":4,"expected_voters":[1,2,3]}
```

4. The learner cannot vote or serve current data. Wait for catch-up. Send the next request and record the comparison index and fingerprint. Verification compares immutable snapshots while new writes continue.

```json
{"cluster_id":"plant-a","action":"verify","node_id":4,"expected_voters":[1,2,3]}
```

5. Promote the learner and retire the failed voter together. The server verifies again at promotion. The removed voter must be a non-leader. Check for the new voters `[1,2,4]` and test a write and a current read before decommissioning the old machine. Update the load balancer's backend addresses.

```json
{"cluster_id":"plant-a","action":"promote","node_id":4,"replace_id":3,"expected_voters":[1,2,3]}
```

Omitting `replace_id` expands the voter set. A fourth voter increases the normal commit majority to three. Use `remove` on an existing non-leader voter only when at least three voters will remain. A stale voter set fails the precondition. After a timeout, check current membership before resubmitting. A member must never be replaced by two processes using the same node ID.

To cancel admission of an unpromoted learner, pass its node ID to `remove` with the original voter set. This works even if the learner is offline. For example, to cancel admission of node 4 before the promotion in step 5, use the same authenticated endpoint with this body. Substitute the current cluster ID.

```json
{"cluster_id":"example","action":"remove","node_id":4,"expected_voters":[1,2,3]}
```

## Backup and restore

Back up [external Parquet files](external-parquet.md#back-up-replace-or-remove) separately. A database backup contains their definitions and file identities. The verification report lists their relative paths under `externalFiles`.

Back up a healthy, current voter in a majority cluster or the active node in an active/passive pair. For [active/active](active-active.md#backup-and-recovery), wait for both writers to be connected, both queues to drain and the common state to be verified before exporting.

The exporter pins one checkpoint and streams a checksummed manifest and every referenced Parquet file. It includes catalog state, row versions, tombstones, projections, views and cluster settings. It excludes client credentials, votes, source membership, retry receipts and node-specific overrides. Protect the backup as sensitive data. It is an unencrypted snapshot. Store protected copies outside the cluster and record the verified index, origin and creation time.

This example targets the standalone quick start. Choose a new output file. For TLS use the verified HTTPS endpoint and a cluster admin token supplied in a request header.

```powershell
$backup = "lab-$([guid]::NewGuid()).mdbpack"
Invoke-WebRequest -Method Post -Uri 'http://127.0.0.1:8089/cluster/backup' -OutFile $backup
monsterdb verify --backup $backup
```

Keep the backup only after the verifier has checked the stream, catalog and files. A transport failure can leave a partial archive. Restore into an **unused** data directory under a **different** cluster ID with the original default database name. These commands create an isolated standalone recovery lab on the same host.

```powershell
monsterdb init --dir recovered-lab --database lab --base-port 9086
monsterdb restore --config recovered-lab/node.yaml --backup $backup
monsterdb serve --config recovered-lab/node.yaml
```

The restore command creates an initialized snapshot. **All restored nodes start without `--bootstrap`.** Prepare separate configurations under a new cluster ID and follow the [restore rules for the destination mode](replication-modes.md#start-or-restore-the-right-topology).

- **Majority cluster or active/passive.** Restore only node 1. Start the remaining members with empty storage and allow them to catch up from node 1.
- **Active/active.** Restore the same verified archive into each new writer's separate data directory. Start both and wait for `VERIFIED`. Follow the [active/active backup requirements](active-active.md#backup-and-recovery) when exporting from two writers.

Keep clients off the recovered deployment until verification succeeds. Compare the recovered catalog and application totals to the backup's recorded point. Recreate any node-scoped overrides and account policy. Never reuse old retry responses as evidence of writes on the restored deployment.

## Failure boundaries

A standalone installation has no redundancy. A checkpoint or replica cannot recover intentional deletions on its own. Online checks revalidate changed files before reads and independently sweep files for damage with unchanged timestamps. Detection stops the affected process. The sweep interval is a target, so detection of silent media damage can be delayed. No online repair overwrites a damaged directory. Monitor failures, perform controlled member replacement, and regularly exercise restores.

The local suite covers process termination and injected I/O failures. It does not certify power-loss behavior on a specific filesystem, controller, hypervisor or operating system. Validate storage flush guarantees and separate-host failure recovery with the production equipment.
