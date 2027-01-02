# Testing MonsterDB

[Requirements](../README.md) · [Architecture](architecture.md) · [Local startup](../tests/cluster/README.md)

Verify that external clients see the same results while data moves from memory into Parquet and cluster leadership changes. A successful election alone cannot demonstrate data retention.

| Test layer | Coverage |
|---|---|
| Standalone tests | Rust unit tests for configuration, node identity, elections, progress, time windows and response formats. `init` creates three independent node directories. |
| Client tests | `check` and `check --prometheus` run the queries and failure scenarios below against the server. |
| Additional acceptance tests | Targeted storage failures, delayed synchronization, network partitions, concurrent changes, real Grafana dashboards and performance measurements. |

## Run the suites

The [active-active acceptance matrix](../plans/active-active.md#reproducible-tests) covers independent writers, outage replay and live reconciliation. The local server suite uses temporary data. The separate full SCADA trial is opt-in.

To test passwordless LAN grants with a default build, run `node api/active-lan.mjs <private-IPv4-of-this-host>` on a trusted network. The test starts two disposable writers with wildcard HTTP listeners on temporary ports, grants only the supplied address access to `lab`, checks that another database is denied, and verifies writes made during a split on both sides.

To test [password logins without TLS](configuration.md#password-logins-without-tls), run `node api/password-access.mjs <private-IPv4-of-this-host>` in the same way. It checks roles, rejected credentials, routes reserved for loopback and the combination with anonymous grants.

Start in `mdb`. Use an up-to-date Rust toolchain, Node.js 24 and npm. On Windows the MSVC Rust toolchain, Visual Studio C++ Build Tools, CMake and NASM support the native dependencies. The release executable serves the web console without Node.js. Install OpenSSL 3 on the test machine for the disposable TLS certificates. No customer data or existing server is required.

```powershell
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo test --locked --manifest-path tests/cluster/Cargo.toml
npm ci --prefix api --ignore-scripts
npm --prefix api run format:check
npm --prefix api test
cargo build --locked --features test-controls
npm --prefix api run test:server
```

The `test-controls` feature compiles the fault injection and scan instrumentation. A lab must separately enable the controls in a loopback-only configuration. Omit this feature from deployable builds. The integration harness resolves the absolute path in `MONSTERDB_BIN`, or defaults to `target/debug/monsterdb` with the platform suffix. Use `node api/suite.mjs all` from `mdb` with the additional tools below to run all integration suites sequentially.

| Command from the repository root | Scope |
|---|---|
| `node api/live.mjs` | Real GraphQL operations and WebSocket updates, SQL and time-series interfaces, transactions and failure cases |
| `node api/data.mjs` | Types, document edge cases and projections, client protocol behavior, Influx mapping, sparse updates, scan parity |
| `node api/recovery.mjs` | Durability gates, partition, crash points, corruption, checkpoint and snapshot restart |
| `node api/external.mjs` | [External tables](external-parquet.md) with local and shared files, three nodes, both pair modes, offline restore and a simulated stalled mount. The path test creates a temporary directory link inside the lab. |
| `node api/external-types.mjs --duckdb` | Check type conversion and row group pruning against PyArrow and DuckDB files. Set `MDB_PYTHON` for Python with PyArrow and `MDB_DUCKDB` for the DuckDB CLI, or omit `--duckdb` for PyArrow only. |
| `node api/slices.mjs` | Compare SQL, InfluxQL and PromQL on indexed and sliced data, including restart, restore, snapshot installation, active/passive and active/active. Inject a storage-full error while writing a slice and stop at individual files, a merge and both sides of the manifest switch. |
| `node api/compact.mjs` | [Combine files manually](operations.md#combine-files-manually) during queries and writes, with cancellation, crash points, restart, backup and a snapshot from a node with merged uploads. Pass `node`, `cluster`, `pair`, `slices` or `months` to run one part. |
| `node api/membership.mjs` | Abort an offline learner, verify a new replica, promote it and replace a failed member |
| `node api/cluster-faults.mjs` | Leader handover under write load, a slow snapshot installation with an interruption, refused versions and custom election timing |
| `node api/backup.mjs` | Backup inspection, integrity failures and isolated recovery |
| `node api/secure.mjs` | HTTPS, PostgreSQL TLS, identities, access by database, peer certificate checks |
| `node api/consistency.mjs` | Independent seeded model of transfers, write conflicts, sparse point merges, rollback, compaction and leader failures |
| `node api/transfer.mjs` | Table export and import through cluster followers and both active/active writers |
| `node api/receipts.mjs` | Retry history across disk spill, membership change, restart and restore |
| `node api/clients.mjs` | PostgreSQL drivers and desktop metadata probes |
| `node api/ui.mjs` | Browser flows and screenshots for large and narrow viewports |
| `node api/database-ui.mjs` | The database selector, links, Back and queries across databases in the dashboard. Included in `ui.mjs`. |
| `node api/compact-ui.mjs` | Preview, run, observe and cancel combining files in the dashboard, and watch automatic merging. Included in `ui.mjs`. |
| `node api/dashboard-check.mjs` | [Separately hosted console](management.md#host-the-dashboard-separately) with a query, a file download and rejected origins |
| `node api/startup.mjs` | Startup progress in the dashboard. `MDB_SLOW_START_MS` delays each loaded file in a test-controls build. |
| `node api/reference.mjs` | PostgreSQL, InfluxDB, Prometheus and Grafana references |
| `node api/documents.mjs` | Compare 2,000 generated JSONB pairs with PostgreSQL 17 on the leader, a follower after checkpoint and after a full restart |
| `node api/parquet.mjs` | Use [PyArrow](../tests/clients/parquet_check.py) to read the stopped replicas independently and verify compression, document metadata, large integers, UTC nanoseconds and exact decimals |
| `node api/gateway.mjs` | HAProxy routing through an election and a network partition |

`python scripts/test_import_events.py` imports synthetic SCADA exports into a shared table on a disposable debug server and queries them through InfluxQL.

Each lab creates unique directories and ports, stops its own processes and preserves failed lab directories for diagnosis. `KEEP_MONSTERDB_LAB=1` also keeps successful labs. Treat saved lab files as private because they can contain disposable keys. For a longer repeatable run set `MDB_SEED=42` and `MDB_ROUNDS=300` before invoking `node api/consistency.mjs`.

## Property graphs

The [graph validation guide](graph-validation.md) lists the SQL/PGQ, managed editing, transport, browser, failure and performance cases. Run `npm --prefix api run test:graphs` against the instrumented build. It creates private loopback labs only. `node api/ui.mjs` also runs the two-tree browser journey after the regular console cases. OpenSSL creates a temporary CA for the reader login test.

To explore the [demo](graphs.md#try-the-two-trees) interactively, run `npm --prefix api run demo:graphs`. To compare to an isolated SCADA restore, use `npm --prefix api run test:graphs:scada -- --disposable-restore PATH NEW_CLUSTER_ID` as described in the [SCADA instructions](graph-validation.md#opt-in-scada-run). This opt-in test changes only its disposable database.

## MCP server

Install the JavaScript test dependencies with `npm ci --prefix api`. Use Node 22.22 or 24 and put OpenSSL on PATH for the temporary identity provider. The [MCP client tests](../api/mcp.mjs) use the official JavaScript SDK against real Rust server processes. Its transitive dependencies, including `@hono/node-server`, are pinned in [api/package-lock.json](../api/package-lock.json) for testing. The database executable runs independently of npm. The tests pick free loopback ports and generate temporary credentials.

```sh
cargo build --locked
npm --prefix api run test:mcp
cargo build --locked --features test-controls
npm --prefix api run test:mcp-strict
cargo build --locked
```

The first suite checks access control, direct SQL and HTTP results, help examples, 243-table view composition, OAuth with PKCE and all replication modes. The strict test pauses the second node's durable flush, disconnects a client during a submitted change, resolves the receipt and expires jobs and plans. Use a normal build for the [release checks](#release-and-benchmark-checks). Package verification also runs the help and composition fixture against the extracted binary.

### Try OAuth with a real AI client

The [test login server](../api/mcp-login.mjs) keeps running so that you can connect a client by hand. It accepts **any user name and password** and listens on loopback only. Use it with a test node on the same machine and never with real data.

1. Start the login server. It needs OpenSSL on PATH for its test certificates, which it keeps for up to 30 days in `.local/mcp-login`. It prints an `mcp` block for the node.

```sh
npm --prefix api run demo:mcp-oauth
```

2. In a second terminal, create a test node, add the printed block to `.local/lab-oauth/node.yaml` and start the node.

```sh
monsterdb init --dir .local/lab-oauth --database lab --base-port 18180
monsterdb serve --config .local/lab-oauth/node.yaml --bootstrap
```

3. Connect the client to `https://127.0.0.1:18184/mcp`. It must trust `.local/mcp-login/ca.crt`. Claude Code reads the absolute path of this file from the environment variable `NODE_EXTRA_CA_CERTS`, which must be set each time it starts.

```sh
claude mcp add --transport http monsterdb-test https://127.0.0.1:18184/mcp
claude mcp login monsterdb-test
```

4. The browser warns about the test certificate. Continue, enter any user name and password and confirm the access. The login server prints each user and client that signed in.

To test another user, run `claude mcp logout monsterdb-test` and sign in again. To change the permissions, edit `grants` in the node YAML and restart the node. Without a grant for `lab.access` the sign-in succeeds and MonsterDB answers HTTP 403. Stopping the login server forgets all sign-ins and registered clients. For other ports, append `-- --port 18285 --mcp-port 18284` to the first command.

### Optional MCP LAN HTTP test

Run `npm --prefix api run test:mcp-lan -- 192.168.1.7` with a private IPv4 address assigned to this machine. The [test](../api/mcp-lan.mjs) starts a disposable node on an ephemeral port with a random token and a /32 grant. It exercises authenticated SQL writes and reads through the LAN address, invalid credentials, host isolation, forwarded headers and browser origins. It restarts with a different CIDR to verify rejection even with the correct token. No live node or SCADA data is needed.

### Optional restored SCADA workload

This opt-in suite uses a **disposable restore** of the December 2026 SCADA fixture. It changes schema, inserts test rows and restarts the restored node. Never supply a live directory. Follow [backup and restore](operations.md#backup-and-restore) to produce a verified pack. The example creates a new local identity. Leave the restored node stopped.

```sh
monsterdb init --dir scada-mcp-copy --database scada --base-port 28180
monsterdb restore --config scada-mcp-copy/node.yaml --backup scada.mdbpack
```

Read the new `cluster.cluster_id` from the generated YAML. Pass that exact value and the absolute path of the copy to the runner.

```sh
node api/mcp-scada.mjs --disposable-restore /absolute/path/scada-mcp-copy local-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

The [runner](../api/mcp-scada.mjs) checks the identity, standalone profile, loopback configuration and data path. It expects 243 series, six relational tables, one full UTC day for `Meter_Input.Watt` on 2026-12-24 and no readings in the current rolling window. It compares all minute buckets to PostgreSQL, checks InfluxQL and PromQL over HTTP, times first and repeated requests, verifies view and JSONB persistence and removes the test objects. Initial tag index generation can take several minutes on a fresh restore. The test reports that wait separately. It leaves the backup and restored storage for the operator to discard.

## External client and browser setup

The [compatibility table](compatibility.md) records tested versions. Install a JDK (tested with Java 21), Python with psycopg, the .NET 11 SDK, Chrome and Docker with Linux containers. The JDBC test defaults to PostgreSQL JDBC 42.7.12 in the local Maven cache. Set `MDB_JDBC_JAR`, `MDB_PYTHON`, `MDB_CHROME` or `MDB_PSQL` to override individual paths. The default psql client runs in the PostgreSQL container image. For example, on Windows use the following commands.

```powershell
mvn dependency:get "-Dartifact=org.postgresql:postgresql:42.7.12"
python -m pip install --target .local/clients/python "psycopg[binary]==3.3.11"
python -m pip install --target .local/clients/arrow "pyarrow==27.0.0"
dotnet build tests/clients/npgsql/Client.csproj --artifacts-path .local/clients/net
node api/suite.mjs all
```

The reference runs use temporary containers on Docker Desktop. Container clients must be able to reach the test listeners through `host.docker.internal`. The desktop DBeaver check uses `node api/desktop.mjs` and the printed connection details with a separate DBeaver workspace. Open the public schema, inspect the columns and execute [report.sql](../tests/cluster/fixtures/report.sql). Exit the fixture after the check. The automated catalog test replays the metadata requests separately.

### Release and benchmark checks

Build the release with default features and use a fully qualified executable path. The release check compares the Rust-generated schema with the [checked-in schema](../schemas/monsterdb-config.schema.json), validates YAML defaults, rejects JSON node files and initializes a fresh directory, rejects invalid configuration and duplicate bootstrap, exercises a standalone node, restarts it and checks persisted SQL, JSON and measurements. Follow the [cluster launcher](../tests/cluster/README.md) to test the same binary with replication.

```powershell
cargo build --locked --release
$env:MONSTERDB_BIN = (Resolve-Path target/release/monsterdb.exe).Path
node api/release.mjs
```

Run `node api/suite.mjs production` with that path to exercise the distribution with the external tools. This includes the release check, TLS, backups, generated documents, independent Parquet reads, external tables and client compatibility. The production variant waits for automatic checkpoints and stops actual processes for the routing test. Use the instrumented build separately to test blocked flushes and network isolation.

Run `node api/soak.mjs` to fill an entire five-minute chart interval with real activity. This uses the selected binary, logs its SHA-256, performs SQL checks as points arrive, retries writes, stops the leader and verifies the console sees both the missing member and its recovery. The run finishes with a JSONB join and compares aggregates on all three nodes before and after a full restart. Find the results and screenshots under `.local/soak-release/`. Set `MDB_SOAK_SECONDS` between 60 and 3,600 to adjust the duration.

For the measurements, build a **separate** release with `--features test-controls` and select that executable. See [measurements and commands](benchmarks.md). Avoid running builds or other benchmarks at the same time.

### GitHub releases

[Build and release MonsterDB](../.github/workflows/release.yml) runs two native builds in parallel. Debian 12 (Bookworm) amd64 produces a gzip-compressed tar archive. Windows x86-64 (MSVC) produces a ZIP. Each includes the server, cluster launcher, example configurations, editor schema, notices and a file manifest. The build extracts its package, verifies every file and runs both standalone and replicated checks before uploading the archive and SHA-256 checksum.

1. Update the server version in `Cargo.toml`, refresh `Cargo.lock` and commit both with the release changes. Leave the launcher's independent version alone.
2. For a rehearsal, choose **Actions > Build and release MonsterDB > Run workflow** on the desired branch. Download the two artifacts from the run. Manual runs never publish.
3. Push a version tag on the tested commit, for example `git tag v0.2.0` followed by `git push origin v0.2.0`. The tag must match the server version, optionally prefixed with `v`. A tag such as `v0.2.0-rc.1` creates a prerelease.
4. After both builds pass, the release job checks both archive digests and creates a GitHub Release with generated notes and four assets. Only this job requests write access to repository contents. It uses the built-in GitHub token. The workflow never replaces an existing release.

### Local package verification

For a local rehearsal with unoptimized binaries, use `node api/package.mjs --debug-test` with the prerequisites below. This checks the same archive, schema, MCP, launcher and recovery paths in `target/dist/debug-tests`. It refuses a release tag and labels the archive as a debug build.

Run `npm ci --prefix api` and install the Rust documentation component with `rustup component add rust-docs`. Use a native x86-64 environment with Windows MSVC and Windows `tar.exe`, or Debian Bookworm, GNU Rust and GNU tar. Run `node api/package.mjs` from the repository root. The [package builder](../api/package.mjs) writes verified packages under `target/dist`. Repeat verification with `node api/package.mjs --check <archive>` and its adjacent checksum file. Only verify trusted packages because verification runs the packaged executables.

### Upgrade check

Set `MDB_PREVIOUS_BIN` to an absolute path to an earlier executable and `MONSTERDB_BIN` to the new release. Run `node api/upgrade.mjs` to create two disposable labs, one with a single member and one with three members. The test stops all old processes, reuses their original configuration and files with the new executable and checks the database after another restart. It also retries an insert with an implicit timestamp to detect lost request history.

## Shared dataset

The test window starts on January 1, 2025 at 00:00:00 UTC. A fixed start avoids dependencies on the local time zone or system clock. Two machines are initially located at sites A and B. The [five Line Protocol lines](../tests/cluster/fixtures/readings.lp) arrive deliberately out of time order. The last two supply different fields at the same timestamp.

| Time UTC | Machine | Temperature | Pressure |
|---|---|---:|---:|
| 00:00:00 | M7 | 20 | 4.0 |
| 00:00:00 | M8 | 30 | 5.0 |
| 00:00:30 | M7 | 22 | 4.1 |
| 00:01:00 | M7 | 24 | 4.2 |

These four points must remain visible after sending the same batch twice, merging files and restarting. The tests use explicit timestamps. Repeating a write without a timestamp may produce another key.

### PostgreSQL clients

**Acceptance goal.** Verify practical use with common PostgreSQL clients. For each run, record the client and driver versions, connection parameters excluding secrets, query and result. The Rust client is the first automated test. Verify other clients separately.

| Client | User-facing test |
|---|---|
| psql | Connect, run a simple query, list tables and read a join |
| DBeaver with PostgreSQL JDBC | Test the connection, expand the schema, display columns and query data in the SQL editor |
| JDBC, psycopg and Npgsql | Repeatedly execute a parameterized query with M7 and M8. Verify types, NULL, timestamps and error handling. |

The [catalog adapter](../src/sql/catalog.rs) implements the parts of `pg_catalog` and `information_schema` used for discovery in these tests. MonsterDB's transaction guarantees apply independently of support for PostgreSQL-specific extensions.

### JSON and SQL

The [SQL examples](json-sql.md) define the reference behavior. Check the following expectations before the corrective UPDATE. Record PostgreSQL reference results and MonsterDB execution separately.

| Test | Expected result |
|---|---|
| Four measurements with `JSONB` and stored temperature | M7 has 20, 22 and 24 degrees. M8 has 30. M7's SQL minute averages are 21 and 24. |
| Filter by state and presence of an alarm array, then expand the array | Both M7 points in state “run” are visible. The empty array yields no entry. Alarm A4 occurs once. |
| Missing key, JSON null, text “null”, number 0 and SQL NULL | All five cases follow the truth table in the design. Display and export preserve the distinctions. |
| Duplicate key, whitespace and number `9007199254740993` | `JSON` preserves exact input. In `JSONB` the last key wins. PGWire and GraphQL retain integer precision. |
| Optional measurement absent, `"n/a"` or `"22.3"` | The example policies return SQL NULL, SQL NULL and 22.3. Malformed JSON rejects the whole batch. |
| Two changes in concurrent sessions and rollback | `jsonb_set` on M7 yields 26 degrees. A second reader sees 24 until commit. Rollback retains the original document and projection together. |
| Projection declared later, measurement and late independent field | Direct extraction and stored projection agree for old and new rows. Adding a field preserves both document and temperature. |
| Restart, Parquet compaction and node join | Preserve types, values, schema ID, path and error policies. Repeat the verification query on every replica at the same index. |

For a performance comparison load the same readings with additional objects of different sizes. Compare direct path evaluation to the stored projection at the same snapshot. Record write cost, p95, storage and Parquet columns actually read. Once fully materialized, `temp_c` must be queryable without reading `payload`.

### Time-series queries

Prioritize these measurements for optimization. Use the following Grafana queries with fixed end times in the dataset.

| View | Query | Main comparison |
|---|---|---|
| Single series | One series over 24 hours with a mean per minute | How many unrelated series and blocks does the server read as device count grows? |
| Plant overview | Last reading for each device over 15 minutes | Direct time scan versus many separate lookups by series identity |
| Long-term trend | Minimum, maximum and mean per hour for a device group over 30 days | Large windows, gaps and late arrivals |

Generate enough data to cover these intervals. Four sample points only test functionality. Compare each query at an identical snapshot with ingestion idle and active. Use equivalent filters and time bounds in SQL and InfluxQL. Record result equality, p95 and p99 latency, bytes read and impact on write acknowledgments. Performance targets remain open.

### Indexes

Compare the three queries in the [index design](architecture.md#index-strategy) with the index and a forced full scan. Both paths must agree after insert, relocation, deletion, late measurement, compaction and restart. Keep an older snapshot open during compaction. Record bytes read, row groups skipped, latency, index size and cost per insert. At most one concurrent insert of the same primary key may succeed.

### SQL through a PostgreSQL driver

The [Rust client](../tests/cluster/src/cases.rs) uses the PostgreSQL protocol and the `lab` database. It expects simple and parameterized queries, text parameters, BIGINT counts and DOUBLE PRECISION measurements.

| Action in `check` | Expected result |
|---|---|
| `CREATE TABLE machines (machine TEXT PRIMARY KEY, site TEXT NOT NULL)` | A second connection can see the table. |
| Prepared `INSERT INTO machines (machine, site) VALUES ($1, $2)` | M7 via autocommit and M8 via explicit commit. Each reports exactly one inserted row. |
| Insert M9 in an open transaction | The writing session counts 3 rows, the other counts 2. Rollback leaves 2. |
| Reinsert M7 | SQLSTATE `23505`, site unchanged |
| [Join and aggregate](../tests/cluster/fixtures/report.sql) | M7 has 3 points, mean temperature 22 and 3 pressures. M8 has 1 point, mean temperature 30 and 1 pressure. |
| Parameterized selection for M7 ordered by time | Exactly the three temperature and pressure pairs in the table above, including the late point |
| After a leadership change, change M7's site to D | Exactly one row changes. The join shows D with unchanged temperatures, including after the former leader returns and after a full restart. |

### InfluxDB 1.8 and Grafana

The initial client test uses the following expectations for the [v1 HTTP profile](https://docs.influxdata.com/influxdb/v1/api/).

| Request | Expected result |
|---|---|
| `GET /ping` | HTTP 204 |
| `POST /write?db=lab&precision=s` with [readings.lp](../tests/cluster/fixtures/readings.lp) | HTTP 204. The first write creates the measurement and column types. |
| A valid point and a text temperature in one batch | HTTP 400 or 422 in the strict profile. No part of the batch appears in SQL or InfluxQL. |
| `GET /query` with `SHOW MEASUREMENTS` | The result includes `readings`. |
| `POST /query` as form data with `db=lab`, `epoch=ms` and [rollup.influxql](../tests/cluster/fixtures/rollup.influxql) | Series `readings` with columns `time` and `avg_c`. Milliseconds 1735689600000, 1735689660000 and 1735689720000. Values 21, 24 and null. |

Temperatures 20 and 22 fall in the first minute. The reading of 24 exactly at the boundary belongs to the next minute. The last window is empty and distinct from a measured zero. Inspect JSON body errors even for successful HTTP responses.

**Additional Grafana acceptance.** Configure the built-in InfluxDB data source for `lab` with InfluxQL. Explicitly test the default retention policy. Exercise connection checks, measurement selection, field lists, tag keys, tag values and variables. Create a panel for M7 in the fixed three-minute UTC window with a one-minute interval and a second panel for both machines. Compare Query Inspector and results with an independent InfluxDB 1.8 reference. Record GET and POST, quoted identifiers, regex filters, multiple series, precision and failures. Then test an existing dashboard against a stable cluster address during failover. Record the live reference and customer dashboard separately when available.

The reference behaviors are [duplicate points](https://docs.influxdata.com/influxdb/v1/write_protocols/line_protocol_reference/) and [time windows](https://docs.influxdata.com/influxdb/v1/query_language/explore-data/). Record intentional differences such as strict batch acceptance in the compatibility matrix. Full InfluxDB compatibility would need separate verification.

### The same measurement from a SQL table

This acceptance test complements the native write path. Use two separate labs to allow the same measurement name. Load the five Line Protocol lines in one. In the other, insert the four resulting points through SQL into `sensor_log` with primary key `(device_id, recorded_at)` and register the [Influx view](architecture.md#existing-sql-tables-as-measurements).

1. Compare measurement, tag and field lists as well as individual and grouped queries across the two labs. Normalize the order of different series. Check timestamps, tags, values and gaps exactly.
2. Update a temperature in a second SQL session. Grafana should see the old value before commit and the new one afterwards. Rollback must leave the series unchanged.
3. Reject writes through Line Protocol to the read-only view. Also reject duplicate external names and mappings that omit key columns. Dropping the view preserves the SQL rows.

### Optional Prometheus profile

For this test the temperature metric is `readings_temperature`. The `machine` label identifies the series. Use the measurement and field name separated by an underscore. Test collisions where different name pairs produce the same metric.

- `GET /api/v1/query` with `readings_temperature{machine="M7"}` at 1735689660 returns a vector with value 24.
- `GET /api/v1/query_range` evaluates [window.promql](../tests/cluster/fixtures/window.promql) from 1735689600 through 1735689660 inclusive in 30-second steps. The matrix contains 20, 21 and 23. Encode values as strings and timestamps as seconds.
- The last [PromQL range](https://prometheus.io/docs/prometheus/latest/querying/basics/) excludes its left endpoint and includes its right endpoint. Values 22 and 24 contribute. This explains the different result from InfluxQL on the same points.

Extensions include [series and label queries](https://prometheus.io/docs/prometheus/latest/querying/api/), missing series, older samples, lookback, timestamp precision collisions and comparison with Prometheus. An internal scrape endpoint and Prometheus Remote Write are separate interfaces outside the requirements of these two query tests.

## Replication and recovery acceptance

The local [cluster runner](../tests/cluster/README.md) starts three processes, verifies external results, kills the leader, tests writing with two nodes, restarts the previous leader and waits for its applied index. It then stops both followers. A new measurement for a separate test device must return HTTP 503 on the remaining node within ten seconds. Repeat all read checks after restarting every process. Readings for M7 and M8 remain unambiguous even if the outcome of the last attempt is unknown.

### Proving the second durable copy

This test requires a controllable gate available in test builds immediately before durable Raft log synchronization. A network failure or artificial client timeout alone cannot prove this property.

1. Bring all nodes to the same commit index. Check readiness. Pause both followers before the next application data sync. Keep processing heartbeats and status.
2. Send a distinct SQL commit. Wait until both followers have reached the gates. While the leader holds the only durable copy, the client must receive no success and an independent reader must see no change.
3. Release exactly one follower. Only after its confirmed synchronization, valid Raft commit and application may the client receive success.
4. Kill the leader immediately after the response. Release the last follower. After election, read the change exactly once. Restart both remaining processes and check again.
5. Repeat with a whole Line Protocol batch. In a second variant, stop the leader before the second copy exists. No false success is allowed. After recovery either all or none of the batch may be visible.

Keep an external ledger of request IDs, response statuses and expected contents for each run. Check acknowledged, definitively rejected and unknown outcomes separately. A broken connection alone cannot prove rollback.

### Additional targeted failures

| Injection | Acceptance |
|---|---|
| SQL transaction changes two tables, crash before and after commit | No reader sees only one change. An acknowledged commit survives in full. |
| Two sessions change one key | The second concurrent change receives `40001` under snapshot isolation. |
| Update and delete a row while an older reader and compaction overlap | The old reader retains its snapshot. A new reader sees neither obsolete versions nor deleted values. |
| Crash before the Parquet footer, before manifest switch or immediately afterwards | The last complete generation and corresponding log produce exactly the expected rows. |
| Incomplete final log entry, checksum error in the middle or full disk | No false acknowledgments and no silent loss of committed data. Isolate the affected node. |
| Isolate the former leader with clients still able to reach both sides | Only the majority acknowledges writes. The minority never presents old values as current. |
| Pause a follower beyond log retention, interrupt a snapshot midway | A retry transfers the manifest and files to restore the follower. Compare logical table contents because file names can differ locally. |
| Disconnect after commit before the HTTP response, then reuse the request ID | One logical effect inside the retry window. Reject different content with the same ID. |
| Restore an external backup to a separate lab | Data and catalog remain readable. The restored lab does not accidentally join the original cluster. |

Local testing covers process failures. Before production approval, repeat the sequence on three independent machines with separate disks, abrupt power loss and controlled network partitions.

## Management and dashboard

Run the [GraphQL and dashboard acceptance cases](management.md#acceptance) with three processes and the same points. Keep diagnostics through the status endpoint independently testable.

## Compression and throughput measurement plan

**First reproducible experiment.** Use 100 devices, 10,000 timestamps per device and two numeric fields, giving one million points and two million field values. Store the same input generated with seed 42 for each variant. Test regular intervals, change notifications and five percent late points separately. Add workloads with many short series and wide, sparsely populated tables.

| Variable | Controlled conditions |
|---|---|
| Time first versus device first, then time | Identical UTC partitions and inputs |
| Zstandard versus Snappy, row groups of 16,384 or 131,072 rows | Identical Arrow types and columns |
| Single writes and batches of 100 or 1,000 points | Same acknowledgment guarantee per cluster run |
| One device over one day, all devices over one minute, SQL join and primary key lookup | Separate cold and warm runs with at least five repetitions per variant |

Check logical correctness before timing each run. Record hardware, versions, parameters, median and spread. Report bytes per node for Parquet, indexes, metadata and retained log separately. Also measure total physical cost across replicas, peak disk usage during compaction, write amplification, CPU, peak RAM, acknowledged points per second, p50/p95/p99 write and query latency and time to the first successful acknowledgment after failure. Set binding targets once the expected production workload is known.
