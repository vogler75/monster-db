# Run MonsterDB on Windows

The x86-64 bundle contains the database, its built-in browser console, the three-node launcher and the Rust source. Extract the ZIP into a writable folder and open PowerShell there. No separate database, web server, Node.js or Rust installation is needed to run the executables.

If you already created data with version 0.1, use [the upgrade instructions](operations.md#upgrading-to-02) instead of initializing another directory.

[Node configuration](configuration.md) | [Standalone YAML](../examples/standalone.yaml) | [Generated JSON Schema](../schemas/monsterdb-config.schema.json)

## One node

Create a fresh local database and start it.

```powershell
.\monsterdb.exe init --dir monsterdb-local
.\monsterdb.exe serve --config .\monsterdb-local\node.yaml --bootstrap
```

Open [the console](http://127.0.0.1:8089/ui/). The local configuration accepts connections on loopback without credentials. Use the database and username `lab`. Keep this PowerShell window open while working.

| Connection | Address |
|---|---|
| Web console | [http://127.0.0.1:8089/ui/](http://127.0.0.1:8089/ui/) |
| PostgreSQL client | `127.0.0.1:8087` with database and username `lab`, SSL disabled for this local lab |
| Grafana InfluxQL | `http://127.0.0.1:8086` with database `lab` |
| Prometheus queries | `http://127.0.0.1:8086/api/v1/query` |
| GraphQL | `http://127.0.0.1:8089/graphql` |

In a second PowerShell window in the extracted folder, load the example.

```powershell
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8086/write?db=lab&precision=s' -InFile .\tests\cluster\fixtures\readings.lp -ContentType 'text/plain'
```

In the console, open the SQL query editor and run the following query.

```sql
SELECT machine, count(*) AS samples, avg(temperature) AS mean_c
FROM readings GROUP BY machine ORDER BY machine;
```

| machine | samples | mean_c |
|---|---:|---:|
| M7 | 3 | 22 |
| M8 | 1 | 30 |

Switch the editor to InfluxQL and run `SELECT mean(temperature) FROM readings GROUP BY machine`. The two averages should match. For relational data, JSONB projections and transactions, connect using a PostgreSQL driver and follow [JSON and SQL](json-sql.md). The web editor also runs [single changes](management.md#changes-in-the-query-editor) after a confirmation.

Stop the process with Ctrl+C. To keep the data, restart the same directory without `--bootstrap`.

A new directory started without `--bootstrap` never becomes ready. The server log and the console then report that it is not initialized. Stop the server and start it once with the flag.

```powershell
.\monsterdb.exe serve --config .\monsterdb-local\node.yaml
```

## Single-node configuration examples

[Standalone](../examples/standalone.yaml) uses the loopback ports above. [Standalone LAN](../examples/standalone-lan.yaml) adds passwordless read access to `lab` over HTTP, GraphQL and the dashboard. Set `security.anonymous_read_access.allowed_cidrs` to the trusted client networks. Clients in those networks can open the dashboard at port 8089 using the server’s private IPv4 address. Traffic is unencrypted. Use this only on a trusted test network. Administration, PostgreSQL and Raft stay local.

The localhost example allows a separate GraphQL frontend at `http://localhost:5173`. The LAN example demonstrates `["*"]` for a test database. **Any website reachable from a browser with access to that node can read its data.** Replace the wildcard with your trusted origins or `[]` for same-origin only. See [GraphQL CORS](management.md#graphql-cors).

For a fresh installation, copy one example into a new directory as `node.yaml`, choose a unique `cluster.cluster_id` and validate the file before starting. Relative `storage.data_dir` paths resolve beside the configuration file. Both examples use the same ports, so run only one at a time.

```powershell
New-Item -ItemType Directory -Path .\my-node -ErrorAction Stop
Copy-Item .\examples\standalone.yaml .\my-node\node.yaml
# Edit the copy before the first start.
.\monsterdb.exe validate --config .\my-node\node.yaml
if ($LASTEXITCODE -eq 0) { .\monsterdb.exe serve --config .\my-node\node.yaml --bootstrap }
```

For an existing installation, keep its original identity and storage settings. Restart without `--bootstrap`.

## Three nodes

This example runs a majority cluster. For a two-machine deployment, [compare active/passive and active/active](replication-modes.md) before starting either node.

For an interactive cluster, run these two commands. The first creates a new lab. On restart only run the second.

```powershell
.\mdb-cluster-test.exe init lab-three 18080
.\mdb-cluster-test.exe up lab-three .\monsterdb.exe
```

Open [node 1](http://127.0.0.1:18083/ui/), [node 2](http://127.0.0.1:18093/ui/) or [node 3](http://127.0.0.1:18103/ui/). Each process has its own data directory. Ctrl+C stops the lab. For a self-contained verification, create a separate empty lab.

```powershell
.\mdb-cluster-test.exe init lab-check 18200
.\mdb-cluster-test.exe check lab-check .\monsterdb.exe --prometheus
```

The check runs SQL and time-series requests, stops a leader, rejoins it, removes quorum and restarts the cluster. A new check requires a fresh lab name. Local processes on the same host share a failure domain. For a real deployment, place the three voters on independent hosts and configure the [secure profile](operations.md) before opening network access.

## Check the download

Compare the ZIP's `Get-FileHash -Algorithm SHA256` value with its accompanying `.sha256` file. The bundle includes `MANIFEST.json` with individual file hashes, `third-party.json` with dependency sources and checksums, and `THIRD-PARTY-NOTICES.txt`. For tested features and limitations see [Compatibility](compatibility.md), [Test procedures](testing.md) and [Measurements](benchmarks.md).
