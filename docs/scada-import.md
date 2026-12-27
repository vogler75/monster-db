# SCADA Parquet import

## Standalone SCADA test on Windows

The deployed server is `D:\MonsterDB\bin\monsterdb.exe`. The instance directory `D:\MonsterDB\single` contains `node.yaml`, `server.pid` and the live `data` directory. Server logs are under `D:\MonsterDB\logs` and historical import reports are under `D:\MonsterDB\import-reports`. Use the [dashboard](http://127.0.0.1:18083/ui/#query) or PostgreSQL at 127.0.0.1 port 18081 with database and user `scada`, no password, SSL disabled. The table is `readings`.

Standalone defaults to loopback. This lab binds HTTP to `0.0.0.0:18080` and admin to `0.0.0.0:18083`, with `network.advertise_address` set to `127.0.0.1` and a `security.anonymous_read_access` for `scada` at `192.168.1.7`. Clients matched by `allowed_cidrs: [192.168.1.0/24]` can use the [LAN dashboard](http://192.168.1.7:18083/ui/) and [GraphQL endpoint](http://192.168.1.7:18083/graphql) for passwordless monitoring and read-only queries. Use the server’s private IPv4 address as the host. LAN query jobs are scoped by source IP, so clients sharing one address share job visibility. Traffic is unencrypted. Keep this profile on a trusted test network.

Use loopback for administrator permissions, bulk uploads and backups. PostgreSQL and Raft still listen on loopback only. To verify both access levels from this server with Chrome and the API test dependencies installed, run `node api/lan-dashboard.mjs 192.168.1.7 18083 scada`. See [SCADA benchmarks](benchmarks.md#standalone-scada-history-december-25-2026).

### GraphQL clients

Use `POST http://127.0.0.1:18083/graphql` on this computer or `POST http://192.168.1.7:18083/graphql` from the LAN. The test node sets `graphql.allowed_origins` to `["*"]`. All cross-origin requests have read-only access to `scada`, including those sent to localhost. Any website that can reach the node through your browser can read that data. Use the same-origin localhost dashboard for administration. See [GraphQL CORS](management.md#graphql-cors).

### Restart

To restart existing storage from PowerShell, run the following command once the previous process has stopped.

```powershell
& D:\MonsterDB\bin\monsterdb.exe serve --config D:\MonsterDB\single\node.yaml
```

## Import all tags into one table

[import_events.py](../scripts/import_events.py) loads a folder of daily and monthly exports into one [shared table](architecture.md#influx-database-names). The source tag becomes the measurement and `type` the tag `"Type"`. Numbers go to `value` and texts to `value_text`. Create the Influx name once in database `scada`:

```sql
CREATE INFLUX DATABASE scada ON TABLE events;
```

Then run the import on the server host with PyArrow and psycopg 3:

```powershell
python scripts/import_events.py T:\export\data --until 2026-12-26 --cache D:\MonsterDB\logs\scan.json --dry-run
python scripts/import_events.py T:\export\data --until 2026-12-26 --cache D:\MonsterDB\logs\scan.json
```

The first command checks every file and lists the measurements. The second one also creates a missing table or `"Type"` tag.

- **Open exports.** Set `--until` to the last complete day. A segment seals its time range, so rows added to a day later cannot be imported.
- **Live data.** History stops at the first live row of the table. Import first, then start live writes.
- **Speed.** Six uploads run in parallel, each using about one core of the server. Change this with `--jobs`.
- **Repeat.** Run the same command again after an interruption. Committed segments are recognized by their hash.
- **Several folders.** List them one after another. A file name found in more than one is read from the first.
- **Damaged files.** The import stops before writing. `--recover-file NAME` skips the unreadable row groups of a named file.
- **Rows without a value** are left out. For repeated points the last row wins.

Influx clients then use database `scada`:

```influxql
SELECT mean("value") FROM "Meter_Input.Watt" WHERE time > now() - 1h GROUP BY time(1m)
```

## Generic native import

Both layouts use the same [native bulk endpoint and schema validator](bulk-import.md). The loader assigns duplicate labels and converts nonfinite readings before sending the file. The server treats these as ordinary columns.

Run from `mdb` with PyArrow and psycopg 3. This example reads at most 50,000 rows from one file. Use a fresh destination name for a new run. Add `--dry-run` to validate and encode without connecting. The Windows launcher applies a memory cap before loading Python dependencies.

```powershell
$env:PYTHONPATH=".local\clients\python;.local\clients\arrow"
python -u scripts/limited.py 512 import_parquet.py T:\export\data\2026_12_24.parquet --database scada --table readings_sample --time ts --tag tag --duplicate-tag seq --field type --field ms --field value --preserve-nonfinite --limit 50000
python -u scripts/limited.py 384 test_influx_datafusion.py --database scada --table readings_sample --tag tag --field value --expected-rows 50000
```

[import_parquet.py](../scripts/import_parquet.py) creates a native table in an existing database, with a UTC time column, zero or more text tags and one or more typed fields. Repeat `--tag` and `--field` as needed. Integer time requires `--epoch` with s, ms, us or ns. Optional `--duplicate-tag seq` numbers rows sharing a time and tag tuple from 1. Without a sequence tag the importer keeps the last row per matching point by default. Select `--duplicate-policy reject` to fail on duplicates or see [all five policies](bulk-import.md#duplicate-policies). `--preserve-nonfinite` stores nonfinite labels in companion text columns and numeric NULLs. The sample uses tags `tag` and `seq`, with `type` as a field. The original `readings` keeps its existing schema.

Each batch is committed independently to the local admin endpoint. The default batch size is 50,000 rows. Use time-ordered input. The loader carries the final timestamp into the next batch before assigning duplicate numbers. A timestamp with more rows than the batch limit requires a larger batch. The client rejects overlapping ranges and splits payloads over 7 MiB between timestamps. Earlier commits survive a later error. Use `--resume` only with the intended existing table and identical batch boundaries. The server recognizes identical retries by content hash. The default create-only mode refuses an existing table.

For the original layout use `type` as a tag and number repeats per time, tag and type. This example creates a separate test table with the original key shape. It leaves `readings` unchanged.

```powershell
python scripts/limited.py 512 import_parquet.py T:\export\data\2026_12_24.parquet --database scada --table readings_occurrence_test --time ts --tag tag --tag type --duplicate-tag occurrence --field ms --field value --preserve-nonfinite --limit 50000
```

For an existing table add `--resume`. The catalog determines column roles. Supply all required source fields and map any aliases, including precomputed sentinels or source filenames. If the original timestamp is also a destination field named `ts`, the loader can use the same source for that field and the TIME column. The examples create `value_nonfinite` as the companion text field. For a differently named sentinel, prepare the numeric NULL and text label in the source and use `--map` for the label.

```sql
SELECT tag, count("value"), avg("value") FROM readings_sample GROUP BY tag ORDER BY tag;
```

```influxql
SELECT mean("value") FROM "readings_sample" WHERE time >= '2026-12-24T00:00:00Z' AND time < '2026-12-24T01:10:00Z' GROUP BY time(5m), "tag" fill(none)
```

## Verify PromQL with SCADA data

The [read-only test](../scripts/test_promql_datafusion.py) uses the local PostgreSQL, Prometheus and GraphQL endpoints. It expects both tables above and tests historical windows on December 24, 2026. Run from `mdb` with psycopg 3 on the Python path.

```powershell
$env:PYTHONPATH=".local\clients\python"
python scripts/limited.py 384 test_promql_datafusion.py
```

For a migration comparison, add `--capture .local\prom-baseline.json` before changing builds and `--compare .local\prom-baseline.json` after restart. Keep the baseline local because it contains labels and values. The test compares the live API responses and independently calculates rolling statistics from raw SQL readings. It also checks the console's GraphQL query jobs.

Try `avg_over_time(readings_value{tag="Meter_Input.Watt"}[5m])` at `2026-12-24T23:59:59Z`. The instant selector uses the latest eligible point. A range function evaluates samples in the interval open on the left and closed on the right.

## Previous three-voter test

The previous demo used database `scada`, native measurement `readings`, and three independent data roots under `D:\MonsterDB\node-{1,2,3}\data`. Its launcher was archived during cleanup. The import was interrupted. The following query works with both layouts.

```sql
SELECT tag, count("value"), avg("value")
FROM readings
WHERE "time" >= TIMESTAMPTZ '2026-12-24 23:00:00+00'
  AND "time" < TIMESTAMPTZ '2026-12-25 00:00:00+00'
GROUP BY tag ORDER BY tag;
```

The generic loader uses the local admin port. `POST /bulk?db=<database>&table=<table>` accepts a compressed batch, validates schema and unique point keys and replicates the bytes through Raft. GET returns the committed inventory for retry. Each voter publishes a checksummed segment in its own tables directory. Checkpoints, snapshot transfer and backups include these segments. Staging is unnecessary for queries or recovery. Keep it for import verification. A fresh retry skips matching content hashes.

The original SCADA layout uses timestamp, tag, type and occurrence as the key. Occurrence starts at 1 per matching group. The sentinel column records nonfinite numeric readings, with NULL in the numeric field. Source filename and original timestamp fields remain available. Historical batches seal their inclusive time ranges. Normal inserts into other ranges remain available. In-place corrections inside sealed ranges are unsupported. Use a separate table for benchmarks of point updates. Bulk throughput measures compressed import, distinct from line protocol throughput.

## Optional legacy archive

MonsterDB can serve one **read-only SQL archive** alongside native tables. The importer takes a point-in-time copy of the input. It never writes to the source directory. Use the archive-enabled server built from this checkout.

## Query the sample

Choose **scada** in the [local query editor](http://127.0.0.1:18083/ui/#query). Use the PostgreSQL driver with host `127.0.0.1`, port `18081`, user `factory`, database `scada`, SSL disabled and no password for this test configuration. The server process needs no connection to the export drive.

| Object | Purpose |
| --- | --- |
| `readings` | Historical Parquet data, served directly by the SQL provider. All source rows are preserved, including duplicates. |
| `import_files` | Native replicated inventory with filenames, row counts, UTC nanosecond bounds and output SHA-256 digests. |

**Try a chart** by running the query below and selecting Chart. Use direct timestamp bounds so MonsterDB can skip files outside the requested range. This example returns 30 two-minute buckets.

```sql
SELECT date_bin(INTERVAL '2 minutes', "time",
                TIMESTAMPTZ '1970-01-01 00:00:00+00') AS "time",
       avg("value") AS watts
FROM readings
WHERE tag = 'Meter_Input.Watt'
  AND "time" >= TIMESTAMPTZ '2026-12-24 23:00:00+00'
  AND "time" < TIMESTAMPTZ '2026-12-25 00:00:00+00'
GROUP BY 1 ORDER BY 1
```

Run each of these separately in the browser.

```sql
SELECT count(*) FROM readings;

SELECT filename, samples, first_ns, last_ns FROM import_files ORDER BY filename DESC LIMIT 20;

```

## Stage a legacy archive

The scripts require Python 3.11+, PyArrow and psycopg 3. The test checkout already contains PyArrow and psycopg under `.local/clients`. Run from `mdb` in PowerShell.

```powershell
$env:PYTHONPATH=".local\clients\python;.local\clients\arrow"
python scripts/import_scada.py T:\export\data .local\scada --workers 4 --defer 2026_12_25.parquet --recover-file 2026_11_23.parquet --recover-file 2026_12_19.parquet
python scripts/verify_scada.py .local\scada --files-only
python scripts/publish_scada.py --database scada --archive .local\scada
```

The example names the two known damaged files explicitly. Default mode stops publication on any unreadable file. Each `--recover-file` keeps independently decodable row groups and records failures in `exceptions.json`. Use `--defer` only for an open export. When the writer closes it, rerun without that exclusion and defer the next active file if necessary. Reuse an existing destination only for unchanged inputs and newly added files. A changed input requires a fresh snapshot directory and a coordinated inventory update. Do not edit mounted parts in place or run multiple writers for the same part.

The first script normalizes five-column and six-column Parquet exports to Zstandard-compressed files, retaining `tag`, `type`, `ts`, `ms`, `value` and optional `text`. Missing text becomes NULL. The new `time` column is a UTC nanosecond timestamp parsed from the original ISO timestamp string. The archive retains the source IEEE values, so consider nonfinite samples when aggregating. No automatic deduplication is performed across exports.

The second script checks each part's timestamp bounds, schema, row count, byte length, modification time and digest. The third script publishes the inventory to an existing database. Run the scripts in order and check for successful completion. They do not restart servers.

Start each server with the usual configuration and append `--archive <absolute-path-to-scada-directory>` to `monsterdb serve`. The demo's startup script remembers this option. Use a coordinated restart to pick up a new manifest. Do not bootstrap existing data directories. The local archive appears in the named database and yields to a native table with the same name. Reserve the name `readings` for the archive. Back up the entire archive separately. It is outside Raft replication and snapshots. On separate machines provision identical immutable copies and verify them before routing traffic. On this single computer all three processes reference the same local files.

## Passwordless LAN test

The optional `lan-read-test` profile is for a trusted private test network. Network traffic is unencrypted. Any client in one of the configured private IPv4 ranges can read the selected database using the local username. Keep sensitive data on a secure profile. Administration and Raft must remain loopback-only. The ordinary `local-test` profile remains restricted to loopback.

For the demo listener on node 1 use wildcard HTTP and PostgreSQL endpoints, `network.advertise_address` set to `127.0.0.1` for the existing local peers and `security.anonymous_read_access` with `allowed_cidrs` set to `[192.168.1.0/24]` and `database` set to `scada`. Use the host's actual IPv4 address from clients. Local clients can still use loopback for writes. The demo does not install firewall rules.

## Verification

```powershell
python scripts/limited.py 384 test_import_parquet.py
python scripts/test_import_scada.py
python scripts/test_scada_server.py target/release/monsterdb.exe
python scripts/verify_scada.py .local\scada --cluster-only
```
