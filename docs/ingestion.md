# Ingesting data into MonsterDB

| What you have | Write path | When to use it |
| --- | --- | --- |
| A stream of sensor values | [Influx Line Protocol](#influx-line-protocol) | Send many points in one HTTP request. A batch can span measurements. |
| Rows in an application | [SQL INSERT](#sql-inserts) | Write ordinary or time-series tables through a PostgreSQL driver. |
| Rows already in MonsterDB | [INSERT SELECT](#insert-from-a-query) | Copy a bounded query result within one database. |
| Historical Parquet files | [Native bulk import](#historical-parquet-files) | Load immutable time ranges that will need no further writes. |

The examples use the [standalone quick start](../README.md#start-a-local-database) with database and user `lab`, HTTP port `8086` and PostgreSQL port `8087`. Run commands from the repository root. Start with an unused `telemetry` table name. The examples share one schema and use fixed UTC timestamps so you can compare clients.

For a node initialized with `--base-port 18080`, use HTTP `18080`, PostgreSQL `18081` and management `18083`. Change the database and user to match your deployment. For authenticated nodes, follow [Operations](operations.md) for credentials and verified TLS.

## Influx Line Protocol

Send UTF-8 text to `POST /write?db=lab&precision=s`. Each line contains a measurement and optional tags, a space, one or more fields, then an optional space and integer timestamp. A single line writes one point. Separate points with newlines.

```text
telemetry,machine=M7 temperature=20.0,pressure=4.0 1735689600
telemetry,machine=M8 temperature=30.0,pressure=5.0 1735689600
telemetry,machine=M7 temperature=24.0 1735689660
telemetry,machine=M7 pressure=4.2 1735689660
```

Save those lines as `telemetry.lp` in UTF-8 without a BOM. MonsterDB accepts both LF and Windows CRLF line endings. Run either command. Use a fresh idempotency key for each new batch.

### curl

```sh
curl --fail-with-body -i 'http://127.0.0.1:8086/write?db=lab&precision=s' \
  -H 'Content-Type: text/plain' -H 'Idempotency-Key: telemetry-demo-001' \
  --data-binary @telemetry.lp
```

### PowerShell

```powershell
Invoke-WebRequest -Method Post -Uri 'http://127.0.0.1:8086/write?db=lab&precision=s' `
    -ContentType 'text/plain' -InFile ./telemetry.lp `
    -Headers @{ 'Idempotency-Key' = 'telemetry-demo-001' }
```

**HTTP 204** means the batch committed. A malformed point rejects the whole batch, including any schema additions. The first valid write can create a time-series table and infer columns. To control types up front, [create the table with SQL](#sql-inserts) before sending the request.

### Verify the result

Run this in the console or a PostgreSQL client before continuing to the SQL examples.

```sql
SELECT time, machine, temperature, pressure
FROM telemetry
ORDER BY time, machine;
```

| UTC time | machine | temperature | pressure |
| --- | --- | ---: | ---: |
| 2025-01-01 00:00:00 | M7 | 20 | 4 |
| 2025-01-01 00:00:00 | M8 | 30 | 5 |
| 2025-01-01 00:01:00 | M7 | 24 | 4.2 |

Four lines produce three points. Within a measurement the key is **timestamp plus the complete tag set**. Tag order is irrelevant. The last two lines share a key, so their fields merge. For repeated fields the last supplied value wins. Omitted fields survive. These rules also apply to SQL inserts into time-series tables.

### Types, escaping and time

- Tags are text. Use nonempty values and omit absent optional tags. Fields can be floating point (`20.0`), signed integer (`20i`), unsigned integer (`20u`), Boolean (`true`) or quoted string (`"running"`). Keep each column's role and type consistent.
- Escape spaces and commas in measurement names with a backslash. Also escape equals signs in tag keys, tag values and field keys. Within quoted string fields escape double quotes and backslashes. For example, `status,machine=Press\ 7 label="Hall A, line 1" 1735689600` stores the tag value `Press 7`.
- Supported precision values are `ns` (default), `us`, `ms`, `s`, `m` and `h`. For milliseconds use `precision=ms` and a timestamp such as `1735689600000`. All lines without a timestamp share one server time per request. Supply device timestamps to preserve successive samples with the same tags.
- To compress a batch, gzip the entire UTF-8 body and send `Content-Encoding: gzip`. Keep the original line breaks.

### One table for many measurements

By default each measurement becomes its own table. For many small measurements with the same fields, such as SCADA tags, give an Influx database name to one shared table. Run this SQL in the MonsterDB database that will hold it:

```sql
CREATE INFLUX DATABASE plant ON TABLE plant_data;
```

This creates `plant_data` if it is missing. Then write to `db=plant` as usual:

```text
Meter_Input.Watt,site=A value=812.5 1735689600000000000
Door.State,site=A value="OPEN" 1735689600000000000
```

Both lines become rows of `plant_data`. The column `measurement` holds the name, `value` the number and `value_text` the text. Influx clients still see two measurements with one field `value`. See [Influx database names](architecture.md#influx-database-names) for the layout, mixed values and read-only queries.

## SQL inserts

Connect with `psql -h 127.0.0.1 -p 8087 -U lab -d lab` or a [supported driver](compatibility.md). The [web SQL editor](management.md#changes-in-the-query-editor) runs single changes. Use autocommit for DDL and time-series inserts.

**Skip this CREATE if you already wrote the Line Protocol batch.** Otherwise create the matching table once.

```sql
CREATE TIMESERIES TABLE telemetry (
    time TIMESTAMPTZ NOT NULL,
    machine TEXT,
    temperature DOUBLE PRECISION,
    pressure DOUBLE PRECISION
) TIME time TAGS (machine);
```

Insert a single point, then send two more in one statement.

```sql
INSERT INTO telemetry (time, machine, temperature, pressure)
VALUES ('2025-01-01T00:02:00Z', 'M7', 22.0, 4.1);

INSERT INTO telemetry (time, machine, temperature, pressure) VALUES
    ('2025-01-01T00:03:00Z', 'M7', 21.0, 4.0),
    ('2025-01-01T00:03:00Z', 'M8', 29.0, 4.9);
```

Use explicit SQL `NULL` to clear a nullable field. Omit a field to preserve it on an existing point. Explicit NULL tags are rejected. Ordinary tables support transactions and reject duplicate primary keys with SQLSTATE `23505`. See the [ordinary table example](../README.md#join-readings-to-machines).

### Insert from a query

Copy the three SQL points to a new table in the same database. Run the CREATE once.

```sql
CREATE TIMESERIES TABLE recent_samples (
    time TIMESTAMPTZ NOT NULL,
    machine TEXT,
    temperature DOUBLE PRECISION
) TIME time TAGS (machine);

INSERT INTO recent_samples (time, machine, temperature)
SELECT time, machine, temperature FROM telemetry
WHERE time >= '2025-01-01T00:02:00Z'
  AND time <  '2025-01-01T00:04:00Z';
```

For larger transfers, split the query into nonoverlapping time windows. Each statement must fit one commit. PostgreSQL `COPY FROM` is unsupported. Clients can stream query results with [binary COPY TO STDOUT](duckdb.md#binary-copy). To copy whole tables, use [export and import](export-import.md).

## Application clients

These examples use the same local lab. Run each independently after creating `telemetry`. Reuse the connection or HTTP client across batches in a long-running process.

### Python with gzip

The standard library can send several points in one compressed request. Save the batch ID and body before submission if you need to retry after a restart.

```python
import gzip
import urllib.request
import uuid

lines = [
    "telemetry,machine=M7 temperature=22.0 1735689720",
    "telemetry,machine=M8 temperature=28.0 1735689720",
]
request = urllib.request.Request(
    "http://127.0.0.1:8086/write?db=lab&precision=s",
    data=gzip.compress("\n".join(lines).encode("utf-8")),
    headers={"Content-Type": "text/plain", "Content-Encoding": "gzip",
             "Idempotency-Key": str(uuid.uuid4())},
)
with urllib.request.urlopen(request, timeout=10) as response:
    if response.status != 204:
        raise RuntimeError(response.status)
```

### Kotlin with a JDBC prepared statement

Add the PostgreSQL JDBC driver to your classpath. Bind values through the driver. This example reuses one statement for two separate autocommit writes. For one round trip, use a single statement with multiple placeholder tuples as in the multi-row SQL example.

```kotlin
import java.sql.DriverManager
import java.time.OffsetDateTime

fun main() {
    val url = "jdbc:postgresql://127.0.0.1:8087/lab"
    DriverManager.getConnection(url, "lab", "").use { db ->
        db.autoCommit = true
        val sql = "INSERT INTO telemetry (time, machine, temperature) VALUES (?, ?, ?)"
        db.prepareStatement(sql).use { stmt ->
            for ((machine, value) in listOf("M7" to 22.0, "M8" to 28.0)) {
                stmt.setObject(1, OffsetDateTime.parse("2025-01-01T00:02:00Z"))
                stmt.setString(2, machine)
                stmt.setDouble(3, value)
                stmt.executeUpdate()
            }
        }
    }
}
```

### Go with net/http

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "strings"
    "time"
)

func main() {
    client := &http.Client{Timeout: 10 * time.Second}
    url := "http://127.0.0.1:8086/write?db=lab&precision=s"
    body := "telemetry,machine=M7 temperature=22.0 1735689720\n" +
        "telemetry,machine=M8 temperature=28.0 1735689720\n"
    resp, err := client.Post(url, "text/plain", strings.NewReader(body))
    if err != nil {
        panic(err)
    }
    defer resp.Body.Close()
    if resp.StatusCode != http.StatusNoContent {
        detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
        panic(fmt.Sprintf("%s: %s", resp.Status, detail))
    }
}
```

## Historical Parquet files

Use the [native loader and schema mapping guide](bulk-import.md) for historical time-series files. Start with `--dry-run` to check conversions and point keys. The loader sends each segment to the management endpoint `POST /bulk?db=lab&table=telemetry`. Each segment commits independently. Use `--resume` to skip matching committed content.

**Imported time ranges are sealed, including both endpoints.** Keep live writes and late corrections outside those ranges. Plan the schema before importing. See [SCADA layouts](scada-import.md) for preserving repeated samples at the same timestamp.

## Batch sizing and retries

As a starting experiment, flush at 1,000 points or 500 ms, whichever comes first. Also cap bytes so wide rows flush sooner. Measure throughput, queue depth and commit latency with your data before increasing the batch size. Reuse connections, bound the pending queue and apply backpressure when commits slow down.

| Limit | What to account for |
| --- | --- |
| HTTP body | 16 MiB. Compression saves network traffic but the decoded data still has to fit. |
| SQL request | 8 MiB, 200,000 tokens and 256 statements. A prepared command contains one statement. |
| Commit | Up to 100,000 mutations and 16 MiB estimated logical size, including keys and in-memory values. |

The first limit reached determines the usable batch size. See [protocol limits and retry semantics](compatibility.md).

- **HTTP timeout or lost reply** — the write may have committed. For safe retries, assign a unique `Idempotency-Key` before the first attempt. Resend the same body, database, precision and other parameters as the same principal with the original key. Back off between attempts. Receipts last 24 hours and a cluster restore resets retry history.
- **SQL timeout** — check the affected keys and values before replaying. An ordinary insert may now encounter a duplicate key. Replaying a time-series insert could overwrite a later correction.
- **Validation failure** — fix the offending input before retrying. Assign a new key to a changed HTTP batch.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Fewer points than input lines | Compare complete tag sets and timestamps. Check for missing timestamps or precision that rounds samples to the same instant. |
| Data outside the expected time window | Match the epoch units to `precision` and query the UTC range sent by the device. |
| Invalid role or type | Check whether a tag was sent as a field, or an integer lost its `i` suffix. Omit generated columns. |
| Measurement is not writable | Target a native time-series table. Use SQL for ordinary tables. Check write grants and sealed ranges. |
| Commit too large or too many points | Split the batch. For SQL also check token count and request size. |
| Time-series insert rejected inside a transaction | Enable autocommit and send the insert outside any explicit transaction. |
