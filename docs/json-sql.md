# JSON and the MonsterDB SQL dialect

[Requirements](../README.md) · [Data model](architecture.md) · [Acceptance tests](testing.md#json-and-sql) · [GraphQL](management.md)

MonsterDB implements a PostgreSQL-oriented [SQL subset](compatibility.md). The short forms `->` and `->>` support direct document access. SQL/JSON functions such as `JSON_VALUE` extract typed measurements. Frequently queried paths can be stored in dedicated columns alongside the document.

## One document, two kinds of query

A machine sends JSON. The application knows about temperature, while other fields vary with firmware and operating state. The table must remain stable when a device adds a property tomorrow.

```sql
CREATE TABLE telemetry (
  machine     TEXT NOT NULL,
  recorded_at TIMESTAMPTZ NOT NULL,
  payload     JSONB NOT NULL,
  temp_c      DOUBLE PRECISION GENERATED ALWAYS AS (
    JSON_VALUE(payload, '$.data.temperature'
      RETURNING DOUBLE PRECISION NULL ON EMPTY NULL ON ERROR)
  ) STORED,
  PRIMARY KEY (machine, recorded_at)
);

INSERT INTO telemetry (machine, recorded_at, payload) VALUES
  ('M7', '2025-01-01T00:00:00Z', '{"data":{"temperature":20},"state":"run","alarms":[]}'),
  ('M7', '2025-01-01T00:00:30Z', '{"data":{"temperature":22},"state":"run","alarms":["A4"]}'),
  ('M7', '2025-01-01T00:01:00Z', '{"data":{"temperature":24},"state":"idle"}'),
  ('M8', '2025-01-01T00:00:00Z', '{"data":{"temperature":30},"state":"run"}');
```

The application writes three columns. MonsterDB computes `temp_c` on write and stores the value in the same row version. The path is part of the schema. Machine and time remain addressable independently of the changing document contents.

### Occasional direct document lookup

```sql
SELECT machine, recorded_at, payload->>'state' AS state,
       payload #>> '{alarms,0}' AS first_alarm,
       (payload->'data'->>'temperature')::double precision AS degrees
FROM telemetry
WHERE payload @> '{"state":"run"}'::jsonb
  AND payload ? 'alarms'
ORDER BY machine, recorded_at;
```

For M7 this returns two hits at 20 and 22 degrees. The first has an empty alarm array, so extracting its first entry yields SQL NULL. The second has alarm code A4. A new field such as `firmware` is immediately accessible through `payload->>'firmware'`.

### Time series from a stored column

```sql
SELECT date_bin(INTERVAL '1 minute', recorded_at,
                TIMESTAMPTZ '1970-01-01 00:00:00+00') AS bucket,
       machine, avg(temp_c) AS avg_c, count(temp_c) AS samples
FROM telemetry
WHERE recorded_at >= TIMESTAMPTZ '2025-01-01 00:00:00+00'
  AND recorded_at <  TIMESTAMPTZ '2025-01-01 00:02:00+00'
GROUP BY 1, 2
ORDER BY 1, 2;
```

| UTC minute | Machine | Mean | Valid readings |
|---|---|---:|---:|
| 00:00 | M7 | 21 | 2 |
| 00:00 | M8 | 30 | 1 |
| 00:01 | M7 | 24 | 1 |

The query plan only needs `recorded_at`, `machine` and `temp_c`. The Parquet reader skips the document column. [The benchmark](benchmarks.md) records the projection, bytes requested and execution time. The SQL result includes populated windows only. An InfluxQL query with `fill(null)` fills missing windows.

In the [Influx view](architecture.md#existing-sql-tables-as-influx-views), `recorded_at` supplies time, `machine` becomes a tag and `temp_c` becomes the `temperature` field. The primary key guarantees a unique mapping. Grafana can use its existing InfluxDB data source. Prometheus can use the same numeric projection. Whole documents are excluded from tags and Prometheus labels.

## SQL contract

### Types and input

| Type | When to use it | Read guarantees |
|---|---|---|
| `JSON` | Archive a valid JSON text as received, for example an MQTT message | Preserve the UTF-8 text supplied to the column, including whitespace, key order, duplicate keys and number spelling. |
| `JSONB` | Structured search, comparison and partial updates | Normalize objects. The last occurrence of a duplicate key wins. Preserve array order. Formatting and object key order are unspecified. |

Both types accept objects, arrays, numbers, strings, booleans and the JSON literal `null`. Storage must never silently round large integers or exact decimals through floating-point conversions. If a number cannot be represented exactly in the chosen format, fail the conversion. `JSON` retains the original spelling of each number. Converting a measurement to `DOUBLE PRECISION` is an explicit choice. Use `BIGINT` for counters or `DECIMAL` for exact quantities.

Reject invalid JSON, invalid UTF-8 and invalid numbers such as unquoted `NaN` before publishing a write. Each document is limited to 1 MiB, depth 64 and 131,072 values. The [parser](../src/document.rs) checks limits while reading and normalizing the input. For `JSONB` also reject invalid Unicode surrogate pairs and `\u0000`. Preserve duplicate keys in `JSON` text and extract the last match. [PostgreSQL's description of JSON types](https://www.postgresql.org/docs/current/datatype-json.html) is the user-facing reference.

### Expressions

| Task | Example | Result |
|---|---|---|
| Read a subobject | `payload->'data'` | JSON value of the source document type |
| Extract a scalar as text | `payload->>'state'` | Text without JSON quotation marks |
| Read a nested path | `payload #> '{data,temperature}'` or `#>>` | Document value or text |
| Access an array element | `payload->'alarms'->>0` | First entry. Negative indexes count from the end. |
| Check existence | `payload ? 'alarms'` | For a JSONB object, check the top level only. |
| Test containment | `payload @> '{"state":"run"}'::jsonb` | Structural JSONB comparison |
| Check the type | `jsonb_typeof(payload->'data')` | For instance, `object` or `null` as text |
| Extract a typed measurement | `JSON_VALUE(payload, '$.data.temperature' RETURNING DOUBLE PRECISION NULL ON EMPTY NULL ON ERROR)` | Number or SQL NULL |
| Convert strictly | `(payload->>'rpm')::bigint` | Invalid numbers raise an error. Missing values remain SQL NULL. |

PostgreSQL treats a scalar `JSONB` value as a single element for integer subscripts. Both `'42'::jsonb -> 0` and `'42'::jsonb -> -1` return the JSONB number 42. A quoted key, a path through that scalar or an index on a scalar of type `JSON` yields SQL NULL. An integer subscript on an object never searches for the corresponding string key. The [document comparison](../api/documents.mjs) checks these distinctions against PostgreSQL on generated data.

The initial SQL/JSON path subset includes the root, named and quoted object keys and fixed array indexes. A key named `a.b` is a single key when accessed through `payload->>'a.b'`. A dot in a key must never be treated automatically as a separator. Parenthesize extraction before `::`. Compare, aggregate, sort, group and join on extracted SQL types. Text and numeric ordering can differ.

`JSON_VALUE` distinguishes errors from missing data. For optional telemetry the example returns SQL NULL when the value is absent or cannot be converted. A convertible string such as `"22.3"` yields a number. For required measurements choose an appropriate error policy and `NOT NULL`. Malformed input, such as a truncated object, always fails independently of those policies. Never substitute zero for an unknown measurement.

### Missing keys and different null values

| Document `doc` | `doc ? 'v'` | `(doc->'v') IS NULL` | `jsonb_typeof(doc->'v')` | `doc->>'v'` |
|---|---|---|---|---|
| SQL NULL | SQL NULL | true | SQL NULL | SQL NULL |
| `{}` | false | true | SQL NULL | SQL NULL |
| `{"v":null}` | true | false | Text `null` | SQL NULL |
| `{"v":"null"}` | true | false | Text `string` | Text `null` |
| `{"v":0}` | true | false | Text `number` | Text `0` |

For diagnostics, check existence or the JSON type alongside the extracted text.

### Parameters, arrays and changes

PostgreSQL clients bind values as parameters. The following query uses `M7` and `{"state":"run"}` for its two placeholders.

```sql
SELECT recorded_at, temp_c
FROM telemetry
WHERE machine = $1 AND payload @> $2::jsonb
ORDER BY recorded_at;
```

Drivers need the actual JSON types for prepared queries as well. The result description must report the types of `->`, `->>` and computed expressions correctly. JDBC clients [escape the question mark as `??`](https://jdbc.postgresql.org/documentation/query/) in a prepared statement. On the server the syntax remains `?`.

An array can expand into several rows. M7 has exactly one A4 alarm in this example.

```sql
SELECT t.machine, a.code, count(*) AS occurrences
FROM telemetry AS t
CROSS JOIN LATERAL jsonb_array_elements_text(t.payload->'alarms') AS a(code)
GROUP BY t.machine, a.code;
```

Updates to a relational source table are transactional. The following correction recomputes the projected value as 26. Rollback must revert the document and projection together.

```sql
UPDATE telemetry
SET payload = jsonb_set(payload, '{data,temperature}', '26'::jsonb)
WHERE machine = 'M7' AND recorded_at = '2025-01-01T00:01:00Z'
RETURNING temp_c;
```

**Writing to a native time series.** SQL clients can supply a typed document to a previously declared column through a standalone INSERT. In Line Protocol the field is a properly escaped string. MonsterDB validates the string as a document only when the target schema explicitly declares `JSON` or `JSONB`. Automatically created string fields remain text. This behavior extends the standard write path. Clients cannot supply derived columns directly.

When a time-series point is sent again, a supplied JSON field replaces the previous document in full. An omitted field retains its previous value and derived measurements. Use `jsonb_set` on a relational table for targeted path changes. Native time series accept replacement documents through inserts.

## Storage and query planning

1. **Write path.** The serving node validates input, normalizes `JSONB` and evaluates the declared projection before replication. The replicated command contains the document and its derived values as one atomic change. The schema identity includes the source column ID, path, target type and error policies. Allow only deterministic expressions over the current row.
2. **Buffer and Parquet.** The [columnar writer](../src/columnar.rs) uses [Arrow `arrow.json`](https://arrow.apache.org/docs/format/CanonicalExtensions.html) with UTF-8 and [Parquet's logical JSON type](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#json) over `BYTE_ARRAY`. `JSONB` uses deterministically serialized normalized JSON. Preserve the distinction between the SQL types in the catalog and file metadata. The PostgreSQL binary representation belongs to the wire protocol. Verify the actual Parquet footer annotation with an independent reader.
3. **Selective reads.** Filter time, machine and stored scalar values first. Evaluate several paths of a row in one parse where possible. Resolve versions before excluding rows based on mutable document contents. Statistics for an entire JSON text cannot establish the numeric range of a subfield.
4. **Indexes and compression.** Keep primary keys and series indexes scalar. Use a stored column first for frequently filtered JSON values. Add a secondary index when measurement supports it. Include extra bytes and write costs in the benchmark. New document keys create no automatic indexes.
5. **Schema evolution.** `ALTER TABLE … ADD COLUMN` computes the projection on existing data as one atomic backfill before publishing the new schema. The change must fit the 16 MiB replicated command limit. For a larger migration, create a new table and populate it in batches. Concurrent readers with a pinned snapshot retain the previous schema.

## Coverage and limits

1. The [data suite](../api/data.mjs) tests round trips, parameter types, path operators, existence, containment, `JSON_VALUE` and stored measurements through SQL and InfluxQL.
2. The [expression layer](../src/sql/json.rs) also handles the `LATERAL` array expansion shown above, targeted changes with `jsonb_set` and simple `JSON_QUERY` and `JSON_EXISTS` paths. Compare with [PostgreSQL JSON functions](https://www.postgresql.org/docs/current/functions-json.html) and [generated columns](https://www.postgresql.org/docs/current/ddl-generated-columns.html).
3. Full JSONPath, `JSON_TABLE`, a general document index and Parquet `VARIANT` remain options after benchmarking. Typical Grafana queries should work without them.

**Reference check.** The original examples ran against PostgreSQL 19.0 in [PGlite](https://pglite.dev/docs/). The [reference suite](../api/reference.mjs) now runs the six SQL blocks against MonsterDB and PostgreSQL 17.12. Rust tests check the physical Parquet annotations separately.
