# Native Parquet import

Use the [loader](../scripts/import_parquet.py) for historical time-series data. Each POST is one independently committed, immutable segment. The leader replicates the bytes through Raft. Each node stores its own checksummed copy. The source files can go offline after verification.

For ordinary tables, smaller amounts of data and files written by `monsterdb export`, use the [import command](export-import.md). It needs no Python and works with live data.

## Existing table

Run this SQL once in database `lab` on a disposable node. The second timestamp is an ordinary field.

```sql
CREATE TIMESERIES TABLE weather (
  temperature REAL,
  station TEXT,
  observed TIMESTAMPTZ NOT NULL,
  received TIMESTAMPTZ,
  rainfall DECIMAL(9,2)
) TIME observed TAGS (station);
```

From the repository root with PyArrow and psycopg 3 installed, use the local-test profile on ports 18081 (PostgreSQL) and 18083 (admin). Override with `--port` and `--admin-port` as needed. The Python CLI uses loopback HTTP and passwordless PostgreSQL. For secure nodes use an authenticated HTTPS client with a trusted CA and the raw contract below.

```powershell
$load = @("weather.parquet", "--database", "lab", "--table", "weather", "--time", "ts", "--map", "sensor=station", "--limit", "50000")
python scripts/limited.py 512 import_parquet.py @load --resume --save-schema weather.json --dry-run
python scripts/limited.py 512 import_parquet.py @load --schema weather.json --dry-run
python scripts/limited.py 512 import_parquet.py @load --resume
```

The Windows launcher sets a 512 MiB job limit. Elsewhere run `python scripts/import_parquet.py` with the same loader arguments. Keep batches small for wide rows. Source names are case-sensitive. Here `ts` supplies `observed` and `sensor` supplies `station`. Other columns match by name. Repeat `--map SOURCE=TARGET` for additional aliases. Missing optional columns become NULL. Explicit mappings, required columns and all generated fields must be present. Extra input columns are ignored.

`--resume` reads ordered columns and generated projections from the live GraphQL catalog. It never creates or alters a table. The first command saves the table object including decimal precision and scale. The second works entirely offline. A dry run checks mapping, conversion, point keys and serialization. Server validation and overlap checks still apply to actual writes. Use the updated server for catalog reads.

## Tagless table

For a new table, omit `--resume`. Supply the source time and one or more fields. No tags means one point per timestamp.

```powershell
python scripts/limited.py 384 import_parquet.py switches.parquet --database lab --table switches --time tick --epoch ms --field enabled --limit 10000
```

Create mode names the time column `time`, requires each repeated `--tag` to be present and nonempty, and infers nullable Boolean, signed integer, double, text or timestamp fields. For other types, nullable tags or a different layout, create the destination with SQL first. For example, a required Boolean with time last is `CREATE TIMESERIES TABLE flags (ok BOOLEAN NOT NULL, stamp TIMESTAMPTZ NOT NULL) TIME stamp`. Use `--resume --map enabled=ok --time tick --epoch ms` with that table.

## Native layout

One Parquet file must match the table's column names, declaration order, nullability and Arrow field metadata exactly. Encode the Arrow schema in the file. The loader reorders incoming columns. Raw POST callers must do so themselves.

| Catalog type | Arrow type |
| --- | --- |
| BOOLEAN | bool |
| INT32, INT64, UINT64 | int32, int64, uint64 respectively |
| FLOAT32, FLOAT64 | float32, float64, finite |
| TEXT | utf8, no NUL |
| TIMESTAMP_NS | timestamp[ns, tz=UTC] |
| DECIMAL | decimal128(decimalPrecision, decimalScale) |
| JSON, JSONB | utf8 with the three metadata entries below |

For documents set `ARROW:extension:name` to `arrow.json`, `ARROW:extension:metadata` to the empty string and `monsterdb.type` to the exact catalog type. JSON must be valid. JSONB must already have MonsterDB's canonical representation. Use exact decimal values or strings. Use timezone-aware timestamps, ISO strings with offsets or integer ticks with `--epoch s|ms|us|ns`. The epoch option applies to all integer timestamp sources. Only the TIME role sets segment bounds.

Supply every stored generated field in the source, including explicit NULLs. For example, for `amount BIGINT GENERATED ALWAYS AS (JSON_VALUE(doc,'$.n' RETURNING BIGINT)) STORED`, export the stored value from a staging table or use the same MonsterDB SQL expression with the declared empty/error policies. A row with `{"n":7}` needs integer 7. A missing path with NULL ON EMPTY needs SQL NULL. The server validates documents and recomputes projections before committing the original bytes. Any mismatch rejects the file.

## Raw requests and retries

```powershell
$url = "http://127.0.0.1:18083/bulk?db=lab&table=weather"
curl.exe --fail-with-body $url
curl.exe --fail-with-body -H "Content-Type: application/octet-stream" --data-binary "@weather-native.parquet" $url
curl.exe --fail-with-body $url
```

URL-encode database and table names. Both methods require a cluster administrator on the admin listener. For TLS supply the HTTPS URL, CA and bearer credential. GET returns total rows, index and runs with inclusive start/end nanoseconds, segment hash and row count. POST returns SHA-256 `hash`, `affected` and `index`. Compare the digest against the exact upload bytes. An identical POST affects zero rows. The loader only skips an existing run when digest, bounds and count all match. After a timeout, retry with the same files in the same order, PyArrow version, options, row limit and batch size. Earlier successful uploads remain committed.

A file seals its entire inclusive time range across all tags, including gaps. Different bytes overlapping any sealed range or live point fail. New live points immediately outside the boundaries remain legal. Split the source into disjoint windows before loading. Changed data inside a sealed window requires a separate target.

A table with bulk history accepts new optional columns and tags. Earlier segments return NULL for them. A new required or generated column is rejected.

In a [shared table](architecture.md#influx-database-names) the sealed range applies to all measurements. Import all measurements of a period together, and start live writes after the end of the history.

Each upload is stored as one file. After an import with many small uploads, a cluster administrator can [merge them into fewer Parquet files](operations.md#combine-files-manually) on each node. This changes neither the response of GET nor the sealed ranges, and a repeated upload still affects zero rows. Earlier versions cannot open merged uploads, so keep a [verified backup](operations.md#backup-and-restore) if you may need to go back.

## Duplicate policies

The loader groups rows by the destination TIME and every TAG after mapping and conversion. Without tags, equal timestamps are duplicates. Files are read in command-line order, then by row position within each file. A later row with a different tag is a separate point.

| `--duplicate-policy` | Result per matching key |
| --- | --- |
| `last` (default) | Keep the entire last row, including its NULLs. |
| `first` | Keep the entire first row. |
| `merge` | Keep the last non-NULL value of each field. All-NULL fields stay NULL. |
| `reject` | Fail the batch if a key repeats, even when both rows are identical. |
| `preserve` | Keep every row by assigning a sequence tag starting at 1 per key. |

For example, importing `(power=10, note='warm')` followed by `(power=12, note=NULL)` at the same time and tags produces `(12, NULL)` by default. With `--duplicate-policy merge` the result is `(12, 'warm')`. A document is one field. Its generated projections come from the same selected row, even if a projection is NULL. With `--preserve-nonfinite` a nonfinite label and its numeric field are selected together.

```powershell
python scripts/limited.py 512 import_parquet.py @load --resume --duplicate-policy merge --dry-run
```

`--duplicate-policy preserve` uses `seq` by default. Choose a different name with `--duplicate-tag occurrence`. Supplying `--duplicate-tag` alone still selects preserve. In create mode the loader adds the tag. For existing tables it must already be an unmapped text tag reserved for numbering. To keep sequence values already present in the input, map the tag normally and omit both preservation options.

The loader reports resolved duplicates before upload. `--limit` counts input rows. The selected policy applies only to rows in this import, before payload splitting. It cannot replace committed data or reopen sealed ranges. Repeat the same policy for retries. Raw uploads still require unique point keys.

## Limits and ordering

- The server accepts unsorted rows, 1–600,000 per file, up to 8 MiB per request, 128 MiB of uncompressed row groups and a 96 MiB key budget. Each encoded key is limited to 16 KiB.
- Point identity uses the time and all present tags. Null tags are absent. Empty tag strings fail. The server rejects duplicate keys in a submitted Parquet payload, even across row groups.
- Supply the loader with time-ordered files and compatible source types. It sorts each batch by tags and then time, so a query for one series reads few row groups. It carries its final timestamp across batch and file boundaries. Use `--duplicate-tag seq` to generate a text tag numbered from 1 per matching time and remaining tags in input order. See [both SCADA layouts](scada-import.md#generic-native-import).
- The loader defaults to 50,000 input rows and splits oversized payloads only between timestamps, targeting at most 7 MiB compressed. A timestamp group exceeding `--batch-rows` requires a larger batch. A group that cannot fit a request must be reduced or repartitioned into separate tables. Choose a row limit ending at a complete timestamp if you plan to append later.

## Verification

Build the release server and the cluster harness first. Tests use synthetic data in temporary directories, starting at port 24350. Use `--port` to choose another free range.

```powershell
cargo build --locked --release --bin monsterdb
cargo build --locked --manifest-path tests/cluster/Cargo.toml
python scripts/limited.py 384 test_import_parquet.py
python -m pip install PyYAML
python scripts/limited.py 1280 test_bulk_server.py
```

On Windows add `--before .local/bulk-before.exe` to the last command with a saved pre-change executable to reproduce the [comparison](benchmarks.md#native-parquet-import). It also checks that the current server can reopen the old segments without migration. The [TLS suite](../api/secure.mjs) exercises permission checks separately.
