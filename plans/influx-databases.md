# Influx database names

**Status** — Implemented. The guide is [Influx database names](../docs/architecture.md#influx-database-names). Open: the comparison of options 1 and 2 on SCADA history.

**Goal** — Let an Influx database name point to a MonsterDB database, as today, to one table that holds many measurements, or to a read-only SQL query over existing tables. Influx clients query all three in the same way.

## Three options

| | Option 1: database | Option 2: table | Option 3: query |
| --- | --- | --- | --- |
| The Influx name points to | A MonsterDB database | One table in a MonsterDB database | A `SELECT` in a MonsterDB database |
| Access | Read and write | Read and write | Read only |
| A measurement is | A table | A value in the column `measurement` | A value in the result column `measurement` |
| First write of a new measurement | Creates a table, as today | Adds rows to the shared table | Rejected |
| Influx tags | Tag columns, as today | Tag columns, as today | Text columns of the result |
| Influx fields | One typed column each, as today | One column per kind of value, see [values](#values) | Same column names as option 2 |
| Good for | Measurements with different fields, separate imports | Many small measurements with the same fields, such as SCADA tags | Existing tables of any structure |

### Option 1: a database

This stays the default. Every MonsterDB database is an Influx database of the same name and needs no setup. A second name for it is optional:

```sql
CREATE INFLUX DATABASE plant_old ON DATABASE scada;
```

### Option 2: a table

Run this in the MonsterDB database that will hold the table:

```sql
CREATE INFLUX DATABASE plant ON TABLE plant_data;
```

If `plant_data` does not exist, the same commit creates it in this layout:

```sql
CREATE TIMESERIES TABLE plant_data (
    time TIMESTAMPTZ NOT NULL,
    measurement TEXT NOT NULL,
    value DOUBLE PRECISION,
    value_text TEXT
) TIME time TAGS (measurement);
```

Append `TAGS ("Type", site)` to create further tags at once. `measurement` is the first tag, so rows of one measurement are stored together. An existing time-series table is accepted if its first tag is a required text column named `measurement`.

`DROP INFLUX DATABASE plant` removes the name and keeps the table. `DROP TABLE` is refused while a name points to the table.

### Option 3: a read-only query

The query maps existing tables to the layout of option 2. It copies no data, and new rows appear at once.

```sql
CREATE INFLUX DATABASE machines_ro AS
SELECT l.recorded_at AS time,
       l.sensor AS measurement,
       m.site,
       l.reading AS value,
       l.state AS value_text
FROM sensor_log AS l
JOIN machines AS m ON m.id = l.machine_id;
```

The current SCADA table needs no new import to be read this way:

```sql
CREATE INFLUX DATABASE scada_ro AS
SELECT time, tag AS measurement, type, value FROM readings;
```

The name and type of each result column decide its role:

| Result column | Role |
| --- | --- |
| `time`, `TIMESTAMPTZ` | Required. The time of the point. |
| `measurement`, `TEXT` | Required. The measurement name. |
| Any number | Number field of that name. Integers and decimals are read as floats. |
| `<field>_text`, `TEXT` | Text field `<field>` |
| `<field>_bool`, `BOOLEAN` | Boolean field `<field>` |
| Any other `TEXT` | Tag |
| Anything else | Rejected when the name is created. Cast or leave out the column. |

At least one field is required. Values follow the same [rules for reading](#values) as in option 2.

- **Allowed** — One `SELECT` over tables of the same MonsterDB database, with joins, expressions, `CAST`, JSON functions, `CASE` and `UNION ALL`. The mounted Parquet archive works too. `SELECT *`, parameters and system catalogs are rejected.
- **Several tables** — Combine them with `UNION ALL` and a constant name, such as `SELECT time, 'pressure' AS measurement, bar AS value FROM pressure_log`.
- **Skipped rows** — Rows without a time, a measurement or any field value do not appear. An empty tag counts as absent.
- **Duplicates** — Nothing guarantees one row per time and tag set. All rows are returned and counted. Add a tag or aggregate in the query if that matters.
- **Writes** — `/write` returns an error that names the database as read-only.
- **Dependencies** — `DROP TABLE` is refused while a query uses the table.
- **Changes** — Drop the name and create it again. The data is not affected.

## Example

These lines go to `POST /write?db=plant`:

```text
Meter_Input.Watt,site=A value=812.5 1735689600000000000
Door.State,site=A,floor=2 value="OPEN" 1735689600000000000
```

They become two rows in `plant_data`:

| time | measurement | site | floor | value | value_text |
| --- | --- | --- | --- | ---: | --- |
| 2025-01-01 00:00:00 | Meter_Input.Watt | A | NULL | 812.5 | NULL |
| 2025-01-01 00:00:00 | Door.State | A | 2 | NULL | OPEN |

An Influx client reads both through the same field:

```sql
SELECT mean("value") FROM "Meter_Input.Watt" WHERE time > now() - 1h GROUP BY time(1m), "site"
SELECT last("value") FROM "Door.State"
```

## Tags

- A new tag adds a nullable text column on its first write, as today. It becomes part of the point key.
- Measurements share a tag column of the same name. A row has NULL for tags it does not use, and NULL tags take no space in the key.
- `SHOW TAG KEYS`, `SHOW TAG VALUES` and `GROUP BY *` return only the tags used by the selected measurement.
- The column `measurement` is never shown as a tag. A client tag of that name is rejected.
- A name used as a tag in one measurement and a field in another is rejected with an error that names both. With separate tables this was possible.

## Values

One Influx field can hold a number in one measurement and text in another. In a shared table each kind of value has its own column:

| Written value | Column | Note |
| --- | --- | --- |
| `value=1.5`, `value=2i`, `value=2u` | `value DOUBLE PRECISION` | Integers beyond 2^53 are rejected, not rounded. |
| `value="ON"` | `value_text TEXT` | |
| `value=true` | `value_bool BOOLEAN` | |

The rule is the same for every field name. `status="ok"` goes to `status_text`. Columns other than `value` and `value_text` are added on first use. The order of the first writes does not change the layout.

- **Overwriting** — A point holds one value per field. Writing text to a point that had a number sets the number to NULL. Omitted fields keep their value, as today.
- **Reading** — `SELECT value` uses the first kind that the measurement has in the selected time range, in the order number, text, Boolean. This is the InfluxDB order for mixed types.
- **Functions** — `mean`, `sum`, `min`, `max`, `spread` and `stddev` use the number column.
- **Mixed measurements** — `value::float`, `value::string` and `value::boolean` select a kind explicitly.
- **Conditions** — `"value" = 'ON'` compares the text column and `"value" > 5` the number column.
- **Discovery** — `SHOW FIELD KEYS` lists `value` once per kind the measurement has. The suffixes stay internal to SQL.

Integers read back as floats. Option 1 keeps integer columns.

## Implementation

1. **Catalog** — Store the names in the MonsterDB database that owns them, with the table and a revision. Put them in checkpoints, backups and both state fingerprints. Creating a name and its table is one replicated change. A name must not match another Influx name or MonsterDB database, in either order of creation. It may equal the database that owns it and then takes precedence, so `scada` can point to a table in `scada`. Extend the parser in [syntax.rs](../src/sql/syntax.rs) and [engine.rs](../src/engine.rs).
2. **Name lookup** — Resolve the `db` parameter in one function for `/write`, `/query` and query jobs. Check permissions against the real MonsterDB database, including passwordless access. `SHOW DATABASES` adds the names the user may read. A name grants no access of its own.
3. **Queries** — In [influx/mod.rs](../src/influx/mod.rs), build one measurement view per value of `measurement`. Each view hides that column and adds the equality filter in [fusion.rs](../src/influx/fusion.rs). `FROM` with a literal name needs no list of measurements. Each table records which columns every measurement has used, so lists and wildcards need no scan.
4. **Kind of a field** — Look for one non-NULL value of each kind within the query's time range. Skip row groups by their NULL counts. The recorded columns already exclude kinds that a measurement never had.
5. **Writes** — In [ingest.rs](../src/ingest.rs), bind all lines of a request to the shared table, add the measurement and choose the column by kind. Set the other columns of the field to NULL explicitly.
6. **Read-only query** — Store the SQL text, the result columns with their roles, and the tables it uses. Plan it before the commit, with the same read-only checks as [query.rs](../src/sql/query.rs), and only store it if the columns fit the layout. For each request, plan it on the pinned read view, check the columns again and put the InfluxQL filters and aggregates on top. `Measurement` in [joined.rs](../src/sql/joined.rs) holds a table today and must also accept such a plan. Steps 3 and 4 then work for options 2 and 3 alike. The existing timeout, memory and row limits apply.
7. **New columns after a bulk import** — Today a table with bulk history cannot get a new column. In a shared table one new tag would then block a measurement for good. Allow added nullable columns and read them as NULL from older segments, as live segments already do. This affects [bulk.rs](../src/bulk.rs) and the tag index.
8. **Importers** — Both scripts sort by tags and then time within each segment, so a query for one measurement can skip most row groups. [import_events.py](../scripts/import_events.py) replaces the import into one table per SCADA tag. It fills `value` and `value_text`, so text of mostly numeric tags is no longer lost.

No compatibility with older data directories, commands or table layouts is required.

## Limits of a shared table

- **Sealed ranges** — A bulk import seals its time range for all measurements. Import all measurements of a period together. Live data of one measurement blocks the import of that period for all. Load history first, then start live writes after its end.
- **Long queries on one measurement** — They open every segment in the time range. A table per measurement opens only its own. Measure this before moving production data.
- **Column count** — All measurements together can use 1024 columns.
- **Active/active** — Create the name and all columns on the catalog owner first, as for tables today.
- **PromQL** — Metrics are named after the shared table, such as `plant_data_value{measurement="Meter_Input.Watt"}`. Influx names do not apply.

## Limits of a read-only query

- **Speed depends on the query** — A time range, measurement or tag filter reaches the storage only if the result column is a plain column of a table. With `to_timestamp_millis(ts) AS time` every request reads the whole table. Filters also stop at `LIMIT`, window functions and most aggregates.
- **Lists can be slow** — `SHOW MEASUREMENTS` and `SHOW TAG VALUES` need the distinct values of a column. They scan the result, and Grafana sends them often. Prefer option 2 for large data.
- **Active/active** — Create the name on the catalog owner.
- **PromQL** — Influx names do not apply.

## Not part of this change

Writing through Influx to a table of another layout. A SQL view that other SQL queries can use. Stored or cached results of a query. Existing [measurements on SQL tables](../docs/architecture.md#existing-sql-tables-as-measurements) keep working in option 1.

## Tests

- **Same answers** — Load the same lines through options 1 and 2 and compare every supported `SELECT` and `SHOW` statement. Allow only the documented integer difference.
- **Values** — Each kind, a change of kind on one point, omitted fields, mixed measurements, casts and integers around 2^53.
- **Tags** — Absent tags, new tags after live writes and after a bulk import, role conflicts and a client tag named `measurement`.
- **Names** — Collisions in both orders, dropped names, tables and databases, and access with accounts limited to one database.
- **Read-only query** — Rename the columns of an option 2 table with a query and compare every answer with option 2. Add an ordinary table, a join, `UNION ALL`, duplicates, NULL and empty tags, each rejected column type, writes and `DROP TABLE`. Check in the query plan that time and measurement filters reach the scan.
- **Durability** — Restart, snapshot, backup and restore, and equal fingerprints on all nodes.
- **Benchmark** — SCADA history in a table per tag and in one shared table. Compare file count, disk size, startup, one hour and one year of a single tag, and `SHOW MEASUREMENTS`.
- **Grafana** — Measurement, field and tag selection, and one dashboard that works on all three options unchanged.

Update [ingestion](../docs/ingestion.md), [bulk import](../docs/bulk-import.md), [architecture](../docs/architecture.md) and the [InfluxDB profile](../docs/compatibility.md#influxdb-18-profile).

## Done when

An Influx client can write and query `plant` without knowing it is one table and read existing tables through a query, databases without a mapping keep one table per measurement, and the benchmark results state when to choose each option.
