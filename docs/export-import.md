# Export and import tables

You can also [read existing Parquet files in place](external-parquet.md). An external table can be exported but cannot receive imports. Its exported rows have no primary key. To load them into a writable table, create that table with a key first.

`monsterdb export` writes tables to Parquet files. `monsterdb import` loads Parquet files into tables. Both connect to a **running** server, which keeps serving reads and writes. They work with ordinary tables and time series.

```powershell
monsterdb export --database lab --all --out backup
monsterdb import --database lab backup\readings.parquet
```

The default server is `http://127.0.0.1:8089`. Set `--server` or `MONSTERDB_SERVER` to the management address of your node, the one that serves the console. In a cluster any node works. The files are written and read where you run the command.

To save a whole database with all settings and views, use a [backup](operations.md#backup-and-restore).

## Export

| Option | Meaning |
| --- | --- |
| `--table NAME` | Table to export. Repeat it for several. |
| `--all` | Every table of the database |
| `--out DIR` | Directory for the files, by default the current one. Each table becomes `NAME.parquet`. |
| `--from`, `--to` | Inclusive start and exclusive end, as a UTC date or timestamp |
| `--time-column NAME` | Timestamp column for the range of an ordinary table |

Each file is a consistent snapshot of its table. Several tables are exported one after another, so writes in between can be in one file and not in an earlier one.

An existing file is never replaced. A file appears under its name only when it is complete. Rows are in storage order, not sorted. For one file sorted by time use the [time-range export](management.md#export-a-time-range) in the console.

## Import

| Option | Meaning |
| --- | --- |
| `--table NAME` | Destination table. By default the name stored in the file. |
| `--existing fail` | Stop when a row with the same key exists. This is the default. |
| `--existing skip` | Keep the stored row |
| `--existing replace` | Overwrite the stored row. A time series keeps fields that the file lacks. An ordinary table needs every column in the file. |

**Missing table.** An exported file contains its table definition, so the import creates the table with the same columns, keys, tags and generated columns. For files from other programs create the table first. In active/active mode only the catalog owner can create tables.

**Interrupted import.** Rows are committed in batches of up to 50,000. After an error, earlier batches stay. Repeat the command with `--existing skip` to load the rest.

**Files from other programs.** Columns match by exact name. The file may omit optional columns, but it cannot have columns the table lacks. Values are converted only if they fit. Text is accepted for timestamps, and a timestamp without a time zone counts as UTC. Lists, structures and binary columns are not supported. Generated columns are calculated again.

**Large histories.** Every row passes through the normal write path. For hundreds of millions of measurements the [native loader](bulk-import.md) stores whole files and is faster. Time ranges loaded that way are closed, so `import` cannot write into them.

Measurement mappings of ordinary tables, Influx database names and SQL views are not part of the files.

## Sign in

A local profile needs no login from the same computer. Otherwise an administrator account is required.

- **Access token:** set the environment variable `MONSTERDB_TOKEN`.
- **Password:** add `--user NAME`. The command asks for the password, or reads it from `MONSTERDB_PASSWORD`.
- **TLS:** use an `https://` address. Add `--ca FILE` if the server certificate comes from your own authority.

Without TLS the credentials and data are not encrypted.
