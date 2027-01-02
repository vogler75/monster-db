# Parquet files and merging

MonsterDB stores every table in ordinary Parquet files. This guide explains which kinds exist, which ones MonsterDB merges on its own and what you can merge yourself. It ends with an [example of two months](#example-60-values-per-second-for-two-months).

All files are in `tables` inside the data directory. A file is never changed after it was written. Merging writes new files and then deletes the old ones. The names are checksums of the contents, such as `00033b85…622f.parquet`, so they say nothing about the table or the day. To see the files of a table with their kind, period, rows and size, open it under **Databases** in the console, select **Storage** and expand **Parquet files**.

## Kinds of files

| Kind | Contents | Created |
|---|---|---|
| **Checkpoint** | New rows of time series, and all rows of ordinary tables | By each checkpoint, every 30 seconds by default while data arrives |
| **Slice** | Rows of time series that are no longer in the memory index | When a finished day is merged, or when the index reaches 75% of its limit |
| **Bulk** | Historical data from [bulk uploads](bulk-import.md) | One file per upload |
| **Archive** | Files of an attached read-only archive | Never written or merged by MonsterDB |

**Checkpoint or slice?** Both contain live data. The difference is in memory. MonsterDB keeps the key of every row in a checkpoint file in its [memory index](operations.md#memory-for-time-series). Slices are searched without the index. In short, a checkpoint file holds new data and a slice holds merged data. When the index fills up, the oldest rows of the current day can move to slices early.

**One UTC day per file** is the default for time series, so each day with data has at least one file. With [monthly merging](#daily-or-monthly-files), finished days of a month share files. Checkpoint files still have one day each. Bulk files can span any period.

**What merging creates:** live data of a time series becomes a slice. Ordinary tables have only checkpoint files, and merged bulk uploads stay bulk files.

### Read the files with other tools

Any Parquet reader can open all of these files. Checkpoint files and slices have three columns besides your own:

| Column | Meaning |
|---|---|
| `__mdb_key` | Internal key of the row |
| `__mdb_version` | Change that wrote the row. The highest one is current. |
| `__mdb_deleted` | Whether the row was deleted |

A corrected or deleted row can still be in an older file until a merge removes it. Use only the highest version of each row and skip deleted ones. Bulk files have only the columns of the table. [Export the table](export-import.md) if you want one clean file.

## Automatic merging

| Files | When | Result |
|---|---|---|
| Checkpoint files of the current day, or of an ordinary table | A checkpoint adds rows and there are more than 5 files and more than 2 per 32,768 rows, or many rows are old versions | As few files as possible |
| Slices, at any time | 8 neighbours have a similar size | One larger slice |
| Checkpoint files and slices of a finished day | No file has changed for 1 hour, and the day is [old enough](#when-a-day-is-merged) | One slice |
| Small slices and checkpoint files beside a large slice | The day has not changed for 24 hours and has up to 33,554,432 rows | They join the large slice |
| Finished days of a table with [monthly files](#daily-or-monthly-files) | The day is one slice | Shared files of up to 128 MiB for the month |
| Bulk files | Never | |

- **Very large days keep a few small files.** Above 33,554,432 rows, late values with up to 10% of the rows stay in files of their own. Rewriting the whole day would cost more than these files.
- **A large slice has several files.** One file ends at 33,554,432 rows or 256 MiB.
- **An idle server** merges finished days too.

### Watch the progress

Open a time series in the console. **Automatic merging** under **Table settings** in the **Storage** tab shows:

- the day or month that is being merged, with a progress bar
- how many finished days still wait for their turn
- new files that the next checkpoint takes into use. Until then the file list shows the old files.
- the last merge since the server started, and when the next day can be merged

In a cluster this is the work of the node you are connected to. Each node merges its own files. Clients read the same values with the GraphQL query `automaticMerge`.

## When a day is merged

A finished UTC day is merged about an hour after its last change. If values for past days often arrive late, let the table wait some days. Each day is then usually written only once.

```sql
ALTER TABLE readings SET (merge_after = '7 days');
```

- **The value** is a whole number of days from `'0 days'`, the default, to `'3650 days'`. With `'7 days'`, the last seven finished days keep their checkpoint files.
- **Both settings** can be used together, for example `WITH (merge_period = 'month', merge_after = '7 days')` when you create the table.
- **Waiting costs memory**, because the rows of checkpoint files stay in the memory index, about 250 bytes each. If the index reaches its limit, the oldest rows still move to slices early.
- **A manual merge ignores this setting.**
- **Older versions cannot open the database any more** once a table has a waiting time.

## Daily or monthly files

Each time series has a setting for its finished days. The default is `day`. With `month`, MonsterDB also combines the finished days of each UTC month into shared files.

```sql
CREATE TIMESERIES TABLE readings (time TIMESTAMPTZ NOT NULL, sensor TEXT, value DOUBLE PRECISION)
  TIME time TAGS (sensor) WITH (merge_period = 'month');

ALTER TABLE readings SET (merge_period = 'month');
```

In the console, open the table, select **Storage** and choose **Change** under **Table settings**. The setting applies from now on. It is not needed to [merge existing files yourself](#manual-merging).

1. New data is written as before, in small files of the current day.
2. When a finished day has not changed for an hour and is [old enough](#when-a-day-is-merged), it becomes one slice and leaves the memory index.
3. The slice joins the file of its month. This happens every day, so you do not have to wait for the end of the month. A file holds up to about 128 MiB, then the month gets another one.

| Table | Files per year with `day` | With `month` |
|---|---|---|
| Below 1 MB per day | 365 | 12 |
| 7 MB per day | 365 | about 24 |
| 28 MB per day | 365 | about 85 |

- **Choose `month`** for many tables, or for small amounts of data over years. A query for a single day still reads only the part of that day.
- **Each day writes the current file again**, up to 128 MiB per table. Large tables gain little from this setting.
- **A late value, correction or deletion** first goes to a small file of its own. It joins the file of its month when that day has not changed for 24 hours. Until then, the old version is still in the large file, so other tools need [the version column](#read-the-files-with-other-tools).
- **Existing days** are combined in the background after you change the setting. Each node needs free space for the new files beside the old ones, about 128 MiB at a time.
- **Back to `day`** affects only new days. Files for a month stay.
- **Older versions cannot open the database any more** once a table uses `month`. Take a [verified backup](operations.md#backup-and-restore) first.

## Manual merging

Open the table in the console, select **Storage**, expand **Parquet files** and look at **Merge now**. It lists the kinds of files that exist, with their number now and after merging. A year, month or day opened in the list limits the work to that period.

| Kind | What merging does | Choices |
|---|---|---|
| **Live data** | One slice per day, also for the current day. An ordinary table becomes one checkpoint file of up to 1,048,576 rows and 64 MiB. | |
| **Bulk uploads** | Neighbouring uploads become larger files | File size from 64 to 512 MiB, and a new file per day, month or year |

Live data needs no manual work. Merge it only if you do not want to wait or want to combine the leftovers of a very large day. Bulk uploads are the only files that always wait for you, usually once after an import. [Combine files manually](operations.md#combine-files-manually) describes the preview, progress, limits and the effect on older versions.

## Example: 60 values per second for two months

The numbers follow from the rules above with default settings, one table, no late values and about 240 bytes of index memory per row. The sizes assume about 5.5 bytes per row, as measured on a system with slowly changing values. Random values need more.

It matters how the 60 values are stored.

### One row per value

Sixty sensors each write one row per second, which gives 5.2 million rows per day. The index holds about 10 to 16 hours, so every day ends up in slices.

| Day | Files after two months |
|---|---|
| Today | 1 to 125 small checkpoint files, later also a few slices |
| Yesterday | 1 slice, about an hour after midnight UTC. Until then, its small files are still there. |
| Each older day | 1 slice in 1 file of about 28 MB |

At noon UTC the list looks about like this:

```text
2027-03-01  today        checkpoint  ~50 files   2.6 million rows
2027-02-28  yesterday    slice         1 file    5.2 million rows   28 MB
2027-02-27               slice         1 file    5.2 million rows   28 MB
...
2027-01-01               slice         1 file    5.2 million rows   28 MB
```

In total these are about 60 files with 1.7 GB for the finished days, plus 1 to 125 for today. The number for today rises and falls during the day, while each finished day adds one file.

### One row with 60 values

One device writes one row per second with 60 columns, which gives 86,400 rows per day.

| Day | Files after two months |
|---|---|
| Today | 1 to 7 checkpoint files |
| Each finished day | 1 slice |

In total these are about 65 files. This layout also needs less memory and disk space, because the time and tags are stored once for all 60 values.

### Without merging

A checkpoint every 30 seconds writes 2,880 files per day, or about 170,000 in two months.
