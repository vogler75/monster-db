# Parquet files and merging

MonsterDB stores every table in ordinary Parquet files. This guide explains which kinds exist, which ones MonsterDB merges on its own and what you can merge yourself. It ends with an [example of two months](#example-60-values-per-second-for-two-months).

All files are in `tables` inside the data directory. A file is never changed after it was written. Merging writes new files and then deletes the old ones. The names are checksums of the contents, such as `00033b85…622f.parquet`, so they say nothing about the table or the day. To see the files of a table with their kind, period, rows and size, open it under **Databases** in the console and expand **Parquet files**.

## Kinds of files

| Kind | Contents | Created |
|---|---|---|
| **Checkpoint** | New rows of time series, and all rows of ordinary tables | By each checkpoint, every 30 seconds by default while data arrives |
| **Slice** | Older rows of time series that are no longer in the memory index | When the index reaches 75% of its limit |
| **Bulk** | Historical data from [bulk uploads](bulk-import.md) | One file per upload |
| **Archive** | Files of an attached read-only archive | Never written or merged by MonsterDB |

**Checkpoint or slice?** Both contain live data. The difference is in memory. MonsterDB keeps the key of every row in a checkpoint file in its [memory index](operations.md#memory-for-time-series). When the index fills up, the oldest rows move to slices, which queries search without the index. A table with little data can therefore stay without slices for weeks.

**One UTC day per file** is the default for time series, so each day with data has at least one file. With [monthly merging](#daily-or-monthly-files), finished days of a month share files. Checkpoint files still have one day each. Bulk files can span any period.

**Merged files keep their kind.** Merged checkpoint files are still checkpoint files, and merged slices are still slices.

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
| Checkpoint files of a finished day | No file has changed for 1 hour | One file, or several of up to 1,048,576 rows or 64 MiB |
| Slices, at any time | 8 neighbours have a similar size | One larger slice |
| Slices of a finished day | No file has changed for 1 hour | One slice |
| Small slices and checkpoint files beside a large slice | The day has not changed for 24 hours and has up to 4,194,304 rows | They join the large slice |
| Finished days of a table with [monthly files](#daily-or-monthly-files) | The day is one slice | Shared files of up to 128 MiB for the month |
| Bulk files | Never | |

- **Large days keep a few small files.** A finished day with many rows tolerates up to four small checkpoint files with late values. Above 4,194,304 rows, small slices with up to 10% of the rows also stay. Rewriting the whole day would cost more than these files.
- **A large slice has several files.** One file ends at 2,097,152 rows or 256 MiB.
- **An idle server** merges finished checkpoint files after the next write, because this work is part of a checkpoint.

## Daily or monthly files

Each time series has a setting for its finished days. The default is `day`. With `month`, MonsterDB also combines the finished days of each UTC month into shared files.

```sql
CREATE TIMESERIES TABLE readings (time TIMESTAMPTZ NOT NULL, sensor TEXT, value DOUBLE PRECISION)
  TIME time TAGS (sensor) WITH (merge_period = 'month');

ALTER TABLE readings SET (merge_period = 'month');
```

In the console, open the table and choose **Change** under **Table settings**. The setting applies from now on. It is not needed to [merge existing files yourself](#manual-merging).

1. New data is written as before, in small files of the current day.
2. When a finished day has not changed for an hour, it becomes one slice and leaves the memory index.
3. The slice joins the file of its month. This happens every day, so you do not have to wait for the end of the month. A file holds up to about 128 MiB, then the month gets another one.

| Table | Files per year with `day` | With `month` |
|---|---|---|
| Below 1 MB per day | 365 | 12 |
| 7 MB per day | 365 | about 24 |
| 28 MB per day | about 1,200 | about 85 |

- **Choose `month`** for many tables, or for small amounts of data over years. A query for a single day still reads only the part of that day.
- **Each day writes the current file again**, up to 128 MiB per table. Large tables gain little from this setting.
- **A late value, correction or deletion** first goes to a small file of its own. It joins the file of its month when that day has not changed for 24 hours. Until then, the old version is still in the large file, so other tools need [the version column](#read-the-files-with-other-tools).
- **Existing days** are combined in the background after you change the setting. Each node needs free space for the new files beside the old ones, about 128 MiB at a time.
- **Back to `day`** affects only new days. Files for a month stay.
- **Older versions cannot open the database any more** once a table uses `month`. Take a [verified backup](operations.md#backup-and-restore) first.

## Manual merging

Open the table in the console, expand **Parquet files** and look at **Merge now**. It lists the kinds of files that exist, with their number now and after merging. A year, month or day opened in the list limits the work to that period.

| Kind | What merging does | Choices |
|---|---|---|
| **Checkpoint files** | One file per finished day, or for a whole ordinary table, up to 1,048,576 rows and 64 MiB | |
| **Slices** | One slice per finished day, from its slices and checkpoint files | |
| **Bulk uploads** | Neighbouring uploads become larger files | File size from 64 to 512 MiB, and a new file per day, month or year |

Live data needs no manual work. Merge the first two only if you do not want to wait or want to combine the leftovers of a large day. Bulk uploads are the only files that always wait for you, usually once after an import. [Combine files manually](operations.md#combine-files-manually) describes the preview, progress, limits and the effect on older versions.

## Example: 60 values per second for two months

The numbers come from a simulation of the rules above with default settings, one table, no late values and about 240 bytes of index memory per row. The sizes assume about 5.5 bytes per row, as measured on a system with slowly changing values. Random values need more.

It matters how the 60 values are stored.

### One row per value

Sixty sensors each write one row per second, which gives 5.2 million rows per day. The index holds about 10 to 16 hours, so every day ends up in slices.

| Day | Files after two months |
|---|---|
| Today | 1 to 125 small checkpoint files, later also a few slices |
| Yesterday | A few slices, soon merged into a large one, and 3 checkpoint files that become slices by the afternoon. In the first hour after midnight UTC, its small checkpoint files are still there. |
| Each older day | 1 slice in 3 files of about 11, 11 and 6 MB. About every second day has one more small slice. |

At noon UTC the list looks about like this:

```text
2027-03-01  today        checkpoint  ~50 files   2.6 million rows
2027-02-28  yesterday    slice         3 files   4.8 million rows
                         checkpoint    3 files   0.4 million rows
2027-02-27               slice         3 files   5.2 million rows   28 MB
2027-02-26               slice         4 files   5.2 million rows   28 MB
...
2027-01-01               slice         3 files   5.2 million rows   28 MB
```

In total these are about 200 files with 1.7 GB for the older days. Today and yesterday add about 15 to 200 more, depending on the time of day. That number rises and falls during the day and **does not grow over the months**, while each older day adds 3 or 4 files. To remove the additional small slices as well, run **Merge slices** now and then.

### One row with 60 values

One device writes one row per second with 60 columns, which gives 86,400 rows per day. The index holds more than a month.

| Day | Files after two months |
|---|---|
| Today | 1 to 7 checkpoint files |
| Each of the last 4 to 6 weeks | 1 checkpoint file |
| Each older day | 1 slice |

In total these are about 65 files. This layout also needs less memory and disk space, because the time and tags are stored once for all 60 values.

### Without merging

A checkpoint every 30 seconds writes 2,880 files per day, or about 170,000 in two months.
