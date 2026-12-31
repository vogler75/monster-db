# MonsterDB benchmark results

[Home](../README.md) · [Test instructions](testing.md) · [Raw reports](../tests/evidence/)

## InfluxQL on DataFusion, December 25, 2026

Before migration, a test-only prototype translated parsed InfluxQL into DataFusion expressions. The comparison used the SCADA inventory at index 10,479 with 2,616,735,926 readings in 10,472 immutable Parquet segments. Each query read a time range ending at 2026-12-25 00:00 UTC, exclusive. The meter was `Meter_Input.Watt`. All-tag cases grouped by `tag` and time. All cases used `fill(null)`.

| Range and grouping | Aggregates | Output rows | Former engine | DataFusion median | Speedup |
|---|---|---:|---:|---:|---:|
| 1 hour, one meter, 5 min | Mean | 12 | 1.83 ms | 3.62 ms | 0.51× |
| 1 day, one meter, 5 min | Mean | 288 | 23.37 ms | 19.98 ms | 1.17× |
| 7 days, one meter, hourly | Mean, min, max, count | 168 | 133.02 ms | 73.14 ms | 1.82× |
| 1 day, all tags, hourly | Mean | 3,528 | 1,434.60 ms | 57.91 ms | 24.77× |
| 7 days, all tags, hourly | Mean | 25,536 | 10,095.58 ms | 314.19 ms | 32.13× |
| 30 days, all tags, daily | Mean | 4,830 | 42,166.20 ms | 1,383.73 ms | 30.47× |

All six comparisons passed. Grouping by tag showed the largest gain. For the one-hour meter query the prototype added 1.79 ms. The one-day meter measurements overlapped across runs. These are warm, single-query measurements on bounded windows. Concurrent dashboards, cold starts and full-history scans remain unmeasured.

Both paths run in one release test process against the same table. Timings cover InfluxQL parsing through result series construction, including a new DataFusion context and plan per query on the prototype path. They exclude inventory retrieval, startup checksum verification, HTTP, JSON serialization and rendering. One warm-up pair precedes five measured pairs with alternating execution order. Each pair is checked for equal series names, tag sets, fields, types, timestamps, nulls and values. Floating-point comparisons allow an absolute error of 1e-8 plus 1e-9 times the larger magnitude.

The former executor converted Arrow batches to owned rows and constructed tag maps per point. [InfluxQL execution](../src/influx/fusion.rs) now uses the SQL provider and DataFusion for data queries. The previous executor and its side-by-side benchmark have been retired. The numbers above describe the original experiment. See [SCADA](scada-import.md) for a bounded sample and live cross-protocol checks.

## Raft commit position on 0.7.0, December 31, 2026

[Issue #12](https://github.com/vogler75/monster-db/issues/12) asked how much it costs to sync Raft's commit position separately. Before the change, with one client, the leader spent 1.00 ms (35.9%) per standalone insert on this step, 1.34 ms (23.6%) with three voters and 1.84 ms (6.5%) in a strict active/passive pair. These are medians across five runs. Each percentage is the share of elapsed client time spent in the leader's `redb` commits that saved only the position. The timer includes redb bookkeeping and the flush. Concurrent requests can share a batch and overlap other work.

For 2,000 inserts from one client, the number of immediate redb commits fell from 4,000 to 2,000 on the standalone node and from 12,000 to 6,000 across three voters. The standalone node saves the position with the append. A majority cluster saves the latest confirmed position with the next append and waits for Raft to resolve the remaining tail on restart. Both members of the strict pair kept 4,000 immediate commits each. Saving the position before applying entries allows the passive to recover its last readable state while disconnected.

Each run used fresh servers communicating over loopback on one Windows x64 host (Core i5-1240P, 63.6 GiB RAM, Node 24.21.0). Each case warmed up with 128 single-row PostgreSQL autocommits, then timed 2,000 more on the leader without checkpoints. The two builds ran in alternating order over five pairs of runs. Latencies are medians of the five per-run p50 / p95 / p99 values in milliseconds. Throughput is the median and range in commits/s. The last column compares the medians.

| Mode | Clients | Before, ms | After, ms | Before, commits/s | After, commits/s | Change |
|---|---:|---:|---:|---:|---:|---:|
| Standalone | 1 | 2.57 / 4.18 / 4.98 | 1.55 / 2.78 / 3.54 | 355.5 (346.2–358.4) | 576.5 (532.8–613.4) | +62.2% |
| Standalone | 8 | 8.64 / 13.18 / 15.30 | 6.73 / 10.95 / 13.44 | 906.1 (880.5–925.3) | 1137.5 (1080.8–1153.3) | +25.5% |
| Three voters | 1 | 5.34 / 7.94 / 9.01 | 4.01 / 6.22 / 7.24 | 174.8 (172.5–176.9) | 229.4 (219.3–233.3) | +31.3% |
| Three voters | 8 | 17.38 / 23.47 / 26.96 | 13.16 / 18.14 / 20.78 | 451.3 (434.9–458.3) | 595.5 (584.9–608.6) | +32.0% |
| Strict pair | 1 | 30.55 / 33.46 / 45.56 | 30.69 / 33.22 / 45.08 | 35.2 (33.6–36.4) | 35.0 (34.0–36.1) | -0.8% |
| Strict pair | 8 | 19.18 / 26.96 / 33.35 | 19.51 / 31.10 / 33.88 | 395.4 (393.9–405.6) | 386.4 (377.7–401.5) | -2.3% |

The strict pair had a higher p95 with eight clients, so we repeated that case for ten more pairs of runs on fresh servers, alternating build order. Throughput was lower in eight of the ten comparisons. The median fell from 403.88 to 392.85 commits/s (−2.7%). Median p95 rose from 25.37 to 28.18 ms, with overlapping ranges of 24.34–30.70 and 24.41–31.62 ms. Both builds kept the separate sync for this mode. The measurements do not identify the cause of the slowdown.

After testing each configuration, the benchmark killed the server processes, restarted them and verified every key on every node. All 160,000 timed inserts across both builds and the additional runs survived. These tests cover process crashes on shared storage. Disk hardware, operating system and network latency can change the results.

To reproduce these measurements, build the [measurement baseline](https://github.com/vogler75/monster-db/commit/a2d16d9ef6da74fabb2c9b7398a660375a15e97c) (`a2d16d9`, based on `68695e5`) and the revision containing this report separately with `cargo build --locked --release --features test-controls --bin monsterdb`. Set `MONSTERDB_BIN` to each executable, run [`node api/bench-commit.mjs`](../api/bench-commit.mjs) and save `.local/bench-commit.json` before the next run. Add `--pair-concurrent` for the extra eight-client strict-pair case, which writes `.local/bench-commit-pair.json`. The [raw reports](../tests/evidence/commit-position-070.jsonl) include executable hashes and per-node sync counts and times.

## Live time slices and checkpoint files

Select an optimized binary built with `--features test-controls` in `MONSTERDB_BIN`. Run each command separately from the repository root. Each creates fresh loopback servers under `.local`. The two standard commands also run in the benchmark suite. Add `--quick` for a smoke test with smaller inputs.

| Command | Workload |
|---|---|
| `node api/bench-slices.mjs` | Send 5,000 points per HTTP request to 1,000 series. The default writes 2,000 ticks per series on each of three UTC days as quickly as possible. Set `MDB_DAYS`, `MDB_TICKS` (a multiple of five), and optionally `MDB_RATE` in points per wall-clock second. |
| `node api/bench-slices.mjs --recent` | Write at 10,000 points/s for a minute, advancing event time by 100 ms per tick. Time the latest timestamp of one tag, a five-second count for one tag and a two-second count across all tags in the second half. |
| `node api/bench-checkpoints.mjs` | Write five batches of 100,000 points in one UTC partition. Then update all 100,000 keys of an ordinary table five times, checkpoint 20,000 rows with 3 KiB each of text and JSON data, restart and verify counts. Separately time a lagging voter's snapshot installation. |

Set `MDB_INDEX_MIB` for either slice workload. The standard run uses 64 MiB. Setting it to 1024 omits the option and checks the server default. Index peaks come from one-second server metrics and can miss short spikes. The multi-day run queries one tag on the first day before and after aging the stopped lab's Parquet files by two hours to exercise the settling rule. Inspect the reported file counts. A large or uneven range can still occupy several files.

Reports are written to `.local/bench-slices-<MiB>.json`, `.local/bench-recent-<MiB>.json` and `.local/bench-checkpoints.json`. Save each report before repeating a run. For an upgrade check set `MDB_UPGRADE_BIN` to the new executable during the old run. This reopens the stopped node with the same configuration and data. For the comparison across `d7b8f97`, apply just that commit's changes to `src/scan_stats.rs` and `src/storage.rs` on its parent to collect identical publication counters. Verify different binary hashes before comparing.

The checkpoint benchmark sets the node flush threshold to 128 MiB and checks for unexpected automatic checkpoints. Parquet syncs count calls per newly published file (two on Windows, three on Unix). Process I/O includes other storage activity. Peak resident memory and directory sizes are sampled at 20 ms intervals plus collection time. Snapshot time includes reconnection and waiting for the follower's checkpoint index.

### Checkpoint comparison, December 31, 2026

Three runs per revision on Windows x64, Core i5-1240P, 63.6 GiB RAM, Node 24.21.0. Both optimized binaries report 0.6.0. Run order was old/new, new/old, old/new. Each query ran 51 times per run. Values are medians across the three runs, using each run's p50 and p95 for queries. Per-checkpoint medians pool all 15 checkpoints of each kind.

| Measurement | 387cec8 | d7b8f97 |
|---|---:|---:|
| Parquet files / syncs per checkpoint | 4 / 8 | 1 / 2 |
| Parquet bytes per checkpoint | 315,335 | 312,668 |
| Files / syncs for 500,000 points in one day partition | 20 / 40 | 5 / 10 |
| Parquet bytes for the partition | 1,597,886 | 1,584,551 |
| Process bytes written during those checkpoints | 1,764,926 | 1,751,591 |
| Checkpoint time / sampled peak RSS for the five checkpoints | 223 ms / 176 MiB | 192 ms / 171 MiB |
| Checkpoint after updating every key | 185 ms | 152 ms |
| Directory bytes after five full-table updates | 11,324,721 | 11,307,288 |
| Large text and JSON checkpoint time / peak RSS | 1,033 ms / 391 MiB | 1,069 ms / 385 MiB |
| Large text and JSON files / Parquet bytes | 1 / 92,938,875 | 2 / 92,941,126 |
| Single value, p50 / p95 | 3.15 / 4.65 ms | 3.06 / 4.96 ms |
| One tag over five seconds, p50 / p95 | 3.88 / 5.34 ms | 3.47 / 5.29 ms |
| All tags over five seconds, p50 / p95 | 26.66 / 32.34 ms | 24.64 / 33.42 ms |
| Restart through readiness | 1,242 ms | 1,237 ms |
| Snapshot catch-up, 100,000 points | 688 ms | 669 ms |

Keep the larger file limit. The numeric workload wrote 75% fewer files with fewer bytes and shorter checkpoints in every run. The wide-row checkpoint split in two and wrote 2,251 extra bytes. The directory stayed between 10 and 15 MiB after each update round. All three old directories opened directly on the new binary and passed the count and update checks. Query medians did not regress across runs, but single-value and all-tag p95 rose slightly. Snapshot times varied from 223 to 770 ms across both builds, so the small median difference is inconclusive.

### Time-slice measurements, December 31, 2026

The [raw reports](../tests/evidence/time-slices.jsonl) include the six checkpoint runs above and these runs on `d7b8f97` on the same host. This revision predates the deferred merge checkpoints in `c522faa` and the change to move the oldest minutes first in `4a58893`. These numbers describe the measured revision only.

Each accelerated run wrote six million random numeric values over three days of event time. No request needed a retry. The index used about 216 bytes per point early in the default run. Both first-day queries counted all 2,000 values for the chosen tag. Timings are medians of 25 reads.

| Index limit | Points/s | Sampled peak index / RSS | Files before / after settling | Day query before / after |
|---|---:|---:|---:|---:|
| 64 MiB | 79,576 | 60.8 / 236.6 MiB | 4 / 1 | 14.49 / 7.32 ms |
| 1 GiB default | 74,729 | 857.4 / 1,016.6 MiB | 4 / 1 | 19.23 / 6.99 ms |

These are short observations. The limit can be exceeded temporarily. A separate smoke test with a 2 MiB limit and the same 5,000-point requests on `387cec8` sampled 2.9 MiB.

The paced runs each sent 600,000 points in about 60.08 seconds with no retries. The table shows p50 / p95 in milliseconds for 60 checks per query during the second half of each run.

| Query | 64 MiB | 1 GiB default |
|---|---:|---:|
| Latest timestamp for one tag | 3.94 / 6.36 | 2.26 / 3.16 |
| One tag, five seconds | 5.52 / 9.54 | 2.49 / 4.26 |
| All tags, two seconds | 9.00 / 41.53 | 16.35 / 23.16 |

The smaller index was slower on both single-tag queries. The all-tag query improved at the median but had a slower tail. These sequential runs cover a single UTC minute. They do not establish sustained throughput across day boundaries.

### Recent single-tag reads on 0.7.0, December 31, 2026

The regression reproduced on `d5a3743` with test instrumentation. The latest-value query read a slice even when the index held a newer point. Reading a short window could decode a whole row group's floating-point dictionary. Appends later in a sliced minute also triggered repeated rewrites as if they were corrections.

The fix uses live indexed keys to narrow ordered reads, binary-searches the sorted slice summaries and limits floating-point dictionaries to about 16 KiB in new time-series files. Fresh slices track the last timestamp actually written. When the index contains only later points, they stay indexed until regular memory pressure calls for a move. On restart the server uses the conservative minute boundary from the existing manifest. No file conversion is required.

In the [regression test](../api/slices.mjs), the newest point required one key and no Parquet reads, down from 61 keys and 348,287 bytes. A 50-point window crossing the slice boundary read 13,026 bytes instead of 348,287. The test also checks a correction, an older backfill, ascending order and an offset.

The [optimized runs](../tests/evidence/recent-queries-070.jsonl) used the same Windows host and `node api/bench-slices.mjs --recent`. Each build ran at 1 GiB then 64 MiB, followed by the reverse order. Each run wrote 600,000 points in about 60 seconds with no retries. Each cell gives p50 / p95 in milliseconds for checks in the second half of a run. The first fixed 1 GiB run had 59 samples per query. All others had 60.

| Build | Index | Pass | Latest timestamp | One tag, five seconds | All tags, two seconds |
|---|---:|---:|---:|---:|---:|
| Before | 64 MiB | 1 | 4.24 / 6.82 | 6.22 / 11.06 | 9.30 / 45.97 |
| Before | 64 MiB | 2 | 4.36 / 6.43 | 6.31 / 10.88 | 8.90 / 52.51 |
| Before | 1 GiB | 1 | 2.71 / 4.34 | 3.32 / 6.12 | 22.35 / 31.98 |
| Before | 1 GiB | 2 | 2.73 / 4.87 | 3.67 / 6.19 | 22.61 / 31.07 |
| Fixed | 64 MiB | 1 | 2.45 / 3.33 | 2.91 / 4.64 | 9.05 / 20.10 |
| Fixed | 64 MiB | 2 | 2.38 / 3.11 | 3.06 / 4.17 | 9.61 / 16.67 |
| Fixed | 1 GiB | 1 | 2.28 / 3.26 | 2.80 / 4.61 | 19.01 / 25.65 |
| Fixed | 1 GiB | 2 | 2.43 / 3.69 | 2.67 / 4.63 | 18.72 / 24.28 |

Both single-tag medians with slices beat the original 1 GiB control in both passes. With the fix on both sides, the latest-query ordering varied by pass. The five-second query still took 0.11 and 0.39 ms longer at the median with slices. The 1 GiB controls also got faster between builds, so the timings alone cannot isolate the effect of the code change.

In the accelerated three-day workload the fixed build wrote all six million points at each limit without retries. At 64 MiB the sampled index peaked at 58.7 MiB and throughput was 101,835 points/s. At 1 GiB the peak was 820.1 MiB and throughput was 95,785 points/s. The day query went from seven files to one (8.26 to 4.14 ms) and from four files to one (10.13 to 4.99 ms), respectively.

## Standalone SCADA history, December 25, 2026

The [read-only benchmark](../scripts/bench_scada.py) used 2,616,735,926 readings across 10,472 native Parquet segments on a single Windows host. Both builds used release dependencies and optimization level 1 for the MonsterDB crate. One local PostgreSQL connection fetched all result rows. Each successful query ran once to warm up and seven more times for the median. The server was restarted between builds. Timeouts stop a case on the first attempt, so the exact baseline times for those queries are unknown.

| Query | Before | With time pruning |
| --- | ---: | ---: |
| Latest 10, all columns | 5 s timeout | 12.12 ms |
| Latest 10, Meter_Input.Watt | 5 s timeout | 8.44 ms |
| Earliest 10, all columns | 5 s timeout | 29.87 ms |
| Latest 10, last recorded hour | 11.08 ms | 14.58 ms |
| One meter, hourly count and average | 3.01 ms | 3.73 ms |
| Daily averages for 155 tags | 35.10 ms | 38.83 ms |
| Full table count | 3298 ms | 3488 ms |

The time index is an ordered map of disjoint segment intervals. Within an imported segment rows are ordered primarily by tag. For a simple time sort and literal limit, the reader walks from the relevant end and probes timestamps and any equality tag predicate to locate the boundary. It retains all ties for the SQL sort, skips disjoint row groups, and merges regular rows. No files need rewriting. The optimization requires a single native scan with direct columns, supported tag equalities and a combined limit and offset of at most 65,536. Other shapes retain normal planning.

The first request for the newest ten took 17.72 ms. The dashboard API also returned ten rows in 12.14 ms of server job time. These are local results with a warm filesystem cache. For repeatable ordering at equal timestamps add the remaining series keys to the sort. A tag absent from recent history required many file probes until [files without the tag were skipped](#newest-row-of-a-rarely-written-tag).

Run from the repository root with the Python client dependencies in [scada-import.md](scada-import.md).

```powershell
python scripts/limited.py 384 bench_scada.py --runs 7 --timeout 5000
```

### Exact snapshot count

In a subsequent isolated benchmark on this same standalone dataset, `SELECT count(*) FROM readings` returned **2,616,735,926** before and after the change. With the compiler idle, median PostgreSQL latency fell from **3,207.46 ms to 1.436 ms** over seven measured requests after one warm-up per build. The first request on the new server took 9.577 ms. A separate dashboard API request recorded 3.31 ms of server job time.

The native SQL provider exposes the pinned table's exact live row count for unrestricted zero-column scans. DataFusion can then replace the count aggregate with a constant. This includes imported segments and pending writes visible to the reader, without counting overwritten or deleted versions. Filters and counts of nullable columns retain their normal SQL semantics. The query requires no new index or file rewrite.

```powershell
python scripts/limited.py 384 bench_scada.py --case count --timeout 15000
```

### Tag discovery over the full SCADA history

The original SQL scan hit the five-second statement deadline. The InfluxQL value lookup reached the server's 30-second query deadline. Both now consult the same derived directory for the imported history. The directory occupied 4,593,296 bytes on disk. Building it took roughly four minutes including the server restart.

| Column | Unique values | SQL DISTINCT | InfluxQL SHOW TAG VALUES |
| --- | ---: | ---: | ---: |
| tag | 277 | 1.82 ms | 16.16 ms |
| type | 4 | 1.34 ms | 16.76 ms |
| occurrence | 111 | 1.45 ms | 14.79 ms |

These are seven-run medians after one warm-up, including response decoding. SQL reused a PostgreSQL connection. Each InfluxQL request used a separate local HTTP POST. The [tag benchmark](../scripts/bench_tags.py) compares the complete sorted results across both interfaces. It also measured 33.28 ms for 105 tags in the last recorded hour. LAN-address GET requests were checked from the database host. These timings exclude the Grafana frontend.

```powershell
python scripts/limited.py 384 bench_tags.py
```

The directory stores actual tag combinations and their membership in each immutable segment. InfluxQL can use it for tag predicates and fully covered time segments. Partial segments still require reading the matching rows. SQL uses it for simple DISTINCT projections of tag columns, optionally sorted or limited. Regular writes are merged from the pinned live table. SQL filters on tags use it to [skip files](#newest-row-of-a-rarely-written-tag). Arbitrary expressions, field predicates and unsupported shapes retain normal scans.

Each node builds its own checksummed cache in the background. Matching segment hashes allow reuse after restart and incremental extension on append. The cache is disposable. Missing or corrupt files trigger reconstruction. The reader falls back to scans while building or if the estimated directory exceeds its 32 MiB budget.

### Newest row of a rarely written tag

Measured on 2026-12-28 with one shared table `events` of 2,352,592,245 rows in 5,317 imported files and 277 measurements. The last row of `PV.Calc.BurnWatt` is from 2024-04-10, so about 2,500 newer files do not contain it. Every query sorts by `time DESC` with `LIMIT 1` and has no time range.

| Newest row of | Before | With skipped files |
| --- | ---: | ---: |
| `PV.Calc.BurnWatt` | 30 s timeout | 23 ms |
| `PV.Calc.BurnWatt`, `value IS NOT NULL` | 30 s timeout | 25 ms |
| A measurement that does not exist | 24,324 ms | 14 ms |
| `Meter_Input.Watt`, written often | 38 ms | 26 ms |
| `Meter_Input.Watt`, `value IS NOT NULL` | 99 ms | 39 ms |
| No tag filter | 80 ms | 53 ms |

Counting the 371,757 rows of `PV.Calc.BurnWatt` since April 2024 took 22,619 ms before and 321 ms after. For the first query, `EXPLAIN ANALYZE` reports one imported file read and about 5,320 skipped.

Both servers were **debug builds** on the same laptop (12th Gen Intel Core i5-1240P, Windows 11), so compare the columns with each other and not with release builds elsewhere on this page. The values are medians of five runs over one local PostgreSQL connection with a warm file cache. Cases that took longer than 12 seconds ran once. The older server ran an earlier build of `main`, so the two may also differ in unrelated changes. Its first request after the start took 185 ms.

```powershell
python scripts/bench_newest.py
```

## Native Parquet import

The [bulk import test](../scripts/test_bulk_server.py) sent the same three 50,000-row files per fixture to two standalone Windows release builds on loopback. Each run verified 150,000 rows, their sum and the segment hashes. The new server also reopened each old data directory and accepted an identical retry with zero affected rows.

| Synthetic fixture | Before rows/s | After rows/s | Before peak MiB | After peak MiB |
| --- | ---: | ---: | ---: | ---: |
| Tagless | 769,104 | 757,808 | 37.1 | 25.1 |
| SCADA with occurrence | 563,068 | 520,483 | 26.9 | 26.8 |
| SCADA with seq | 510,794 | 549,139 | 26.6 | 26.7 |

These are single runs. Rates include HTTP, validation and commit, excluding client encoding. Peak memory is the server process peak working set through the final receipt. The original SCADA fixture was about 8% slower in this sample. Repeat on the deployment hardware before tuning. Server batch and duplicate detection limits remain unchanged. See [reproduction instructions](bulk-import.md#verification).

## Memory limit for time series

Single runs of release builds before and after `index_memory_bytes` was added, on one Windows laptop with one local node. 1,000 series with one point per second each, one field and repeating values, 5,000 points per request, a checkpoint every five seconds. The first pair wrote at 10,000 points/s, the second as fast as possible. Memory is private memory of the process.

| | 1M points, before | 1M, 64 MiB limit | 3M points, before | 3M, 128 MiB limit |
|---|---:|---:|---:|---:|
| Accepted points/s | 10,043 | 10,043 | 64,183 | 66,976 |
| Write request p50 / p99, ms | 72 / 145 | 73 / 177 | 68 / 144 | 62 / 174 |
| Memory after the last write, MB | 291 | 109 | 797 | 281 |
| Written to disk per input byte | 2.1 | 2.2 | 2.1 | 2.2 |
| Parquet files, MB | 0.8 | 1.7 | 2.1 | 5.5 |
| Restart, s | 3.1 | 1.7 | 8.1 | 3.8 |
| 100 late points in one request, p50 ms | 6.5 | 20.2 | 8.1 | 35.7 |
| One series, five old minutes, p50 ms | 4.2 | 4.2 | 4.2 | 3.9 |
| All series, one old minute, p50 ms | 40 | 44 | 42 | 92 |

With the limit, memory stays level while the old version grows with every point. The first start of the new version on the directory with 1M points and a 64 MiB limit took 7.2 s and moved the old rows, the next one 1.5 s. Late points and short windows across all series cost more in slices. The file sizes come from highly compressible values, so real data grows less in proportion.

## Three-node synthetic tests

Measured on 2026-12-24 with MonsterDB 0.1.1, win32 10.0.26300 x64, 12th Gen Intel(R) Core(TM) i5-1240P, 16 logical CPUs, 63.6 GiB RAM and Node v24.21.0. All server workloads used three independent processes on one host and the optimized build with test instrumentation. The [series report](../tests/evidence/bench-series.json) includes the exact executable hash and query text.

These synthetic, local results are useful for regression checks. Shared storage, short loopback paths, repeated values and warm operating-system caches affect timing and compression. A real network, separate hosts, persistent disks and production measurements require separate validation.

## Time-series queries

[The generator](../api/bench-series.mjs) sent 1,000,000 points from 100 devices spanning 30 days, with two fields and 5% late data. SQL and InfluxQL outputs were checked against generated answers and a forced full scan before timing. The extra 100 rows in the join come from the machine table.

Each latency triple gives p50 / p95 / p99 in milliseconds from 25 requests. The last column gives the median and range of the first call for each query shape across five process restarts. Queries ran in sequence after each restart, so later calls can reuse earlier reads. The OS page cache was left intact. With few samples the p99 is close to the observed maximum.

| Query | Rows decoded | Full scan | Warm ms | During writes ms | After restart ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| sql-single | 334 | 1,000,000 | 7.66 / 9.34 / 9.67 | 7.92 / 8.91 / 9.53 | 11.20 (10.46–16.87) |
| influx-single | 334 | 1,000,000 | 3.50 / 4.55 / 5.51 | 3.38 / 4.49 / 4.63 | 3.14 (2.92–4.56) |
| sql-overview | 400 | 1,000,000 | 5.49 / 6.10 / 6.23 | 7.38 / 9.83 / 11.61 | 5.18 (4.45–6.71) |
| influx-overview | 400 | 1,000,000 | 3.97 / 4.93 / 5.01 | 4.56 / 6.45 / 7.02 | 3.16 (2.87–4.18) |
| sql-trend | 100,000 | 1,000,000 | 41.60 / 56.07 / 57.23 | 47.46 / 68.69 / 69.20 | 35.09 (33.86–39.04) |
| influx-trend | 100,000 | 1,000,000 | 42.53 / 51.16 / 53.92 | 54.62 / 66.82 / 68.11 | 35.12 (34.34–48.81) |
| sql-lookup | 1 | 100 | 1.98 / 2.25 / 2.34 | 3.65 / 4.79 / 5.59 | 2.81 (2.55–3.03) |
| sql-join | 200 | 1,000,100 | 5.07 / 6.29 / 7.00 | 8.15 / 9.88 / 10.54 | 5.58 (5.22–6.61) |

A single series covers one day with minute buckets. The overview reads the last point per device over 15 minutes. The trend computes hourly summaries over 30 days for ten devices. Background inserts use a separate table to keep the tested input stable. Their acknowledgment times for 100 points were 6.83 / 10.03 / 24.90 ms without readers and 7.64 / 10.38 / 12.00 ms during queries. The test accounted for 72,200 background points. Cluster restart time was 1,434.51 (1,370.68–1,573.46) ms.

## Storage and write cost

The initial ingest used 68,999,001 protocol bytes and 1,000-point requests. It reached 54,929 acknowledged points/s with 16.73 / 24.06 / 46.16 ms per request. This dataset uses a small repeating value set. The separate file experiment below includes more varied inputs.

Values below are MiB after compaction. The log and manifest are live payloads inside the allocated redb file. Index payload approximates in-memory data without allocator overhead. It is rebuilt from the stored data. The sum of file lengths includes all files under each data directory.

| Node | Parquet | Log | Metadata bytes | redb | Index payload | Directory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.52 | 2.67 | 5,589 | 22.75 | 92.63 | 23.27 |
| 2 | 0.52 | 2.67 | 5,589 | 20.75 | 92.63 | 21.27 |
| 3 | 0.52 | 2.67 | 5,589 | 20.75 | 92.63 | 21.27 |

Total directory size was 65.81 MiB across replicas. Peaks use periodic samples approximately 200 ms apart and can miss brief spikes. CPU time sums the three processes. Process I/O counters include filesystem effects and are distinct from the server's own byte counters.

| Phase | Elapsed s | CPU s | Peak RSS MiB | Peak disk MiB | Process writes MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Load | 19.34 | 29.22 | 1,099.30 | 66.10 | 475.14 |
| Compact | 2.26 | 4.81 | 1,093.49 | 67.57 | 1.62 |

Per-node application writes divided by input bytes were 1.29×, 1.29×, 1.29×. This counts appended log data and Parquet output. Parquet bytes written divided by final Parquet size were 2.19×, 2.19×, 2.18×.

## JSONB

[The document test](../api/bench-json.mjs) writes documents with small and large extra fields. It compares tables with and without a stored temperature column. For the stored case it reads the same snapshot both ways, checks equal aggregates, verifies which column was decoded and repeats after restart. Read bytes measure requests to the Parquet reader. They exclude OS cache effects. The [JSONB report](../tests/evidence/bench-json.json) contains every case.

| Rows | Padding bytes | Stored | Read column | Parquet bytes | Rows/s written | Bytes read | Warm ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 128 | No | payload | 1,066,234 | 12,499 | 1,008,540 | 20.15 / 21.64 / 23.53 |
| 10,000 | 128 | Yes | payload | 1,067,176 | 12,521 | 1,008,540 | 19.72 / 23.34 / 24.28 |
| 10,000 | 128 | Yes | temp_c | 1,067,176 | 12,521 | 662 | 4.79 / 5.02 / 5.12 |
| 3,000 | 4,096 | No | payload | 9,347,197 | 4,042 | 9,327,623 | 58.52 / 65.42 / 68.26 |
| 3,000 | 4,096 | Yes | payload | 9,347,977 | 3,750 | 9,327,623 | 51.33 / 54.16 / 57.05 |
| 3,000 | 4,096 | Yes | temp_c | 9,347,977 | 3,750 | 504 | 3.23 / 3.84 / 4.08 |

## Acknowledgment and recovery

[The write ledger](../api/bench-ledger.mjs) exercises one outstanding request at a time in each throughput run. The point rate is the median and range of five repetitions. All modes require a durable majority. [Raw results](../tests/evidence/bench-ledger.json) include the outcomes and failed attempts.

| Batch | Requests | Points/s | Acknowledgment ms |
| --- | ---: | ---: | ---: |
| 1 | 250 | 134 (96–162) | 7.11 / 10.80 / 27.84 |
| 100 | 250 | 13,436 (9,384–15,191) | 7.53 / 11.17 / 13.65 |
| 1,000 | 250 | 64,063 (52,729–73,658) | 14.68 / 22.03 / 33.16 |

Across five forced leader stops, the first acknowledged retry took 2,322.42 (2,303.73–2,337.96) ms. A new write succeeded after 2,333.55 (2,317.26–2,347.33) ms. The ledger contains 765 successful responses, 2 explicit rejections and 20 inconclusive attempts. Retrying uses the same request ID and payload. The test recorded 760 distinct successful requests. It checked 275,755 points on each of three nodes, including after a full restart, with zero missing acknowledged points. A repeated request after restart produced no extra commit. This exercises process failure on one machine. It cannot certify independent disk or power failure behavior.

## Parquet encoding

[The file benchmark](../examples/parquet_bench.rs) uses seed 42. Each of five datasets contains one million points. The normal case uses 100 devices with 10,000 readings each. Short series use 10,000 devices. The sparse case has 32 measurement fields. Late writes put 5% of points in a separate delta. Every ordering, codec and group size has five runs. The first run verifies the keys and columns and repeat runs check identical output. The [200 measurements](../tests/evidence/parquet-tuned.jsonl) include sort, write, CPU, RSS and read timings.

The table reports median file size in MiB. The last column is the write time in milliseconds for device-first Zstandard with 16,384-row groups. The server uses this layout to preserve efficient series access and limit group size for narrow queries. The isolated file workload differs from the 30-day cluster data above.

### Zstandard

| Input | Device 16K | Time 16K | Device 128K | Time 128K | Write ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| regular | 2.11 | 2.20 | 2.01 | 2.01 | 832.61 (766.09–1,363.16) |
| events | 3.15 | 3.78 | 3.05 | 3.68 | 1,028.16 (961.03–1,213.04) |
| late | 2.22 | 2.28 | 2.11 | 2.10 | 845.29 (702.22–1,011.22) |
| short | 2.23 | 3.50 | 2.05 | 2.87 | 562.17 (493.70–686.09) |
| sparse | 2.55 | 4.00 | 2.16 | 2.51 | 2,200.70 (1,981.98–2,422.00) |

### Snappy

| Input | Device 16K | Time 16K | Device 128K | Time 128K |
| --- | ---: | ---: | ---: | ---: |
| regular | 2.54 | 2.53 | 2.34 | 2.30 |
| events | 4.39 | 4.14 | 4.19 | 4.06 |
| late | 2.78 | 2.66 | 2.56 | 2.43 |
| short | 2.77 | 6.38 | 2.55 | 3.99 |
| sparse | 2.98 | 4.74 | 2.45 | 3.02 |

The early device-first layout repeated the live key in every row. It used 11,463,194 bytes for the regular dataset. Reconstructing live keys from tags and timestamps, using delta encoding for time and changing the column encodings reduced that to 2,214,257 bytes (80.7% smaller) with the same codec and group size. The earlier run predates this code and serves as a historical comparison.

## Reproduce

Run from the repository root with the [test prerequisites](testing.md#run-the-suites). The following PowerShell sequence builds the instrumented binary into its own target directory. The long file test produces 200 measurements. The three server workloads run sequentially. Run each with the host otherwise idle.

~~~powershell
cargo build --locked --release --features test-controls --bin monsterdb --example parquet_bench --target-dir target/measure
$env:MONSTERDB_BIN = (Resolve-Path target/measure/release/monsterdb.exe).Path
New-Item -ItemType Directory -Force -Path .local | Out-Null
.\target\measure\release\examples\parquet_bench.exe > .local/parquet-tuned.jsonl
node api/suite.mjs bench
node api/report.mjs --preview
~~~

Use `node api/suite.mjs quick` for a smaller smoke test. Use `node api/report.mjs --check` to validate this document against the committed measurements. To replace the report and its four data files with a new full run, use `node api/report.mjs --capture` and review the changes. The individual request ledger remains in `.local`.
