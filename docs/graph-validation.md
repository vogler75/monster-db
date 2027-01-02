# Property graph validation

The [graph guide](graphs.md) covers the demo, SQL and operating model. This page describes how to reproduce the acceptance checks for [issue 27](https://github.com/vogler75/monster-db/issues/27). All public inputs are synthetic. The opt-in measurements below use only a private, disposable restore.

## Reproduce the checks

Use Rust stable, Node 24, npm and Chrome or Chromium as described in [Testing](testing.md). Set `MDB_CHROME` to the browser executable if necessary. Run commands in order from the repository root. The test binary includes loopback-only controls and must stay in the lab.

```sh
npm ci --prefix api
cargo test --locked
cargo build --locked --bin monsterdb --features test-controls
npm --prefix api test
npm --prefix api run test:graphs
node api/ui.mjs
```

| Command in `api` | Coverage |
| --- | --- |
| `npm run test:graph-core` | [Both trees](../api/graphs.mjs), [network cases](../api/graph-network.mjs), [industrial questions](../api/graph-industry.mjs), [source mappings](../api/graph-adapters.mjs), [identity, concurrency and limits](../api/graph-policy.mjs). Runs the MCP SDK, PostgreSQL clients, GraphQL queries and real SQL jobs. |
| `npm run test:graph-cluster` | [Real processes](../api/graph-replication.mjs) for majority failover, passive catch-up, disconnected writers, conflicting edits, repair, snapshots and injected crashes. Pass `majority`, `pair`, `dual` or `crash` directly to the script to isolate a case. |
| `npm run test:graph-ui` | [Headless browser](../api/graph-ui.mjs) with the embedded UI, wizard, attachments, editing, UTC boundaries, typed SQL replay, responsive layout, concurrent tabs, malicious labels and passive-node read-only behavior. [Another part](../api/graph-drawing.mjs) checks the network drawing: layout, zoom, movement, paging, keyboard, touch and full screen. Local screenshots go to `.local/screens`. |
| `npm run test:graph-samples` | [Graph-free compatibility](../api/graph-compat.mjs), [single-source fan-out](../api/graph-fanout.mjs), [one table per signal](../api/graph-many.mjs), [topology scale](../api/graph-scale.mjs) and both generated [miniature SCADA layouts](../api/graph-bench.mjs). No external database required. |

The `.github/workflows/graphs.yml` workflow runs the synthetic graph suites. The packaged binary check uses the default features. Rebuild with `cargo build --locked --bin monsterdb`, set `MONSTERDB_BIN` to the absolute debug executable and run `npm --prefix api run test:release`. It checks embedded assets, graph DDL, a parameterized query across restart, GraphQL and read-only MCP tool visibility.

## Acceptance examples

| Fixture | Independent expectation |
| --- | --- |
| House and sensor groups | Living Room has h1, p3 and t1 before 12:00:30 UTC, then only p3. Temperature devices are D1, D2 and D4. Kitchen gains h1 and t1 together. The intersection with the temperature group has one 20 °C sample in the minute. Frozen membership before the move gives two samples averaging 21 °C. |
| Feeder T1 | [Mapped plant](../tests/graph/fixtures/plant.sql) reaches M through B in two hops. The unrelated link cannot bypass the per-hop predicate. The 10 W point qualifies, while the 90 W point lies exactly at the exclusive end. |
| Diamond with cycle | Two walks reach M. The endpoint inventory lists M once. Values 10 and 20 give two points, sum 30, mean 15. |
| Switching and disjoint links | A supplies the first half and B the second. Only 10 and 20 qualify. A path whose edges never overlap contributes no points or buckets. |
| Binding changes and gaps | Compare immediately before and at the switch to nanosecond precision. Merge overlapping coverage, preserve gaps and retain separate occurrence tags. |
| Silent gateway | Incoming traversal from G1 retains both X and Y in inventory. Only X reports. A sample-only join would lose Y. |
| Cross-graph switch | Ending membership at the same instant the other starts gives full union and empty intersection. |
| Mapped transactions | A transaction reads its own edits. Another session retains its snapshot. Rollback, commit, checkpoint, log replay and restore test visibility. |
| Replication | After split writes, compare warnings, invalid time ranges, repair by explicit ID, pre-conflict history and the converged answers. Compare logical data digests independently of local log indexes. Replay the same generated SQL across writers before and after restart, then check rejection during a split. |
| Limits | Fail excessive walks, depth, time, cancellation and interval fragmentation explicitly. Run a healthy query immediately afterward. |

## Why the implementation uses two execution paths

`GRAPH_TABLE` is a table expression in the normal SQL engine. The parser binds an explicit output schema before reading topology. The runtime reads the projected columns of the caller's snapshot. A small fixed pattern lowers to DataFusion joins when the intermediate cardinality bound fits. This requires an edge and vertex input per hop. The fallback indexes links by both endpoints in Rust and enumerates bounded walks, including parallel paths. Raw walk work can grow exponentially with depth, so the engine has explicit row, byte and work guards.

The generated selector statement has different semantics. Only a match against the **entire parsed template** permits replacing its membership CTEs with a bounded interval traversal. The queue visits shorter paths first and propagates only new coverage per endpoint. Adjacent and overlapping windows merge. Intersections retain the simultaneous validity of each hop. This avoids materializing every walk on a diamond while preserving ordinary SQL multiplicity for unrelated statements. The provider chooses the signal and source IDs, clips each binding to a candidate time range and pushes filters down. A semi-join checks the exact remaining gaps. An empty set builds an empty typed relation. No sample files are opened.

Use `EXPLAIN` on a generated query. Look for `GraphJoin` or `GraphWalk` for raw SQL, and `GraphTraversal`, `GraphMembership` and `GraphSources` for the generated plan. These show directions, depth, selected signal and interval counts, candidate bindings and sample scan avoidance. The test harness checks actual file, row group, byte and decoded row counters separately.

The comparison keeps ordinary SQL joins and a two-step recursive CTE as oracles. Simple adjacency maps permit an interval-aware visited set and precise cancellation. A conventional [petgraph BFS](https://docs.rs/petgraph/latest/petgraph/visit/struct.Bfs.html) marks a discovered vertex, while this search may need to revisit it with different valid times and remaining hop budgets. [GraphFusion](https://github.com/GraphFusion/GraphFusion) was reviewed for DataFusion integration and [lance-csr](https://docs.rs/lance-csr/latest/lance_csr/) for compressed adjacency. The implementation uses the repository's existing DataFusion version and disposable per-query indexes. There is no new runtime dependency or serialized adjacency format.

## Opt-in SCADA run

Use an isolated backup of the December 2026 SCADA fixture. Follow the [backup guide](operations.md#backup-and-restore) and leave the restored node stopped. Supply the newly generated `cluster.cluster_id` and the absolute directory. Use a new directory each time you change the data. Never use a live instance or its credentials.

```sh
monsterdb init --dir scada-graph-copy --database scada --base-port 28180
monsterdb verify --backup scada.mdbpack
monsterdb restore --config scada-graph-copy/node.yaml --backup scada.mdbpack
node api/graph-scada.mjs --disposable-restore /absolute/path/scada-graph-copy local-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx --inventory
node api/graph-scada.mjs --disposable-restore /absolute/path/scada-graph-copy local-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx --ui
```

The [runner](../api/graph-scada.mjs) checks the identity, profile, database, loopback addresses and data directory. It starts an isolated copy of the test binary, creates temporary credentials and waits for tag indexes. Omit `--ui` to skip the private browser check. Use `GRAPH_BENCH_UI=1` for the two synthetic browser comparisons in CI. The runner creates **synthetic** location and functional graphs over four discovered numeric streams in each available layout. It does not import, change or remove source readings. Graphs remain in the disposable restore. Discard that copy after testing.

Compare the hour starting 12:00 UTC and the full day of 2026-12-24. The switch is at 12:30 UTC. The oracle constructs independent SQL using explicit source names, tags and half-open time predicates. It compares bucket identity, sample counts and floating results with absolute difference at most `1e-10 × max(1, |a|, |b|)`. Raw point comparisons in the two minutes around the switch use exact timestamp strings, signal IDs, occurrences and values. Measurements retain full series identity even with equal timestamps.

Use `GRAPH_REPEATS` for 1 to 100 warm runs. To repeat the measurements below set `GRAPH_REPEATS=10` and `GRAPH_BENCH_UI=1` before starting the synthetic lab. Queries alternate order. First means the first timed execution of each variant on a running process, after catalog, discovery and planning checks. It is not a flushed OS disk cache. Warm p50 and p95 use nearest ranks. Peak memory is the process high-water mark on Windows or Linux, including index construction and all other work by the server. Peak growth measured against an earlier process peak can understate individual allocations. Timings depend on the host. The scripts log summary metrics without raw readings. The private UI check compares the table under the chart to direct SQL without saving images.

To isolate the cost of the first SQL statement after a restart, run a separate pass with `GRAPH_COLD=1`. The harness stops its own isolated process and starts another for each query. It alternates which variant goes first and measures from statement submission to result delivery. Startup to readiness, the client connection and sample-counter setup are outside this time. The OS page cache is left alone. There are 20 starts per layout. Budget additional time for snapshot verification on a large restore.

```sh
GRAPH_COLD=1 GRAPH_REPEATS=1 GRAPH_BENCH_UI=1 node api/graph-scada.mjs --sample
GRAPH_COLD=1 GRAPH_REPEATS=1 node api/graph-scada.mjs --disposable-restore /absolute/path/scada-graph-copy local-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx --ui
```

On PowerShell set `$env:GRAPH_COLD='1'`, `$env:GRAPH_REPEATS='1'` and `$env:GRAPH_BENCH_UI='1'` in the same shell before running the Node commands. Clear those variables when done. The normal CI run keeps the server online between cases.

### Checks and limits

- The isolated `test-controls` endpoint counts reads of time-series Parquet files. It excludes topology registry I/O. For bulk imports, file counts include footers inspected, groups count distinct selected row groups and decoded rows include points rejected by the subsequent tag and time checks. Reopening one group twice counts its decoded rows and bytes twice. Bytes come from the Parquet reader, so they include cache hits.
- Empty selections must touch zero sample files, groups, rows and bytes. A nonempty fixture must have positive counters including the value column. A graph may read at most two extra files or groups and `1.25 × direct bytes + 65,536` bytes. A single-meter hour on a source with more than a million rows must decode less than a quarter of the history in both plans.
- The debug-build regression gate for each warm graph p95 is under `5,000 ms + 2 × direct p95`. The process high-water mark may grow by less than 512 MiB over the four-channel comparison. High fan-out and topology tests use separate budgets. These are regression checks for local and CI machines. They do not predict production throughput.
- To compare with the previous build, set `GRAPH_BASELINE_BIN` to a separate absolute path to the previous debug executable and run `node api/graph-compat.mjs`. The lab writes with the old binary, opens the data with the new one and checks again after creating a graph and restarting. The graph-free median must stay within twice the baseline median plus 20 ms. All results must agree with the independent fixture expectations.

## Measured results on 2026-12-28

The local Windows x64 run used a debug build of MonsterDB 0.5.1 with the graph changes, Rust 1.99.1, Node 24.21.0 and Chromium 159. The graph benchmark used ten warm repetitions after the first timed run, with browser checks enabled. Durations include the client round trip over loopback unless specified otherwise. The p95 is the slowest of these ten warm runs. Values below describe a single machine.

### Verification summary

| Check | Result |
| --- | --- |
| Rust, default features | 148 unit tests, 4 process tests and 2 Raft tests passed. No ignored tests. Rustfmt and Clippy passed, including Clippy with test controls. |
| API contracts and console | All 21 schema, configuration and documentation checks passed. The live test executed 58 GraphQL operations. Chromium exercised both graphs, changes, errors, mobile layout and read-only access. |
| MCP and PostgreSQL | The SDK tests passed, including the 31 SQL help examples, scoped access, OAuth and replicated writes. The demo yielded three Living Room signals and three temperature devices. Both clients agreed with the two historical chart results. |
| Query plans | [19 comparisons](../api/graph-network.mjs) checked the optimized selector against ordinary SQL/PGQ inside a derived table. EXPLAIN confirmed distinct strategies. Row comparisons preserved duplicate occurrences. |
| Replication | Majority failover, passive catch-up, active/active disconnected changes, invalid periods, repair, replay across writers, backup restore, snapshot install and process crashes all passed. A changed mapping inside an open SQL transaction invalidated replay only for that transaction. |
| Default executable | The [release smoke test](../api/release.mjs) used a fresh default-feature debug binary. It verified that test controls were absent and checked the embedded graph assets and a query after restart. |

To repeat the wider checks, also run the following from the repository root with the instrumented build available for the API suites. Finish with the normal build and set `MONSTERDB_BIN` as described above.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo clippy --locked --all-targets --features test-controls
npm --prefix api run format:check
npm --prefix api run test:mcp
node api/live.mjs
cargo build --locked --bin monsterdb
```

These results cover the local development builds. A Linux CI run and optimized release packages are separate checks on the GitHub runners.

### Existing databases

The [compatibility lab](../api/graph-compat.mjs) wrote the fixture with the unmodified debug binary, reopened it with the graph build and checked three states. Times are first / p50 / p95 in milliseconds. Each answer matched the independent expectation. The four graph-free medians passed the compatibility budget.

| Existing query | Previous binary | Graph-free upgrade | After first graph and restart |
| --- | --- | --- | --- |
| SQL | 777.50 / 15.60 / 16.11 | 65.44 / 15.34 / 17.01 | 37.78 / 18.33 / 23.81 |
| InfluxQL | 41.71 / 12.10 / 13.70 | 71.18 / 14.46 / 16.55 | 13.21 / 14.47 / 18.15 |
| PromQL | 460.43 / 50.33 / 60.42 | 482.60 / 47.91 / 56.81 | 51.85 / 52.03 / 61.00 |
| Joined measurement | 65.94 / 14.34 / 24.71 | 53.45 / 16.21 / 18.35 | 19.50 / 17.78 / 19.74 |

### Traversal and fan-out

The [topology experiment](../api/graph-scale.mjs) compared the same two-hop feeder selection, including live links, duplicate paths and a boundary change. Each variant produced the same ordered meter IDs. The server peak moved from 44.45 to 80.44 MiB in the smaller run and 98.89 to 112.28 MiB in the larger one. Those high-water marks cover all four plans together.

| Vertices / edges | Query | Results | First / p50 / p95 (ms) | Physical graph plan |
| --- | --- | --- | --- | --- |
| 74 / 90 | SQL joins | 32 | 67.00 / 49.00 / 62.00 | DataFusion SQL |
| 74 / 90 | PGQ, fixed | 32 | 42.00 / 43.00 / 61.00 | GraphJoin |
| 74 / 90 | PGQ, repeated | 32 | 17.00 / 19.00 / 22.00 | GraphWalk |
| 74 / 90 | Recursive CTE | 32 | 61.00 / 66.00 / 74.00 | DataFusion SQL |
| 8,768 / 9,730 | SQL joins | 128 | 77.00 / 84.00 / 94.00 | DataFusion SQL |
| 8,768 / 9,730 | PGQ, fixed | 128 | 209.00 / 213.00 / 225.00 | GraphWalk |
| 8,768 / 9,730 | PGQ, repeated | 128 | 202.00 / 201.00 / 211.00 | GraphWalk |
| 8,768 / 9,730 | Recursive CTE | 128 | 193.00 / 185.00 / 206.00 | DataFusion SQL |

Selected EXPLAIN rows show the switch to a bounded walk when the conservative join estimate becomes too large.

```text
GraphJoin: direction=Out/Out, max_depth=2, vertices=74, edges=90, joins=4, input_bytes=60870, bound=990, build_us=1256
GraphWalk: direction=Out, max_depth=2, vertices=74, edges=90, index_us=68, output_rows=36, traverse_us=191, work=120
GraphWalk: direction=Out/Out, max_depth=2, vertices=8768, edges=9730, index_us=13983, output_rows=136, traverse_us=5908, work=8922
GraphWalk: direction=Out, max_depth=2, vertices=8768, edges=9730, index_us=13027, output_rows=136, traverse_us=5807, work=8922
```

Ordinary joins benefit from knowing the exact hop count on a large graph. For variable depth and temporal reachability, the implementation builds ordered maps with two insertions per link, followed by visits to reachable links and new intervals. Index space scales with vertices and edges. For E edges and V vertices the build takes O(E log(V + 1)) comparisons. The raw bounded walk still enumerates all matching paths. The endpoint optimizer can merge equivalent interval coverage.

The [shared-source](../api/graph-fanout.mjs) and [separate-source](../api/graph-many.mjs) stress tests check one full query per size. They exercise planning, scanning and result materialization. The common source uses one scan with an exact binding join. Independent tables still need separate scan branches. The stress runs measure end-to-end time once at each size.

| Layout | Channels | Rows | Elapsed (ms) | Initial / peak (MiB) |
| --- | --- | --- | --- | --- |
| One shared table | 16 | 24 | 133 | 34.75 / 83.89 |
| One shared table | 128 | 192 | 175 | 34.75 / 90.02 |
| One shared table | 1,024 | 1,536 | 590 | 34.75 / 109.95 |
| One table per channel | 16 | 16 | 220 | 31.23 / 78.84 |
| One table per channel | 128 | 128 | 1,107 | 31.23 / 93.45 |
| One table per channel | 256 | 256 | 2,228 | 31.23 / 106.62 |

### SCADA comparison

The isolated restore took 23.97 seconds to start. Its catalog contained 244 time-series tables, 6 relational tables and an estimated 4,699,822,552 time-series rows. The quoted meter table had 50,861,033 rows. The shared events table had 2,352,592,245 rows. The same readings can appear in both layouts. The catalog sum is not a count of unique physical observations. All 244 time-series indexes reported ready.

**Skipped on the private restore** — The historic `readings` table with 2,616,735,926 rows was absent. Its synthetic analogue below exercises the full tag tuple including duplicate occurrences.

In each layout the comparison graph contains four numeric streams. **One** selects one of them, **subset** selects two, **all** selects all four, and **switch** changes which stream contributes at 12:30 UTC. Every timed graph result matched its direct SQL reference. The raw comparisons on either side of the change also passed.

Graph and SQL timings are **cold / first / p50 / p95** in milliseconds. Cold is the first SQL statement on a fresh process. First is the first timed execution on the already running server. The remaining columns summarize its ten warm repetitions. Each cold pair had separate server starts and passed the same equality and scan checks. **Index** is the sum of adjacency build times from a separate EXPLAIN, in microseconds. The two read columns show files · row groups · rows decoded · bytes for the first timed execution on the running server. Empty selections opened no sample files. A bucket is a returned row, so distinct series in the same minute count separately.

#### Restored, one table per signal

The server peak during the warm pass rose from 114.51 to 142.87 MiB. The 20 fresh processes took 6,791–20,745 ms each to report ready, with a median of 8,715.5 ms. Their highest process peak was 119.3 MiB. The one-channel hour decoded 16,384 rows. MCP delivered 60 buckets over 9 pages for the switch in 73.06 ms of server execution. The dashboard and editor matched the SQL reference.

| Span | Set | Buckets | Graph ms | SQL ms | Index µs | Graph reads | SQL reads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| hour | empty | 0 | 900.78 / 63.22 / 49.56 / 62.62 | 306.93 / 7.93 / 6.64 / 7.42 | 14 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| hour | one | 60 | 2658.41 / 110.71 / 77.15 / 89.40 | 1412.60 / 61.55 / 39.11 / 55.88 | 8 | 1 · 2 · 16,384 · 209,031 | 1 · 2 · 16,384 · 209,031 |
| hour | subset | 120 | 2019.57 / 106.11 / 86.69 / 103.60 | 1024.17 / 34.08 / 54.20 / 62.46 | 6 | 2 · 3 · 24,576 · 320,254 | 2 · 3 · 24,576 · 320,254 |
| hour | all | 240 | 1612.73 / 114.73 / 107.80 / 126.66 | 1527.28 / 83.95 / 87.89 / 93.26 | 9 | 4 · 5 · 35,147 · 429,029 | 4 · 5 · 35,147 · 429,029 |
| hour | switch | 60 | 942.47 / 109.93 / 91.02 / 131.13 | 685.80 / 54.18 / 51.89 / 63.04 | 11 | 2 · 2 · 16,384 · 222,185 | 2 · 2 · 16,384 · 222,185 |
| day | empty | 0 | 427.89 / 60.96 / 58.98 / 82.70 | 136.65 / 9.14 / 6.84 / 10.79 | 8 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| day | one | 1,440 | 222.87 / 160.11 / 148.89 / 161.55 | 959.16 / 91.65 / 86.60 / 102.69 | 9 | 1 · 4 · 26,744 · 330,880 | 1 · 4 · 26,744 · 330,880 |
| day | subset | 2,880 | 810.02 / 193.00 / 185.42 / 204.13 | 797.17 / 134.35 / 128.62 / 139.02 | 8 | 2 · 8 · 55,863 · 689,755 | 2 · 8 · 55,863 · 689,755 |
| day | all | 5,399 | 598.86 / 247.60 / 244.27 / 255.24 | 1477.16 / 176.74 / 181.23 / 192.77 | 8 | 4 · 12 · 78,807 · 902,328 | 4 · 12 · 78,807 · 902,328 |
| day | switch | 1,440 | 1307.19 / 136.83 / 141.42 / 154.95 | 1051.25 / 90.38 / 85.18 / 94.60 | 11 | 2 · 4 · 29,119 · 369,407 | 2 · 4 · 29,119 · 369,407 |

#### Restored, shared events table

The server peak during the warm pass rose from 142.87 to 155.86 MiB. The 20 fresh processes took 6,434–13,381 ms each to report ready, with a median of 10,096.5 ms. Their highest process peak was 124.86 MiB. The one-channel hour decoded 16,384 rows. MCP delivered 60 buckets over 9 pages for the switch in 106.00 ms of server execution. The dashboard and editor matched the SQL reference.

| Span | Set | Buckets | Graph ms | SQL ms | Index µs | Graph reads | SQL reads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| hour | empty | 0 | 662.29 / 52.44 / 66.80 / 75.42 | 197.55 / 6.83 / 7.22 / 13.10 | 10 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| hour | one | 60 | 1657.96 / 95.28 / 117.65 / 137.77 | 1146.03 / 59.42 / 64.49 / 81.64 | 7 | 1 · 2 · 16,384 · 229,175 | 1 · 2 · 16,384 · 229,175 |
| hour | subset | 120 | 1440.78 / 180.73 / 115.50 / 151.10 | 1044.52 / 91.56 / 66.84 / 85.52 | 6 | 1 · 3 · 24,576 · 334,122 | 1 · 3 · 32,768 · 470,321 |
| hour | all | 240 | 1550.05 / 125.94 / 127.79 / 135.04 | 1076.55 / 105.78 / 97.24 / 106.56 | 8 | 1 · 5 · 40,960 · 416,022 | 1 · 5 · 57,344 · 722,832 |
| hour | switch | 60 | 1534.17 / 98.82 / 101.81 / 115.34 | 1167.56 / 63.35 / 62.96 / 76.78 | 12 | 1 · 3 · 32,768 · 470,321 | 1 · 3 · 32,768 · 470,321 |
| day | empty | 0 | 1275.17 / 50.37 / 50.16 / 57.02 | 614.99 / 6.22 / 6.98 / 8.27 | 8 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| day | one | 1,440 | 1371.92 / 198.06 / 202.91 / 225.54 | 558.38 / 152.21 / 148.25 / 166.19 | 8 | 4 · 9 · 73,728 · 941,505 | 4 · 9 · 73,728 · 941,505 |
| day | subset | 2,880 | 1880.60 / 361.44 / 387.70 / 423.37 | 1236.83 / 182.81 / 189.19 / 202.22 | 6 | 4 · 13 · 106,496 · 1,279,213 | 4 · 13 · 139,264 · 1,788,679 |
| day | all | 5,399 | 2388.35 / 514.70 / 495.57 / 517.67 | 332.53 / 252.99 / 258.67 / 290.13 | 8 | 4 · 17 · 139,264 · 1,439,562 | 4 · 17 · 229,376 · 2,829,080 |
| day | switch | 1,440 | 210.88 / 194.20 / 173.79 / 180.63 | 139.28 / 139.10 / 127.35 / 132.07 | 15 | 4 · 10 · 90,112 · 1,183,381 | 4 · 10 · 90,112 · 1,183,381 |

#### What to take from these timings

- Empty queries avoided all sample I/O. For one meter over one hour, both layouts read one file and two groups. The median was 77.15 ms for the table and 117.65 ms for the shared source. The direct queries took 39.11 ms and 64.49 ms respectively.
- Process-cold latency is materially higher. For example, the first one-meter hour on the table took 2,658.41 ms after startup. Its file and row-group counts were unchanged. Process, filesystem and query initialization can all affect this comparison. The host was also running development checks during parts of the restart pass.
- On the full-day, four-channel events case the graph read 49% fewer bytes than the direct UNION ALL but took 495.57 ms at p50 versus 258.67 ms for direct SQL. Fewer reads do not guarantee lower latency. Profile the binding join, series-key construction and grouping before optimizing the storage reader. Separate-source queries also pay per-table planning costs.
- The highest warm graph p95 across these 20 real-data cases was 517.67 ms. The two measured layouts covered **four selected channels each**. Their history sizes describe the source tables. These measurements do not predict the cost of selecting every field in the database, running with many concurrent clients or using a release build.

### Synthetic comparison

The same checks run on small public fixtures generated by [graph-bench.mjs](../api/graph-bench.mjs). These cover both source layouts in CI. Their scan totals include small files and test-only values. They are useful for detecting regressions and do not estimate full-history throughput.

#### Generated, one table per signal

The server peak during the warm pass rose from 77.57 to 96.01 MiB. The 20 fresh processes took 264–279 ms each to report ready, with a median of 271 ms. Their highest process peak was 81.89 MiB. The one-channel hour decoded 4 rows. The dashboard and editor matched the SQL reference.

| Span | Set | Buckets | Graph ms | SQL ms | Index µs | Graph reads | SQL reads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| hour | empty | 0 | 63.11 / 44.69 / 44.17 / 52.48 | 12.21 / 4.33 / 3.88 / 4.78 | 9 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| hour | one | 4 | 80.15 / 60.00 / 53.34 / 70.97 | 75.37 / 27.72 / 26.32 / 30.80 | 8 | 1 · 1 · 4 · 398 | 1 · 1 · 4 · 398 |
| hour | subset | 8 | 110.28 / 65.79 / 73.04 / 84.70 | 69.04 / 40.78 / 43.63 / 48.60 | 7 | 2 · 2 · 8 · 809 | 2 · 2 · 8 · 809 |
| hour | all | 16 | 126.82 / 84.45 / 82.56 / 94.86 | 136.26 / 74.29 / 70.88 / 75.67 | 8 | 4 · 4 · 16 · 1,617 | 4 · 4 · 16 · 1,617 |
| hour | switch | 4 | 103.64 / 73.35 / 68.93 / 80.69 | 72.48 / 40.45 / 39.30 / 54.96 | 14 | 2 · 2 · 4 · 809 | 2 · 2 · 4 · 809 |
| day | empty | 0 | 65.93 / 48.63 / 47.97 / 54.77 | 11.69 / 4.70 / 4.49 / 5.04 | 9 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| day | one | 96 | 76.72 / 58.10 / 58.72 / 65.62 | 54.47 / 27.68 / 30.02 / 36.48 | 8 | 1 · 1 · 96 · 398 | 1 · 1 · 96 · 398 |
| day | subset | 192 | 101.69 / 78.33 / 70.12 / 74.59 | 62.96 / 45.69 / 46.11 / 55.35 | 8 | 2 · 2 · 192 · 809 | 2 · 2 · 192 · 809 |
| day | all | 384 | 133.18 / 97.24 / 89.51 / 94.31 | 108.51 / 76.45 / 76.70 / 88.44 | 7 | 4 · 4 · 384 · 1,617 | 4 · 4 · 384 · 1,617 |
| day | switch | 96 | 104.13 / 70.26 / 70.36 / 76.03 | 70.93 / 51.06 / 42.59 / 47.23 | 22 | 2 · 2 · 96 · 809 | 2 · 2 · 96 · 809 |

#### Generated, readings with occurrence

The server peak during the warm pass rose from 77.08 to 96.36 MiB. The 20 fresh processes took 261–277 ms each to report ready, with a median of 268.5 ms. Their highest process peak was 81.91 MiB. The one-channel hour decoded 5 rows. The dashboard and editor matched the SQL reference.

| Span | Set | Buckets | Graph ms | SQL ms | Index µs | Graph reads | SQL reads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| hour | empty | 0 | 59.43 / 47.27 / 46.98 / 62.67 | 16.82 / 3.94 / 4.05 / 6.53 | 11 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| hour | one | 5 | 106.09 / 93.72 / 94.81 / 119.86 | 45.47 / 29.63 / 31.19 / 39.69 | 9 | 1 · 1 · 5 · 984 | 1 · 1 · 5 · 984 |
| hour | subset | 10 | 123.58 / 118.98 / 107.04 / 119.27 | 65.92 / 47.67 / 48.84 / 56.73 | 9 | 1 · 1 · 10 · 984 | 1 · 1 · 10 · 1,968 |
| hour | all | 20 | 126.14 / 106.36 / 101.63 / 111.64 | 108.63 / 89.21 / 84.83 / 99.11 | 12 | 1 · 1 · 20 · 984 | 1 · 1 · 20 · 3,936 |
| hour | switch | 5 | 161.97 / 145.98 / 140.73 / 214.29 | 63.77 / 49.88 / 48.63 / 59.38 | 16 | 1 · 1 · 5 · 1,968 | 1 · 1 · 5 · 1,968 |
| day | empty | 0 | 59.97 / 43.50 / 40.25 / 52.22 | 11.00 / 4.20 / 3.95 / 4.31 | 8 | 0 · 0 · 0 · 0 | 0 · 0 · 0 · 0 |
| day | one | 97 | 127.67 / 84.57 / 86.56 / 103.12 | 53.88 / 34.03 / 31.36 / 35.85 | 7 | 1 · 1 · 97 · 984 | 1 · 1 · 97 · 984 |
| day | subset | 194 | 120.61 / 111.94 / 106.79 / 121.94 | 66.90 / 52.89 / 48.60 / 57.87 | 7 | 1 · 1 · 194 · 984 | 1 · 1 · 194 · 1,968 |
| day | all | 388 | 128.67 / 104.38 / 106.07 / 121.57 | 106.08 / 88.46 / 82.42 / 90.42 | 8 | 1 · 1 · 388 · 984 | 1 · 1 · 388 · 3,936 |
| day | switch | 97 | 211.67 / 123.39 / 141.40 / 154.06 | 64.58 / 44.12 / 47.81 / 53.92 | 12 | 1 · 1 · 97 · 1,968 | 1 · 1 · 97 · 1,968 |

## Network drawing

`node api/graph-view.mjs` measures the drawing of the dashboard at its limit. It builds a plant of 1,221 nodes and 2,600 links with cycles and several parents, and loads pages until 1,000 nodes and 2,000 links are drawn. Headless Chrome runs without the frame rate limit of a display, so a frame takes as long as its work. Run it on an idle machine. Set `GRAPH_SHOTS` to a directory to keep screenshots.

Results on 2027-01-02 on a Windows laptop with Intel Iris Xe graphics, range of three runs with a viewport of 1,600 × 1,000 pixels:

| Action with 1,000 nodes and 2,000 links | Median frame | 95th percentile |
| --- | --- | --- |
| Move, all nodes visible | 5 ms | 18 ms |
| Move, zoomed in | 9–15 ms | 18 ms |
| Zoom in and out | 17 ms | 18 ms |
| Drag a node with 20 links | 6–8 ms | 18 ms |

In two of seven further runs, while other builds and tests used the same machine, zooming reached 35 and 38 ms at the 95th percentile.

| Loading | Time |
| --- | --- |
| Layout of all 1,000 nodes, including drawing | 0.8–0.9 s |
| Next page of 250 nodes, from 250 to 500 nodes | 0.7–1.0 s |
| Next page of 250 nodes, from 750 to 1,000 nodes | 1.1–1.3 s |

The layout runs in slices of about 12 ms. No task blocked the page for 50 ms or longer, neither during the layout nor while the new elements were added.

The target was 33 ms per frame for 95 percent of the frames. SVG stays below it, so a second implementation with Canvas was not needed. SVG also gives each node a name and a focus for keyboards and screen readers. The limits of 1,000 nodes and 2,000 links come from this measurement.
