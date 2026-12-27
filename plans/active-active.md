# Active-active SQL and measurements for MonsterDB

**Status** — Implemented for two independent SQL and measurement writers. The [operator guide](../docs/active-active.md) covers the exact contract, examples, recovery and limitations. The [active/passive pair](two-node-redundancy.md) continues to have one writer.

## Scope

Both writers automatically accept ordinary SQL transactions and observations for native time-series tables with nullable measurement fields. Both serve queries against local copies. Only the catalog owner can create databases and tables, change settings, resolve measurement conflicts and write measurements with required fields. Each session stays on the endpoint where it started.

**Changed since:** the newest value now wins for measurements by default, also with required fields. The review of disputed fields described here applies to tables created with `CONFLICTS REVIEW`. See [newest value wins for measurements](measurement-conflicts.md).

Two endpoints accepting writes can mean several things.

| Design | While connected | If the connection breaks |
| --- | --- | --- |
| Forward writes to one leader | Clients can use either endpoint. One log orders everything. | Only the side with the writer can commit. |
| Divide ownership by table or device | Each owner commits its share. Both machines do useful work. | A surviving node cannot take over an absent owner's keys safely without fencing. |
| **Two independent writers** | Each node commits locally and sends changes to the other. | Both accept the same primary keys and series. Local results may differ until changes are exchanged. |

The third option fits two independently operating sites. During a partition, both clients can successfully insert machine ID 7 with different properties. The newest committed row wins after reconciliation. Global uniqueness at the moment of admission requires a majority cluster.

## A concrete outage

Start with the same history on A and B. Both have processed batches through **A100, B60**. The counters belong to the writers. They count batches, independently of sensor timestamps and local Raft positions.

| Event | Node A has applied | Node B has applied | Work to do |
| --- | --- | --- | --- |
| Link fails | A100, B60 | A100, B60 | Both keep accepting SQL and measurements. |
| Both continue recording | A104, B60 | A100, B63 | A owes B four batches. B owes A three. |
| B powers off, A continues | A110, B60 | A100, B63 on disk | Preserve B61–B63, including any data already compacted on B. |
| B restarts | A110, B60 | A100, B63 | Send A101–A110 to B and B61–B63 to A. |
| Both integrate and verify | A110, B63 | A110, B63 | Same logical data at this position. Continue streaming newer batches. |

If B was down from the start, there is no B61–B63. Only A sends data. If B had already recorded an unsent batch before it crashed, that batch must survive recovery. **Never overwrite a returning writer with a snapshot just because the other node has more rows, a newer file, or a larger log index.**

If a collector writes only to a failed endpoint, MonsterDB cannot capture those missing readings. Use a collector with a persistent buffer and endpoint failover, or send identical timestamped samples to both. Independent writes can improve availability. Both nodes still store the entire dataset and eventually process every distinct reading.

An enrolled node with its original intact storage can restart alone and resume ingestion under the one-copy policy after local recovery. It must honor any persisted maintenance fences. A restored backup, a replacement host or a missing identity needs explicit enrollment. Never run two copies of a writer directory. An isolated node cannot detect a clone on another host.

## What constitutes the same reading?

Use the stable table identity, time in nanoseconds and the complete canonical tag set. For the [original SCADA layout](../docs/scada-import.md) that includes `tag`, `type` and `occurrence`. Other schemas may have different tags. Two legitimate samples with one timestamp need a stable differentiator supplied at the source. Never allocate occurrence numbers independently at the receivers.

Treat incoming samples as observations. Each supplied field is independent. A correction is an explicit operation. This changes the [usual overwrite behavior](../docs/ingestion.md#verify-the-result) for automatically eligible tables in this deployment. Applications relying on arrival-order overwrites should stay on the current pair.

For a single point on machine M7 at 12:00 UTC, the following are examples of the merge.

| A supplies | B supplies | Both eventually show |
| --- | --- | --- |
| temperature 21 | temperature 21 | One point, one temperature. |
| temperature 21 | pressure 4 | One point with both fields. |
| temperature 21, pressure 4 | temperature 23 | Pressure 4. Temperature is disputed. Retain 21 and 23 for review. |
| temperature 21, occurrence 1 | temperature 23, occurrence 2 | Two points, assuming occurrence is a tag. |
| Temperature at 12:01 | A delayed reading at 11:50 | Both points, even after the 11:50 partition was compacted. Existing bulk seals still apply. |

### A deterministic conflict rule

1. Ingest a patch containing just the supplied fields. For each field start at revision zero. An omitted field has no effect. An explicit SQL NULL is a value distinct from absence, JSON null and a conflict.
2. Keep the highest **correction revision** per point and field. At the same revision take the union of distinct typed values. Compare their canonical stored representation. Preserve original JSON text and treat each JSONB value as one field. Recompute generated columns from resolved source fields. Never combine JSON object members implicitly.
3. One candidate yields that value. Multiple distinct candidates at the same revision create a conflict. For the pilot allow only nullable measurement fields. Return SQL NULL for the disputed field, expose the conflict explicitly in a queryable system view and show a warning and count in the dashboard. Keep every undisputed field. Grafana should show a gap for the disputed value. Test missing values, counts and averages through every query adapter.
4. An operator can resolve a field on the designated writer once both sides have reconciled. Check the expected revision and candidate set, record the alternatives and decision, then emit the chosen value at the next revision. Serialize resolutions and audit them. A replay of the original observation cannot undo a correction. For the pilot, close admission for the affected key on both nodes, drain through a common position, resolve, then reopen. Interrupted operations resume by ID.

The rule can be checked independently for each field. For any collection of patches, the result consists of all distinct values at its maximum revision. A partial merge can safely discard lower revisions because no later merge can reduce that maximum. Set union ignores repeats and order. For example, resolving temperature to 22 at revision one survives a delayed retry of 23 at revision zero, and pressure stays 4.

The common case stores one value. Keep conflict candidates in a disk-backed structure and bound memory use and admission if a producer repeatedly reuses a key. A later option for collectors with a trustworthy monotonic source revision is to select the highest source revision automatically. Never compare the two computers' clocks or use the measurement timestamp to order corrections to that same point.

## Write path and durability

Use a separate storage mode with an explicit identity and format version. Two independent writers cannot share one Raft log. Keep the current active/passive and majority implementations intact. Prototype a local durable journal on each node with one sequencer for applying both local and received batches. Reuse the existing local snapshot and query machinery.

1. Provision both writers from the same verified catalog and baseline. Record the deployment ID, writer IDs, unique writer incarnations, schema version, table IDs and the merge policy. A copied database must never create a second instance of the same writer.
2. Support Line Protocol and autocommit SQL inserts into predeclared measurement tables. Require explicit sample times and stable tags. Validate the entire packet before admission. Reject schema inference, conflicting assignments within one packet, writes into sealed ranges and mixed batches spanning different write policies. Preserve atomic publication for packets spanning multiple eligible measurements.
3. In one durable transaction allocate the next local sequence and store the accepted batch, schema identity, field masks, typed values, retry receipt and obligation to send it. Publish the resulting local read snapshot as one unit. After a crash replay durable batches newer than the last checkpoint. A remote batch keeps its original identity and is never echoed back as a new local write.
4. Track the highest **contiguous durable** and **contiguous applied** sequence separately for each origin. A missing batch blocks advancement past the gap. A duplicate with the same ID and bytes is harmless. Different bytes for the same origin sequence stop synchronization and raise an integrity alarm.
5. Acknowledge two copies when both disks have the batch. Offer an explicit availability policy allowing local success while disconnected or after a timeout. Persist the degraded state first. Report copy count and a batch token in the response and dashboard. A strict two-copy policy returns an uncertain outcome on timeout if already committed locally. A single-copy write can be lost if its only disk is destroyed.

Use a stable producer and request ID with a payload digest for cross-endpoint retries. The same observation arriving under two journal IDs still contributes one visible value. Reusing an ID with different content must raise an incident and preserve both requests for inspection. Disconnected nodes cannot globally reject conflicting reuse up front. Keep replication progress independent of the current 24-hour client receipt lifetime. The pilot supports setting values only, with no retryable increments or other non-idempotent effects.

Queries pin one local generation containing the catalog, merged values and applied positions. A local success is immediately visible there. A client moving to the other endpoint may supply the token and wait for application or receive an explicit timeout. A locally current read during a partition cannot include unknown writes from the other side.

## How the Parquet files converge

Keep three different types of data separate.

| Data | Transfer and recovery |
| --- | --- |
| Sealed historical imports | Provision a common manifest. Copy missing immutable segments once by content hash. Verify identity, size and digest before publication. A normal outage does not require recopying unchanged history. |
| Unsent changes | Replay recent journal entries. For longer outages, pack contiguous batches into compressed immutable Parquet files per origin. Include sequence bounds, batch boundaries, field masks, corrections and checksums. These files are a delivery queue and are excluded from query scans. |
| Local query files | Apply incoming patches through the same deterministic merger used for local writes. Write new blocks for affected UTC days and compact locally. Keep merge metadata durable with the rows. Rebuild local indexes as needed. |

For example, A may have compacted Monday into one file while B still has eight Monday files. Copying all nine into one scan would count shared history twice. Exchange the missing changes, update the affected keys and let each node build its own Monday files. A's single file and B's eight can already represent identical data.

### Reconnect protocol

1. Authenticate the peer and verify deployment, incarnation, format, catalog and policy. Exchange positions for both origins. Resume each direction independently with bounded memory and bandwidth. Give live writes a share of the bandwidth while preserving apply order.
2. For a short outage, stream missing batches. For a long outage, transfer missing packs to staging, resume at verified boundaries and then stream the remaining tail. Sync and checksum before publishing. The receiver can replay a pack incrementally, committing each batch and its progress atomically. A crash or lost acknowledgment must be safe to retry.
3. Replace journal entries with packs only after durable pack publication. Retain unsent data across checkpoints, log trimming and compaction. Reclaim it only after the partner has a durable recovery path through that position. Use a disk reserve and backpressure before exhaustion. Never discard an unacknowledged range to make space.
4. Compare both sides at exactly the same positions. In the pilot briefly stop new admission on both sides after catch-up, exchange each origin's final position, drain through both positions and pin the resulting local snapshots. Resume admission before hashing. Set a timeout that reopens admission and leaves verification pending if the barrier fails. Later, reconstruct a common cut from retained versions to remove this pause.
5. Compare canonical logical digests by table, UTC day and bounded key range. Include correction versions, conflicts, deletes and catalog identity. Exclude local commit order, compression, file boundaries and caches. Maintain dirty ranges so routine reconnects avoid a full historical scan. Report the last verified cut separately from current lag.
6. On a gap or digest mismatch, keep both local histories. Compare affected ranges, transfer versioned records and merge them in staging, then replay any writes since the pinned cut before atomic publication. Verify again. If the necessary evidence is missing, block automatic replacement and require supervised repair. For a genuinely empty replacement, fence the former writer, assign a new incarnation, seed a verified snapshot and replay its tail. Report any lost single-copy interval as unknown.

The first prototype can retain all unsent packs and stop on unexpected gaps. Automated range repair follows once it passes crash and corruption tests. Keep tombstones, correction floors and retry evidence through compaction. Block deletes, retention expiry, table recreation and new bulk seals on shared measurements until a coordinated policy prevents old data from reappearing.

### Sizing an outage

At 6,000 readings per second a 24-hour outage creates **518.4 million readings** to deliver. At an illustrative 32 compressed bytes per reading the queue alone needs about **16.6 GB**. Measure real bytes per reading on SCADA and also reserve room for local query files, staging and compaction. If the receiver can apply 18,000 readings/s while 6,000 new readings/s continue arriving, clearing that backlog takes about **12 hours**. At or below the incoming rate it never catches up. Display the measured net drain rate and avoid reporting a completion time when it is nonpositive.

## SQL, schema and operations

- **Ordinary SQL tables** have local snapshot transactions with primary-key uniqueness and optimistic conflict checks. Apply decided rows and tombstones atomically at the peer. Keep the newest whole row per key. A transaction can win some keys and lose others during reconciliation. Applications requiring global serial ordering should use the majority deployment.
- **Ordering and deletion.** Every frame carries an origin clock covered by its digest. Generate a hybrid logical timestamp from server time at submission and both applied heads. Compare UTC nanoseconds, then logical counter, then writer ID. Store one stamp per live ordinary transaction using the local MVCC version already persisted for each row and tombstone. Once both applied origin clocks reach a stamp, strict ordering and gap checks exclude all older arrivals. At that point its comparison metadata is redundant. Local snapshot conflict checks keep using the MVCC version.
- **Catalog and import.** Only a connected catalog owner can create databases and tables. Keep existing schemas stable and bulk seals intact. Automatic catalog failover, online schema alteration and new bulk imports require additional coordination. Data changes to ordinary tables can continue with either writer offline.
- **Dashboard and GraphQL** show per-node ingest availability, catalog ownership, skipped stale SQL rows, accepted copy count, durable and applied positions in both directions, oldest unsent batch, queued bytes, disk headroom, transfer and apply rates, last verified cut, unresolved conflicts and affected series. Separate local readiness from replication status. Log loss and recovery once per transition. Show one-copy risk on the surviving writer. Grant access to conflict content only for authorized databases.

## Where this touches the current implementation

| Existing code | Required boundary |
| --- | --- |
| [Ingestion](../src/ingest.rs) and [key encoding](../src/schema.rs) | Capture supplied fields before `merge_batch` fills gaps from a local row. Agree on schema IDs and column order before independent writes. |
| [Engine](../src/engine.rs) and [tables](../src/table.rs) | Keep the local scalar apply index for snapshots. Add separate origin positions and per-field merge state. Apply the resolved point once so indexes, aggregates, latest-N and fast counts remain correct. |
| [Checkpoint publication](../src/replication/machine.rs) and [file transfer](../src/replication/rpc.rs) | Reuse pinning, verified staging and atomic manifest publication. Include both origin positions and recovery metadata. Install a complete peer snapshot only on empty or explicitly fenced replacement storage. |
| [Pair recovery](../src/replication/log.rs) and [pair roles](../src/replication/pair.rs) | Today's former-writer recovery archives divergent state and reseeds. A two-writer deployment must reconcile both sides before releasing either history. Keep its mode and recovery path separate. |
| [Bulk imports](../src/bulk.rs) and [retry storage](../src/receipts.rs) | Preserve inclusive time seals across all tags. Separate short-lived request receipts from durable replication and conflict history. |

## Acceptance criteria

1. **Merge model.** Check all delivery orders, duplicate batches, different fields, explicit NULL, JSON, occurrence tags, equal and unequal values, later corrections and replay of old data. Compare canonical logical state including unresolved alternatives. Measure metadata overhead per point.
2. **Disposable two-node lab.** Use two new directories and distinct loopback ports. Test A down, B down, a network split with both writing, both restart orders, lost replies and replay beyond 24 hours. Verify queries during outages and identical SQL, InfluxQL and PromQL results after convergence. Verify both endpoints accept SQL transactions. Exercise equal clocks, clock rollback, update/delete conflicts, primary-key collisions, local rollback and atomic publication of winning rows.
3. **Storage and failure tests.** Force journal rotation, independent compaction, delayed samples, interrupted pack transfer and crashes on either side of manifest publication. Fill the queue, damage a pack, restore an old backup and attempt duplicate writer IDs. Require bounded memory, visible errors, no silent loss and no resurrection.
4. **SCADA trial.** Restore a verified backup into isolated copies, keeping the running pair untouched. Add a new live table. Sustain at least 6,000 readings/s with hot and historical queries. Record disk usage, acknowledgment latency, catch-up rate, bytes retransmitted and time to verification. Require zero retransmission of unchanged valid historical segments in routine catch-up. Compare logical digests and exact query fixtures after repeated outages.
5. **Rollout gate.** Exercise independent hosts and disks before deployment. A rollback must first reconcile both streams and export a verified single history. Reusing an old active/passive directory after new writes would omit data.

## Delivered boundaries

- The [journal](../src/active.rs) uses [row ordering](../src/active/rows.rs) for ordinary SQL and [field merging](../src/active/merge.rs) for shared measurements. The connected catalog owner can create tables and databases. Membership, schema changes to existing tables, new bulk seals and owner transfer require a different deployment workflow. The per-point correction selects one of the recorded values. Admission is fenced until the operation is safe to release.
- The [outbox](../src/active/queue.rs) checkpoints immutable Parquet packs. The [protocol](../src/replication/dual.rs) streams their verified batches and resumes at the first missing sequence. Both nodes restore an identical verified archive initially. Hourly proofs for touched days are reusable. A sequence gap, lost acknowledgment history, incompatible identity or logical mismatch blocks normal reconciliation. Automated range repair and automatic replacement remain future work.
- The status and [GraphQL resolver](../src/management/dual.rs) expose a common verified cut separately from the live heads. Current retry receipts can detect conflicting request IDs. Incidents retain the producer, ID, both fingerprints and sequence references. Conflicts preserve typed alternatives. Client retry IDs may expire after 24 hours. Collectors should provide stable sample tags and preserve their own request bodies for forensic replay.
- The local trial shares hardware and a failure domain. Independent-host power-loss and storage-failure qualification is a deployment gate.

## Reproducible tests

Run these commands from the repository root with the dependencies in the [test guide](../docs/testing.md).

```powershell
cargo test --locked --all-features
cargo build --locked --features test-controls --bin monsterdb
$env:MONSTERDB_BIN = (Resolve-Path .\target\debug\monsterdb.exe).Path
npm --prefix api run test:active-active
npm --prefix api run test:active-active-faults
# One part: npm --prefix api run test:active-active-faults -- --clocks (or --strict, --pressure, --loss, --journal)
npm --prefix api run test:active-active-secure
npm --prefix api run test:active-active-ui
```

| Test | Pass criteria |
| --- | --- |
| [Merge and storage](../src/active/tests.rs) | Delivery permutations, late and repeated observations, omitted and explicit nulls, JSON and JSONB, bounded alternatives, wide complementary documents, cache invalidation, damaged partial packs, invalid ACKs and receipt expiry. |
| [Two live writers](../api/active-active.mjs) | Both endpoints accept observations and SQL transactions during isolation. Verify same-key winners, deletes, rollback, automatic discovery and database isolation. Checkpoint, restart, merge, compare SQL, InfluxQL, PromQL and GraphQL, then reject stale corrections and preserve prior decisions. |
| [Clocks, strict mode and load](../api/active-faults.mjs) | Shift one writer's clock by an hour while connected and during a split, hold and then accept its changes, reset clocks with a restore, reject strict writes before commit, block every client write permit, run 400 producers and keep one writer idle. |
| [Failures](../api/active-faults.mjs) | Crash on both sides of manifest publication, lose a reply, fill the queue, interrupt incoming replay, interrupt a correction, inspect a producer incident, restore a new pair and reject incompatible seeds. |
| [Permissions](../api/secure.mjs) | Authenticated peers, catalog owner 2, strict two-copy policy, correct role checks, timeout retry, no foreign log append. |
| [Browser](../api/active-ui.mjs) | Dashboard pause and reconnect, conflict review, corrected SQL value and history on the other writer at mobile width. |
| [Load](../api/active-load.mjs) | Live writes from both sides while a previous backlog drains. Verify a common cut before writes stop. Compare every replayed timestamp and value with the source in bounded pages. Separate the floating-point SUM tolerance from exact sample equality. |

### Local SCADA results

On 2026-12-26 two Windows debug processes restored the same verified backup into separate directories. The backup contained 9,636 files and 277 time-series tables with 2,349,067,634 catalogued rows. Both writers identified all 277 automatically. The harness compared the full catalog and counted the three largest historical tables on each node. It wrote to separate test tables and replayed 256 sampled values from `PV.Calc.FlowWatt`. It checked every replayed timestamp and value on both writers in bounded pages.

| Experiment | Observed result |
| --- | --- |
| Disconnected SQL transactions | Both writers inserted, updated, deleted and rolled back rows. Each skipped two older row changes on replay. A stale snapshot failed the whole transaction. JSONB and primary keys agreed after reconnect. |
| Disconnected ingestion | 240,000 samples in 7.42 s across both writers, 32,356 samples/s. The 95th percentile for a 3,000-point request was 199 ms. Both queues survived a checkpoint. |
| Reconnect after the split | 20,416,958 encoded payload bytes queued and exactly that many sent. Matching logical digests in 8.37 s. No historical Parquet files transferred. |
| Live catch-up | A 72,000-point backlog drained in 2.64 s. The first common state was verified after 5.24 s while another 192,000 samples arrived at 8,045 samples/s. The 95th percentile for a 1,000-point request was 346 ms. |
| Storage | Each data directory grew about 21.66 MiB from before the disconnected load to its checkpoint with 120,000 outbound samples. The queue budget counts encoded payload, 85.07 bytes per point in this workload, before compression. |
| Restart | Each surviving writer committed SQL and measurements with the peer down. Both original directories rejoined with empty queues, matching digests and one intentionally unresolved measurement field. |

These are local functional measurements on one machine. The two processes share a disk, CPU and clock. The live test targets about 8,000 samples/s. These figures do not establish peak throughput, host isolation or the cost of a physical network.

### SCADA fixture on Windows

The full fixture is opt-in. It requires the standalone `scada-single` dataset with `PV.Calc.FlowWatt`, enough disk space for separate copies and a fresh `D:\MonsterDB\active-active` directory created by the script. The script exclusively locks the offline source. If an active-active lab exists, use the repeatable checks below. Keep its writers stopped while the test harness owns their ports.

```powershell
cargo build --locked --bin monsterdb
$env:MONSTERDB_BIN = (Resolve-Path .\target\debug\monsterdb.exe).Path
.\scripts\copy-pair-seed.ps1 -ActiveActive
node api/pair-seed.mjs --active-active
node api/active-active.mjs --restore
node api/active-active.mjs --scada
node api/active-active.mjs --recheck
```

Both writer directories, `seed.json`, the verified archive and JSON results stay inside the lab. The harness stops only processes that it started. The ordinary lab uses HTTP 24480 and 24490, PostgreSQL 24481 and 24491, peer 24482 and 24492, and dashboards 24483 and 24493. Run `--scada` once after restoration. Use `--recheck` to validate existing data, `--stream` for another live catch-up test, or `--workload` for repeated split, load and outage tests. The last two append fresh signal IDs. For an independent clean rerun using the same backup append `--trial` to the restore, scada and recheck commands. This uses fresh storage in `trial` and ports 24680 through 24693.
