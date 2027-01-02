# Manual consolidation of MonsterDB files

> **Changed on 2027-01-02:** bulk uploads are merged into ordinary Parquet files (`MERGE_BULK`), not packed. Packs would have been unreadable for other tools. The sections about `PACK_BULK`, `.mdbbulk` files and the pack map are obsolete. See [combine files manually](../docs/operations.md#combine-files-manually).

[Issue 37](https://github.com/vogler75/monster-db/issues/37) proposes a preview and a manual action for a cluster administrator working on one table on one node. Start with immutable bulk imports. They can account for most files, and no existing merge touches them. Add a separate action for small checkpoint files. Leave automatic maintenance and the operating system filesystem in place.

## What can improve

Count distinct live files on the node. A table can reference a file that another table also uses. A smaller file count can reduce directory work and file opens. It does not guarantee better compression, faster queries or smaller backups.

| Source in [the file list](../docs/management.md) | Action | Reason |
| --- | --- | --- |
| `bulk` | Pack complete Parquet uploads into a larger immutable file. Keep a byte range for each upload. | An upload seals its own interval. Its original bytes identify retries. Combining intervals would also seal writable gaps. |
| `checkpoint` | Rewrite the indexed part of one partition through the existing writer when it can become one file. | A quiet table can retain several small files below the automatic merge threshold. |
| `slice` | Report separately and keep the [background merger](../src/slices.rs). | One sorted time slice can already span several files of up to 2,097,152 rows or about 256 MiB each. |
| Mounted archives and external tables | Exclude. | The operator owns these files outside the native storage lifecycle. |

The [checkpoint measurements](../docs/benchmarks.md#live-time-slices-and-checkpoint-files) and [issue 34](https://github.com/vogler75/monster-db/issues/34) support keeping the existing writer limits. In [table.rs](../src/table.rs), the automatic heuristic counts 500,000 narrow rows as 16 units of 32,768 rows. Five files with no obsolete rows trigger neither the current nor the settled-day rule. The writer itself can fit 1,048,576 rows or about 64 MiB in one file. The global `/test/compact` also rewrites singletons and is restricted to test builds.

### Checks on disposable data

- On a Windows debug server with `test-controls`, repeated the numeric part of [bench-checkpoints.mjs](../api/bench-checkpoints.mjs). Five checkpoints of 100,000 points for 1,000 series in one UTC day produced five files totaling 1,584,551 bytes. The forced merge produced one file of 1,766,183 bytes, **11.5% more**. The fingerprint matched at index 102. Restart advanced the index to 103, which enters the fingerprint, so the restart check compared every timestamp, tag and value against the generator. All 500,000 matched.
- Exported eight synthetic two-row Parquet files, each crossing midnight. Uploaded each to another table, wrote their exact bytes consecutively to one 12,008-byte test file, read the ranges in reverse order and retried each upload. All eight hashes matched, all retries affected zero rows and the inventory stayed identical. A write inside a seal failed and a write between seals succeeded. This checks the byte representation and retry contract. The server still read standalone files.
- As a sizing example, 128 consecutive 3 MiB uploads of one table fit into seven 64 MiB containers (six groups of 21 and a pair). A 32 MiB cap needs 13 containers and 128 MiB needs four. Start at 64 MiB to bound copying, temporary space and the amount tied up by a partially deleted container. Compare all three in the prototype.

### Filesystem and format choices

Keep local storage with working locks, durable writes and replacement on the same volume. [NTFS](https://learn.microsoft.com/en-us/windows-server/storage/file-server/ntfs-overview) is a reasonable Windows baseline. On Linux, [Red Hat's comparison](https://docs.redhat.com/en/documentation/red_hat_enterprise_linux/9/html/managing_file_systems/overview-of-available-file-systems_managing-file-systems) favors XFS for concurrent large I/O and ext4 for smaller or low-concurrency workloads. A filesystem change alone leaves the number of segments unchanged. Test actual storage before migrating.

[Lucene compound files](https://lucene.apache.org/core/9_4_2/core/org/apache/lucene/codecs/lucene90/Lucene90CompoundFormat.html) demonstrate how to address individual files by offset and length. [Delta Lake](https://docs.delta.io/optimizations-oss/) scopes rewrites and makes a repeat run on unchanged data do nothing. [Iceberg](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/actions/RewriteDataFiles.html) bounds group size and concurrency. [ClickHouse](https://clickhouse.com/docs/concepts/best-practices/avoid-optimize-final) documents the cost of forcing a full merge. Keep Parquet row groups and pages independent of the file count to preserve [selective reads](https://parquet.apache.org/docs/file-format/configurations/).

## Operator workflow

1. Add `previewCompaction(tableId, mode, within)`, `startCompaction(planId, requestId)` and `compactionJob(id)` to [management GraphQL](../api/schema.graphql). Use `cluster_admin()` on every operation, `catalog::find_table` and the existing [UTC period parser](../src/management/files.rs). The optional period is a year, month or day. Require a whole table for ordinary data. Never accept a path.
2. Preview from pinned metadata without writing files or forcing a checkpoint. Return the node, table, mode, read index, selected groups, distinct input files, expected output files, input bytes, estimated temporary space and skips by reason. Distinguish logical segments, physical files, retired files awaiting deletion and unused bytes in partially occupied packs.
3. Bind a short-lived plan to the actor, node, stable table ID, schema revision, install epoch and exact input identities. Store IDs and counts after preview, release file pins. Run at most one manual job per node using the [export job pattern](../src/management/exports.rs). Match retries by actor and request ID, reject changed arguments and return `53300` for busy. Report actual published groups, files, bytes, skips and errors. A disconnected client can poll again. After restart preview the remaining work.
4. Offer **Preview** and **Run** on the table's Parquet files page. Show the selected node and temporary space before starting. Keep the two modes separate. No cluster fan-out, schedule, new node setting or production test route.

## Implementation order

### 1. Pack immutable imports (`PACK_BULK`)

- In [bulk.rs](../src/bulk.rs), visit `Table::runs` in start-time order. Select only complete loose runs contained in the requested period. A run may span UTC days. Skip hashes referenced more than once across the node. End a group at each excluded run, at 128 members or before exceeding 64 MiB. Leave singletons alone. Cap one job at 1 GiB of input and 256 groups, oldest first. Report remaining work.
- In [storage.rs](../src/storage.rs), stream the eight-byte magic `MDBBULK1` followed by the original bytes into a temporary file. Count the header in the cap. Verify each member against its original length and SHA-256, hash the full container and publish as `tables/<sha256>.mdbbulk`. Keep `bulk::Meta`, tag indexes, run versions, sealed intervals and logical fingerprints unchanged. The container is private to MonsterDB.
- Store a versioned **local** checkpoint envelope containing the existing manifest and a map from (table ID, run start, upload hash) to (container digest, total size, offset, length). Use a distinct record tag inside the checksummed checkpoint so old readers reject packed directories. Teach both [Disk::open](../src/replication/log.rs) and [Store::open](../src/replication/machine.rs) to decode it. Read old checkpoints unchanged. Leave the global format version, Raft commands, snapshot wire manifest and backup format alone.
- Replace direct opens of bulk paths with a bounded reader for loose files or ranges. Implement Parquet `Length` and `ChunkReader`, checked offset arithmetic, independent reads and a bounded async stream. Reject overlapping, out-of-bounds or mismatched mappings. Share a physical handle within a scan. Validate the container once per sweep and each member's digest. Honor quick startup, deferred verification and storage fault handling. Keep [scan counters](../src/scan_stats.rs) working.
- Use this reader for bulk scans, tag indexing, file details, downloads, [backup](../src/backup.rs) and [snapshot sending](../src/replication/network.rs). Stream only the requested original bytes. Restores and receiving peers may materialize loose files. Include all committed backing files in `Disk::rejoin`. Keep `monsterdb.segments` and `/bulk` logical and expose physical totals separately.
- A time delete drops whole original runs by the existing rule. Remove their mappings and retain the pack while any live member needs it. Never export dead bytes. Report the unused bytes. Repacking partially occupied containers can wait until measurements justify it.

### 2. Merge small checkpoints (`MERGE_CHECKPOINTS`)

Select a clean ordinary table partition or a past UTC day of a time series with at least two unshared checkpoint files, at most 1,048,576 indexed entries and at most 64 MiB of compressed input. Skip dirty, changed, shared, oversized or busy partitions. Keep slices separate even on a mixed day.

Extract the whole-partition merge from `Table::checkpoint_within`. Reuse `write_file`, its bounded batches and row groups, sorting, stored values, versions, purge filtering and ordinary-table tombstone horizon. Confirm deferred inputs first. Publish only a single output that reduces physical file count. If another file would be necessary, discard the attempt and report the skip. Show actual byte growth. Leave `crowded`, `settled` and automated budgets intact.

### 3. Publish both modes safely

- Stage one group at a time outside the publication lock on a blocking worker. Check free space before each group, allow for pinned generations and abort on insufficient space. Keep the existing file verification, sync and same-volume publication sequence, including [directory sync on Unix](https://man7.org/linux/man-pages/man2/fsync.2.html). Register staged outputs before making them visible to cleanup. Release input pins as soon as the worker finishes reading.
- Queue finished work like [time slices](../src/slices.rs). Piggyback on normal checkpoints during ingestion and request a snapshot when idle, even at the same log index. Bound the unpublished queue to 256 MiB and request publication at that limit. Let pending writes and urgent index moves take priority.
- In `Store::build` under `serial`, after applying finished slices, recheck the plan against the pinned state. Match table identity, schema, installation epoch, live references and input versions. For checkpoints also match partition state, purges and dirty keys. Skip stale groups without failing a Raft snapshot. Apply accepted replacements before `State::checkpoint_with_workers`. Unrelated tables follow normal checkpoint rules.
- In `Store::publish` commit the manifest and local map together in one immediate redb transaction. Rebuild the map from the published state on every checkpoint and clear it on loose snapshot installation. Extend `Table::adopt` to swap backing references only for still-matching live runs. Preserve newer data and deletes. Mark a group successful only after publication. A later failure leaves completed groups valid.
- Reclaim by physical file after the last live reference, reader, transfer and backup release it. Record obsolete bulk paths durably with publication. Existing `is_segment` only recognizes native system columns. Retry retirement even on idle nodes and after restart, checking all current and incoming pins. Only remove verified, owned files. Never discover live data by directory listing.

## Acceptance and rollout

- [ ] Preview has no storage side effects. Check authorization, request retries, job limits, stale plans, no-op reruns, shared files, mixed sources, drop and recreate, and files on both sides of UTC midnight.
- [ ] Reproduce the five-to-one merge and eight-upload test above through the new API. Verify original hashes, range isolation, overlap rejection, writes in gaps, time deletes, late data, nullable columns, tag filters, generated fields and transaction conflicts. Compare fingerprints only at equal indexes.
- [ ] Exercise pinned reads, backups, restore, snapshot install, replicas with different layouts and idle cleanup. Kill before and after the redb switch. Inject full disk, truncated packs, damaged mappings and corrupted members. Recovery must select a complete generation or reject corruption.
- [ ] Compare loose files with 32, 64 and 128 MiB packs on Windows and Linux. Record distinct files, actual opens, bytes read and rewritten, peak disk and memory, restart, backup and transfer times, ingest rate and p50/p95 point, recent and historical scans. Require 128 to seven physical files on the 3 MiB fixture with zero further writes on repeat. Investigate sustained latency or throughput regressions before enabling the action. Packing preserves every Parquet footer.
- [ ] Add targeted storage, process, Raft, GraphQL and UI tests. Update the [operations](../docs/operations.md), [management](../docs/management.md) and [bulk import](../docs/bulk-import.md) guides. Document a verified logical backup and restore as the route back to loose files.
