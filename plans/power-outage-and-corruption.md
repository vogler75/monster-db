# Power-outage safety, write durability and file corruption analysis

[Architecture](../docs/architecture.md#5-parquet-compression-and-recovery) · [Operations](../docs/operations.md#startup-verification) · [Failure boundaries](../docs/operations.md#failure-boundaries) · [Design goals](design-goals.md)

**Goal** — Document how MonsterDB behaves on sudden power loss and on-disk file corruption as implemented today, capture the exact code-level gaps and platform boundaries, and define a concrete hardening plan to close them.

## Executive summary

| Question | Current behavior | Key caveats |
|---|---|---|
| **Is our writing safe?** | **Mostly yes.** Every acknowledged write goes through Raft into `raft.redb` with `Durability::Immediate` and SHA-256 record framing before acknowledgment. Parquet checkpoints use staged temp files, `sync_all`, SHA-256 checks, atomic rename, directory sync (Unix) and an atomic manifest switch in `raft.redb`. | Depends on replication mode (1 copy vs majority), hardware/OS honoring flush barriers, `redb` 1-phase commit behavior and Windows `sync_dir` being a no-op. |
| **What happens on a power outage?** | Acknowledged writes survive in `raft.redb` and/or published Parquet files. On restart, `redb` repairs its allocator state from the unclean shutdown, MonsterDB validates the entire Raft log and checkpoint manifest, deletes `.mdb-segment-*.tmp` staging files and replays committed entries after the last checkpoint. | Unacknowledged in-flight writes either roll back cleanly or complete if they reached disk before power loss (resolved by Raft). Every unclean shutdown triggers `redb`'s 3-pass repair scan. |
| **Will the DB come up after file corruption?** | **Almost always no (fail-closed by design).** Corrupted `storage.identity`, `raft.redb` or live Parquet segments cause startup to abort rather than serve bad data or replicate corruption. | Exceptions: `storage.startup_verification: quick` lets the node start if a table Parquet file has size-preserving payload corruption (until the background sweep catches it and stops the server); derived `tags-v1-*.idx` caches are silently rebuilt; unreferenced/temp files in `tables/` are ignored or cleaned up. |

## 1. On-disk layout and write durability

Each node locks its data directory with an exclusive advisory lock (`node.lock`) and stores five categories of files:

| File | Role | How it is written |
|---|---|---|
| `data/node.lock` | Single-process lock (`File::try_lock`) | Opened in [log.rs](../src/replication/log.rs) without truncating. |
| `data/storage.identity` | Cluster ID, node ID, default DB and replication mode (`encode` = 32-byte SHA-256 + `FORMAT=1` + MessagePack) | Staged in `.mdb-identity-*`, `sync_all`, `persist_noclobber`, `sync_all`, `sync_dir` ([log.rs](../src/replication/log.rs), lines 231–240). |
| `data/raft.redb` | `redb` 3.1.3 store holding `LOG` (Raft WAL) and `META` (`identity`, `vote`, `committed`, `appended` for majority clusters, `purged`, `checkpoint` manifest, pair and active-active state) | Every write transaction uses `Durability::Immediate` (`fdatasync` on Linux, `FlushFileBuffers` on Windows) and wraps every value in `encode()` with SHA-256 ([log.rs](../src/replication/log.rs)). |
| `data/tables/<sha256>.parquet` | Immutable, content-addressed Parquet segments for table checkpoints, bulk runs, retry receipt pages and active-active outbox packs | Written to `.mdb-segment-<12-alnum>.tmp`, `sync_all`, SHA-256 and length re-verified, atomically renamed (`persist`), `sync_all`, `sync_dir` ([storage.rs](../src/storage.rs), lines 177–191). |
| `data/tables/tags-v1-<sha256>.idx` | Derived, node-local bulk series tag directory cache | Staged via `storage::stage`, SHA-256 prefixed, `sync_all`, atomic `persist` ([tag_index.rs](../src/tag_index.rs), lines 171–183). No `sync_dir`. |

### Normal write path (SQL, Line Protocol, GraphQL, Bulk Import)

1. Client commits are submitted through Raft (`raft.client_write`), which invokes `RaftLogStorage::append()` ([log.rs](../src/replication/log.rs), lines 362–415).
2. `append()` opens a `redb::WriteTransaction` with `Durability::Immediate`, SHA-256-encodes each entry into `LOG`, commits `tx.commit()`, and calls OpenRaft's `callback.io_completed(...)` **only after** `tx.commit()` returns `Ok(())`.
3. Votes, truncation and purge use immediate transactions. A purge deletes log entries and updates `META["purged"]` atomically. Fixed single-voter journals save the commit position with the append. Active/passive pairs persist it immediately before apply. Majority clusters include the most recent Raft-confirmed position in the next append and write a separate checksummed `META["appended"]` to detect a missing or conflicting tail. Recovery waits for Raft to resolve any suffix beyond the durable commit position or checkpoint before serving client reads. See [the log store](../src/replication/log.rs) and [restart behavior](../docs/architecture.md#5-parquet-compression-and-recovery).
4. For bulk imports (`Change::Bulk`), the full uploaded Parquet bytes (up to 8 MiB) are stored inside the replicated WAL entry and published to `tables/<sha256>.parquet` during `Machine::apply()` ([machine.rs](../src/replication/machine.rs), lines 413–444). If power fails before a checkpoint, the WAL replays and republishes the segment cleanly.

### Checkpoint, compaction and snapshot publication

Checkpoints trigger every `checkpoint_seconds` (default 30 s), when `pending_bytes >= FLUSH_BATCH_BYTES` (default 16 MiB), or every `checkpoint_interval` log entries (default 2,048) ([server.rs](../src/server.rs), lines 839–856; [cluster.rs](../src/replication/cluster.rs), lines 107–111).

1. `Block::write_streamed()` writes new Parquet files to `.mdb-segment-*.tmp`, writes the footer, verifies row counts and calls `Segment::publish()` ([storage.rs](../src/storage.rs), lines 244–340).
2. `Store::publish()` atomically replaces `META["checkpoint"]` in `raft.redb` with a single `Durability::Immediate` transaction ([machine.rs](../src/replication/machine.rs), lines 285–303).
3. Superseded Parquet files are added to `retired` and unlinked **only after** `META["checkpoint"]` commits, no active reader holds an `Arc<Block>`, and no incoming snapshot pins them ([machine.rs](../src/replication/machine.rs), lines 321–348). On Windows, if a handle temporarily prevents `remove_file`, the path stays in `retired` and is retried on the next checkpoint.
4. OpenRaft calls `purge()` only after snapshot publication completes, and `Disk::open()` rejects any database where `checkpoint.index < purged.index` ([log.rs](../src/replication/log.rs), lines 191–195).
5. Incoming Raft snapshot transfers follow the same rule: stream to `.tmp`, flush, `Segment::publish()` each file, and switch `META["checkpoint"]` only after all files are verified and loaded ([install.rs](../src/replication/install.rs), lines 180–289).

### What happens on power loss at each boundary

- **Before `raft.redb` WAL commit completes**: `redb` rolls back the uncommitted transaction on reopen; the client received no ACK; no partial change enters the state machine.
- **After the local WAL append and before acknowledgment.** The entry is durable on this node. Raft may still replace an entry that never reached a quorum. Committed entries survive even when the last saved commit position lags. Clients that attach an `Idempotency-Key` can retry safely within the 24-hour receipt window ([receipts.rs](../src/receipts.rs)).
- **During Parquet writing or before `META["checkpoint"]` commits**: The prior manifest and WAL tail remain authoritative. On restart, `.mdb-segment-*.tmp` files are deleted immediately and unreferenced valid `.parquet` files are retired and later unlinked ([machine.rs](../src/replication/machine.rs), lines 233–248).
- **After `META["checkpoint"]` commits, before old files are unlinked or log is purged**: The new manifest and all synced Parquet files are live. Remaining WAL entries after `checkpoint.index` replay cleanly; old files are discovered as unreferenced on startup and retired.

### Exposure by replication mode

| Mode | Durable copies at ACK | Power-outage impact |
|---|---|---|
| **Standalone** (`standalone`, `secure-standalone`) | 1 local `raft.redb` sync | Survives clean power loss on honest storage. Single-disk failure or corruption loses data since the last external backup. |
| **Majority cluster** (`local-test`, `lan-read-test`, `secure`, 3–31 voters) | Majority (at least 2 distinct nodes) | Single-node power outage causes zero data loss and keeps the cluster available. Simultaneous outage of all nodes preserves all acknowledged writes once a majority returns. |
| **Active/passive pair** (`local-pair`, `secure-pair`) | 2 copies when `IN_SYNC`; **falls back to 1 copy** after `pair_timeout` (default 2 s) when `pair_two_copies: false` (default) ([pair.rs](../src/replication/pair.rs), lines 282–322) | Writes acknowledged while `alone` can be lost if the active node loses its disk before resyncing. On restart, `admitted` initializes to `false` ([pair.rs](../src/replication/pair.rs), lines 135–163), fencing writes until peer contact or operator `confirmActive` prevents split-brain. With `pair_two_copies: true`, a timeout after local commit returns an uncertain error rather than acknowledging 1 copy. |
| **Active/active pair** (`local-active-active`, `secure-active-active`) | 1 local copy by default (`require_two_copies: false`); 2 copies when `true` ([dual.rs](../src/replication/dual.rs), lines 502–555) | Undelivered local changes stay durable in the local WAL and Zstd outbox Parquet packs ([queue.rs](../src/active/queue.rs), lines 251–280) and resume delivery after power returns. Permanent local disk loss before delivery loses unshipped local batches. |

## 2. Behavior when file corruption occurs

### Startup behavior by file

| File / condition | Does DB come up? | Exact behavior and code path |
|---|---|---|
| `storage.identity` modified, truncated or wrong cluster/node/DB | **No** | `Disk::open()` compares exact length and bytes against `encoded_identity` and aborts ([log.rs](../src/replication/log.rs), lines 127–133). |
| `storage.identity` deleted while `raft.redb` is intact and matches config | **Yes** | `Disk::open()` validates `META["identity"]` inside `raft.redb` and regenerates `storage.identity` ([log.rs](../src/replication/log.rs), lines 144–154, 231–240). |
| `raft.redb` missing while `storage.identity` or `tables/` files exist | **No** | Aborts with `"data files exist without consensus metadata"` ([log.rs](../src/replication/log.rs), lines 113–115). |
| `raft.redb` header corrupt, both commit slots corrupt, or any `LOG`/`META` record bit-flipped | **No** (except 1PC single-slot rollback edge case below) | `redb` rejects structural and dual-slot corruption. [Disk::open()](../src/replication/log.rs) verifies `identity`, `purged`, `checkpoint`, `committed`, `appended` when present, and every entry in `LOG`. It checks for gaps, identity mismatches and missing tails. `vote` and pair/active-active keys fail SHA-256 validation during `Replica::new()`. |
| Live `tables/<sha256>.parquet` with **`startup_verification: full`** (default) | **No** | `Segment::verify()` checks exact size and SHA-256 ([storage.rs](../src/storage.rs), lines 150–159); `Table::load()` also indexes every regular segment and validates schema, row counts, versions and partitions ([table.rs](../src/table.rs), lines 1101–1154). |
| Live `tables/<sha256>.parquet` with **`startup_verification: quick`** — missing, resized, or damaged footer / key / version / tag columns | **No** | `Segment::check_size()` catches missing or resized files ([storage.rs](../src/storage.rs), lines 162–175); `Table::load()` still runs `Block::index()`, catching footer, schema, system-column and time/tag decoding failures. |
| Live `tables/<sha256>.parquet` with **`startup_verification: quick`** — size-preserving corruption in payload columns or bulk-run body | **Yes (temporarily)** | Checksum verification is deferred ([machine.rs](../src/replication/machine.rs), lines 89–125). The node serves traffic until the immediate background sweep (capped at 32 MiB/s) reaches the file, fails `scrub()`, sets `disk.fault` and stops the server ([server.rs](../src/server.rs), lines 753–815). |
| Retry receipt (`receipts.rs`) or active-active outbox (`queue.rs`) Parquet files | **No** (even in `quick` mode) | Always opened via `Block::open()` (full SHA-256 verification) ([receipts.rs](../src/receipts.rs), line 124; [queue.rs](../src/active/queue.rs), line 124). |
| `tables/.mdb-segment-*.tmp` staging files | **Yes** | Deleted automatically during `Store::open()` ([machine.rs](../src/replication/machine.rs), lines 239–245). |
| Unreferenced valid `<sha256>.parquet` in `tables/` | **Yes** | Placed in `retired` at startup and unlinked on the next checkpoint ([machine.rs](../src/replication/machine.rs), lines 245–247). |
| Unreferenced corrupt file in `tables/` | **Yes** | Ignored at startup (not matched by `is_stage` or `is_segment`), remains uncollected on disk. |
| `tables/tags-v1-<sha256>.idx` | **Yes** | SHA-256 and bounds checked; corrupt or truncated files return `None` and are rebuilt in the background ([tag_index.rs](../src/tag_index.rs), lines 33–50). |
| Optional `--archive` (`mount.json`, `manifest.json`, `parts/*.parquet`) | **No** on size, `mtime`, row-count or footer error; **Yes** on size/mtime-preserving data page bit-flip | `Archive::open()` validates size, nanosecond `mtime`, row count and Parquet schema, without SHA-256 ([archive.rs](../src/archive.rs), lines 102–177). |

### Runtime corruption detection and quarantine

- **On file open**: `Block::checked_file(false)` verifies file length and cached `mtime`. If length changed it fails immediately; if `mtime` changed (or is unavailable) it recomputes SHA-256 ([storage.rs](../src/storage.rs), lines 371–394).
- **Background scrub**: `integrity()` sweeps all live files every `scrub_seconds` (default 86,400 s / 24 h) at up to 32 MiB/s, calling `block.scrub()` (`checked_file(true)`), which re-hashes regardless of `mtime` ([server.rs](../src/server.rs), lines 753–815).
- **Derivation protection**: Compaction ([table.rs](../src/table.rs), line 1202) and tag-index building ([tag_index.rs](../src/tag_index.rs), line 106) call `block.confirm()` on deferred blocks so damaged data is never re-signed with a valid new checksum.
- **Quarantine**: Any failure in `checked_file()` sets `disk.fault` (`OnceLock<String>`), which immediately rejects new Raft appends ([log.rs](../src/replication/log.rs), lines 376–378) and new checkpoints ([machine.rs](../src/replication/machine.rs), lines 287–289), and causes `maintenance()` (250 ms loop) to terminate the server ([server.rs](../src/server.rs), lines 822–826).

## 3. Code-level gaps, subtle risks and platform boundaries

### Gap 1: `redb` uses default 1-phase commit (`1PC+C`) and no quick-repair

- `Disk::update()` in [log.rs](../src/replication/log.rs) (lines 294–306) sets `Durability::Immediate`, leaving `two_phase_commit = false` and `quick_repair = false`.
- **Silent rollback edge case**: In `redb` 3.1.3, after an unclean shutdown, `Database::create()` runs `do_repair()` and checks XXH3 checksums on the primary commit slot. When `two_phase_commit == false`, a checksum failure on the primary slot causes `redb` to call `repair_primary_corrupted()` and **silently revert to the secondary commit slot** instead of returning `StorageError::Corrupted`.
  - For an uncommitted transaction interrupted by power loss, rolling back to the previous slot is intended and safe.
  - If a storage controller lied about `fdatasync`/`FlushFileBuffers` or media corruption damaged pages of the **most recent already-acknowledged commit** before an unclean shutdown, `redb` silently drops that commit. On standalone that loses the last acknowledged write; in a cluster, reverting a persisted Raft `vote` or committed log entry can break Raft invariants.
  - Enabling `tx.set_two_phase_commit(true)` makes `redb` fail closed with `Corrupted("Primary is corrupted despite 2-phase commit")` if the primary slot is ever damaged, at the cost of a second `fsync` per commit.
- **Startup latency after crash**: Without `quick_repair`, every power outage triggers 3 full B-tree walks over `raft.redb` on restart. Usually fast while the WAL is compact, but grows with `retained_logs` or large bulk WAL entries.

### Gap 2: `sync_dir()` is a no-op on Windows

- `storage::sync_dir()` ([storage.rs](../src/storage.rs), lines 100–107) opens the directory and calls `sync_all()` on Unix, but is a no-op on Windows, relying on `file.sync_all()` (`FlushFileBuffers`) on the persisted file and NTFS's volume-level `$LogFile` metadata journal.
- On NTFS with honest drives this is generally safe, but it provides weaker directory-entry ordering guarantees on FAT32/exFAT or controllers with volatile write-back caching.

### Gap 3: `startup_verification: quick` error handling and backup window

- **Decode errors do not quarantine the node**: In `quick` mode (or on silent runtime bit-rot before the daily scrub), if a corrupt Parquet data page fails Zstd/Parquet decoding inside `Block::read()` ([storage.rs](../src/storage.rs), lines 574–586) or `Table::held_batches()` ([bulk.rs](../src/bulk.rs), lines 632–645), `disk.fault` is **not** set — only `checked_file()` sets `disk.fault`. The node keeps serving until the background sweep reaches that file.
- **Unverified files can be streamed in online backups**: `backup::export()` opens Parquet files directly with `tokio::fs::File::open` ([backup.rs](../src/backup.rs), line 135) without calling `Block::confirm()`. A backup exported before the initial `quick`-mode sweep completes can contain a damaged segment (detected only later by `monsterdb verify --backup`, as documented in [operations.md](../docs/operations.md#startup-verification)).

### Gap 4: Starting MonsterDB on a damaged `raft.redb` mutates the file

- `Disk::open()` calls `Database::builder().create(&path)` ([log.rs](../src/replication/log.rs), line 135) before running MonsterDB's SHA-256 log verification.
- After an unclean shutdown, `redb` writes a repair commit during `create()`, and when `Disk::open()` subsequently returns `Err(...)`, `Drop for Database` writes the allocator state table and shrinks the file. Operators preserving a damaged directory for forensics ([operations.md](../docs/operations.md#return-or-replace-a-member)) must copy `data/` **before** attempting a restart.

### Gap 5: 0-byte `raft.redb` combined with missing `storage.identity`

- `redb::Builder::create()` treats an existing 0-byte file as a fresh database and initializes it.
- Normally `storage.identity` (`initialized == true`) catches a truncated `raft.redb` at [log.rs](../src/replication/log.rs) line 157 (`"consensus metadata missing its storage identity"`).
- However, if **both** `storage.identity` is missing and `raft.redb` was truncated to 0 bytes while `tables/` still holds Parquet files, line 113 (`!path.try_exists()`) does not trigger and line 157 allows fresh initialization, which would later retire and delete existing Parquet files.

### Gap 6: Bulk-import segments missed by `is_segment()` and `Disk::rejoin()` sync gaps

- `storage::is_segment()` ([storage.rs](../src/storage.rs), lines 121–141) requires the first three columns to be `__mdb_key`, `__mdb_version`, `__mdb_deleted`. Bulk-import Parquet segments contain only user schema columns ([bulk.rs](../src/bulk.rs), lines 94–129), so `is_segment()` returns `false` for them:
  - Crashed unreferenced bulk segments are never added to `retired` during `Store::open()` and leak disk space.
  - `Disk::rejoin()` ([log.rs](../src/replication/log.rs), lines 561–568) uses `is_segment()` when archiving a fenced active/passive member's history into `diverged/<epoch>/tables/`, skipping bulk-import segments.
- Additionally, `Disk::rejoin()` does not call `sync_all()` on the copied `storage.identity` (line 570) or fallback-copied segments (line 566), and does not call `sync_dir()` on its temporary staging directory before `fs::rename(tmp.path(), &dest)` (line 594).

### Gap 7: Corrupt unreferenced orphan blocks `Segment::publish()` and `install::start()`

- In `Segment::publish()` ([storage.rs](../src/storage.rs), lines 185–187), if `dest.exists()` is true, it calls `self.verify(dir)` and fails instead of replacing a corrupt unreferenced file with the already-verified temp file.
- Similarly, `install::start()` ([install.rs](../src/replication/install.rs), lines 148–155) fails snapshot startup if an existing unreferenced file at `part.path(&dir)` fails verification instead of requesting it in `missing`. (This is consistent with fail-closed behavior, though worth making an explicit design decision.)

### Hardware and OS boundary (outside MonsterDB)

- `Durability::Immediate` (`fdatasync`/`FlushFileBuffers`) and `sync_all()` cannot prevent data loss or corruption if:
  - Drives or RAID/VM controllers advertise write completion from volatile write-back cache without power-loss protection (PLP) or UPS.
  - Storage sits on a non-journaled or network filesystem (FAT32, exFAT, NFS/SMB) where atomic rename, flush ordering or file locks are weak.
  - All nodes of a cluster share one host, disk or power domain.

## 4. Hardening implementation plan

Keep all changes backward-compatible with existing on-disk `raft.redb` and Parquet formats (no migration required).

### Phase 1: Tighten `raft.redb` durability and open checks

- [ ] **Evaluate and enable `redb` two-phase commit (`set_two_phase_commit(true)`)** in [log.rs](../src/replication/log.rs):
  - At minimum enable `set_two_phase_commit(true)` for critical metadata transitions (`save_vote`, `checkpoint` manifest switch, `purge`, `take_over`, `rejoin`, `pair`/`active_identity` updates).
  - Benchmark write latency with `set_two_phase_commit(true)` on `append()` as well (or expose a `storage.wal_sync` / strict option in [config.rs](../src/config.rs) with regenerated JSON schema) so deployments on non-PLP hardware can choose fail-closed primary slot semantics over 1PC latency.
- [ ] **Guard 0-byte `raft.redb` against re-initialization** in `Disk::open()` ([log.rs](../src/replication/log.rs)):
  - Reject an existing 0-byte `raft.redb` when `initialized` is true or `tables/` is non-empty, before calling `Database::builder().create(&path)`.
  - Inside the `previous.is_none()` branch (line 156), also reject if `fs::read_dir(&tables)?.next().is_some()`.
- [ ] **Avoid mutating damaged `raft.redb` on failed startup** (if feasible without breaking unclean-shutdown recovery):
  - Document the pre-restart forensic copy rule clearly, or consider inspecting `Database::open` / read-only check when the file already exists cleanly before running a write transaction in `Disk::open()`.

### Phase 2: Close `quick`-mode corruption and backup gaps

- [ ] **Quarantine immediately on Parquet read/decode failure**:
  - In `Block::read()` ([storage.rs](../src/storage.rs)) and `Table::held_batches()` ([bulk.rs](../src/bulk.rs)), when Parquet metadata or batch decoding fails on a `Block`, call `block.scrub()` (which re-hashes and sets `disk.fault` if the file is damaged) before returning the error. This stops a silently corrupted segment on its first failing query instead of waiting for the background sweep.
- [ ] **Verify deferred files before online backup export**:
  - In `backup::export()` ([backup.rs](../src/backup.rs)), call `block.confirm()` (or verify the file via `checked_file(true)` when `deferred()` is true) before streaming each segment so a `quick`-started node cannot export a corrupt `.mdbpack` archive without tripping `disk.fault`.

### Phase 3: Fix `is_segment()` for bulk runs and harden `Disk::rejoin()`

- [ ] **Recognize bulk-import segments in `storage::is_segment()`** ([storage.rs](../src/storage.rs)):
  - Allow valid SHA-256-matching Parquet files that either have the 3 native system columns or are valid MonsterDB bulk segments (or track bulk segment validation cleanly without touching non-MonsterDB files), so `Store::open()` can retire crashed unreferenced bulk files and `Disk::rejoin()` archives bulk runs into `diverged/<epoch>/tables/`.
- [ ] **Complete fsync hygiene in `Disk::rejoin()`** ([log.rs](../src/replication/log.rs)):
  - Call `sync_all()` on copied `storage.identity` and any fallback-copied Parquet files.
  - Call `sync_dir(tmp.path())` before `fs::rename(tmp.path(), &dest)`.
- [ ] **Review Windows directory durability** ([storage.rs](../src/storage.rs)):
  - Document the Windows NTFS `$LogFile` + `FlushFileBuffers` assumption explicitly in [operations.md](../docs/operations.md#failure-boundaries) and warn against FAT32/exFAT/network mounts.

### Phase 4: Decide policy for corrupt unreferenced orphans

- [ ] Decide whether `Segment::publish()` ([storage.rs](../src/storage.rs)) and `install::start()` ([install.rs](../src/replication/install.rs)) should keep failing closed when an unreferenced file at `<sha256>.parquet` is corrupt, or log a warning and replace/re-fetch only when the hash is not referenced by the live manifest. Keep fail-closed if the hash is live.

## 5. Acceptance tests

| Case | Verification |
|---|---|
| 0-byte `raft.redb` + missing `storage.identity` + existing `tables/*.parquet` | `Disk::open()` refuses startup instead of creating an empty database and retiring data files. |
| `quick` start with size-preserving corruption in a Parquet payload page | First query reading that block fails, triggers `scrub()`, sets `disk.fault` and terminates the server cleanly rather than staying up. |
| `backup::export()` right after `quick` start with a damaged deferred segment | Export fails, sets `disk.fault` and stops the node instead of emitting a corrupt `.mdbpack` file. |
| `redb` two-phase commit mode with simulated primary-slot corruption | `Disk::open()` returns a corruption error instead of silently rolling back to the secondary commit slot. |
| Pair `Disk::rejoin()` with bulk-import runs | Archived `diverged/<epoch>/tables/` contains both regular and bulk Parquet segments, and passes integrity checks. |
| Unreferenced crashed bulk `.parquet` leftover | `Store::open()` detects and retires it on the next checkpoint without touching foreign files. |

Run targeted Rust tests with `cargo test --lib replication::`, `cargo test --lib storage::`, `cargo test --lib bulk::` and `cargo test --test process` after each phase, plus `npm test` in `api` after updating any documentation or configuration schema.

## 6. Operational guidance until hardened

- **Use 3+ voters on independent hosts, disks and power feeds** for production workloads; if using two-node modes, enable `pair_two_copies: true` or `require_two_copies: true` when losing acknowledged writes on outage is unacceptable.
- **Keep `storage.startup_verification: full`** on standalone nodes and whenever returning corrupt data is worse than slower startup.
- **Verify hardware flush guarantees**: use local NTFS/ext4/XFS on drives with power-loss protection (PLP) or UPS, and disable unbacked volatile disk write-back caches.
- **Preserve damaged directories before restarting**: if a node stops with a storage integrity error, copy `data_dir` before running `monsterdb serve` again so `redb` repair/close does not alter `raft.redb`.
- **Validate backups**: always run `monsterdb verify --backup <file>` before trusting an `.mdbpack` archive, especially if exported shortly after a `quick` startup.
