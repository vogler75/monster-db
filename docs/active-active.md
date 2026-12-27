# Active-active SQL and measurements

[Compare replication modes](replication-modes.md) · [What “Writer + catalog” means](replication-modes.md#the-catalog-owner) · [Active/passive switch](redundancy.md#switch-and-recover)

Use this mode when two sites need to change ordinary SQL rows and record samples during a network outage. Both nodes read and write their own durable data. Each reader can see stale data from its partner. On reconnect the writers exchange missing changes. Ordinary tables keep the newest row or delete per primary key. Measurements merge by field and keep the newest value. A table can instead ask for a [review of different values](#choose-how-conflicts-are-handled).

| Operation | Catalog owner | Other writer |
| --- | --- | --- |
| Read local data, including joins | Yes | Yes |
| Line Protocol or autocommit SQL INSERT on a time series | Yes | Yes |
| INSERT, UPDATE, DELETE and transactions on ordinary SQL tables | Yes | Yes |
| Write a time series with `CONFLICTS REVIEW` and required measurement fields | Yes | Read only |
| Create a database or table | While connected | No |
| Resolve a field conflict | At a verified common state | No |
| Pause local delivery | Cluster administrator | Cluster administrator |

If you need just one writer with a switch, use [active/passive](redundancy.md). If every successful write must be ordered in a single log across nodes, use a [majority cluster](operations.md). Never point two processes at the same directory or change an existing deployment's profile in place.

## Start two fresh writers

1. Build with `cargo build --locked --bin monsterdb`. Copy [writer 1](../examples/active-active-1.yaml) and [writer 2](../examples/active-active-2.yaml) to a fresh directory. Pick a unique `cluster_id` and use the same value in both. The examples create separate data directories beside the YAML files.
2. Run the following in two terminals from that directory, with the binary on PATH. **Bootstrap both new, empty writers once.** Each runs its own one-voter Raft log. For a restored node or any later restart, omit `--bootstrap`.
3. Open the two dashboards and wait for **Verified**. The first exchange checks both identities, the common baseline and protocol settings. A new, unpaired writer refuses writes. An enrolled writer can restart with the partner offline.

```sh
monsterdb serve --config active-active-1.yaml --bootstrap
monsterdb serve --config active-active-2.yaml --bootstrap
```

| Example | HTTP write and query | PostgreSQL | Private peer | Dashboard and GraphQL |
| --- | --- | --- | --- | --- |
| Writer 1, catalog owner | 24580 | 24581 | 24582 | [24583](http://127.0.0.1:24583/ui/#replication) |
| Writer 2 | 24590 | 24591 | 24592 | [24593](http://127.0.0.1:24593/ui/#replication) |

The examples are passwordless loopback fixtures. With both writers on one machine, you can optionally grant [LAN clients access to one database](configuration.md#two-node-test-pairs). For independent hosts use `secure-active-active` with [accounts, TLS and peer certificate fingerprints](operations.md). Match the build, ordered endpoints, default database, accounts, catalog owner and two-copy policy. Review the [configuration settings](configuration.md#two-independent-writers). The default database name in these examples is `lab`.

## Automatic table selection

The replicated schema determines write access in **every database**. Existing tables qualify at restore. New tables qualify as soon as their creation reaches the other writer. There is no enrollment list or per-table configuration to maintain. Check the table detail in the console, or request `sharedWrites` and `ownerOnlyReason` on any GraphQL `Table`.

| Schema | Write access |
| --- | --- |
| Time series | Both nodes, including when disconnected. Any column can be required. |
| Time series with `CONFLICTS REVIEW`, all measurement fields nullable | Both nodes, including when disconnected. Time and tags can be required. |
| Time series with `CONFLICTS REVIEW` and a required measurement field | Catalog owner only. A disputed field reads as `NULL`, which the column does not allow. |
| Ordinary SQL table | Both nodes, including when disconnected. The primary key defines the merge unit. |

## Choose how conflicts are handled

Two writers can record different values for the same field at the same time and tags. Each time-series table has one rule for this case, chosen when it is created.

| Rule | Result | Use it when |
| --- | --- | --- |
| `CONFLICTS LATEST`, the default | The value that was committed last wins. The older one is replaced. | Queries and charts should always show a value, and collectors correct readings by sending them again. |
| `CONFLICTS REVIEW` | The field reads as `NULL` until an administrator picks one of the recorded values. | A disagreement must be noticed and decided by a person. |

```sql
CREATE TIMESERIES TABLE billing (
  time TIMESTAMPTZ NOT NULL,
  meter TEXT NOT NULL,
  energy DOUBLE PRECISION
) TIME time TAGS(meter) CONFLICTS REVIEW
```

With `LATEST`, the order comes from the servers and never from the sample time. It uses the same commit timestamps as ordinary SQL, so [keep both clocks synchronized](#clock-differences). On an exact tie node 2 wins. The rule applies to each field separately. If one site sends only `watts` and the other only `volts`, both survive. An explicit SQL `NULL` is a value like any other.

The rule cannot be changed later. In the dashboard choose it in **Create table**. In GraphQL set `conflicts` in `createTable` and read it from `Table.conflicts`. Outside active-active mode it has no effect, but the table keeps it for a later [restore into a pair](#backup-and-recovery).

**Tables from earlier builds** have no stored rule. In a running pair they keep the review. When a backup is restored into a new pair they get `LATEST`, except for tables that contain disputes, decisions or explicit `NULL` values. Those keep `REVIEW`. Upgrade both writers together, because a writer refuses to exchange data with an earlier build.

Use the database picker under **Active-active** to review disputed fields in a particular database. Measurements with identical names, tags and times in different databases remain independent.

## Try ordinary SQL on both writers

Create a table on the catalog owner while connected. There is no per-table switch. Run these statements in order on writer 1 and wait until writer 2 can read the row.

```sql
CREATE TABLE assets (id INT PRIMARY KEY, label TEXT NOT NULL, location TEXT);
INSERT INTO assets VALUES (7, 'pump', 'west');
```

In the first dashboard choose **Active-active → Pause delivery**. On writer 1 run the following transaction.

```sql
BEGIN;
UPDATE assets SET label = 'pump A' WHERE id = 7;
INSERT INTO assets VALUES (8, 'valve', 'west');
COMMIT;
```

Then connect to writer 2 and run these statements while delivery is paused.

```sql
UPDATE assets SET location = 'east' WHERE id = 7;
INSERT INTO assets VALUES (9, 'motor', 'east');
```

Resume delivery and wait for **Verified**. With the example servers on the same host, `SELECT * FROM assets ORDER BY id` now returns keys 7, 8 and 9 on both. Row 7 reads `pump, east`. Writer 2 saved the newer **whole row**, including the label it saw during the split. The same rule applies to a delete. An older update cannot resurrect a deleted key. A newer write can recreate it.

Each committed transaction gets one timestamp. The server combines UTC time with a logical counter so a write made after seeing another write always sorts later, even after a clock rollback. If two independent commits have identical timestamps and counters, node 2 wins. During a split, clock skew can put an earlier real-world change last. Keep [both host clocks synchronized](#clock-differences). Client-supplied dates, replay order, Parquet timestamps and local Raft indexes have no influence on the winner.

**Transaction boundary.** A transaction is atomic locally. The receiver publishes its winning keys in one step. A concurrent change can supersede individual keys in that transaction. Both nodes may accept an insert for the same previously absent key. Concurrent increments can lose an increment. Use distinct IDs per site for events and a majority cluster for globally ordered updates, unique reservations or cross-row invariants.

### Clock differences

Synchronize both hosts, for example with NTP. The writers compare their clocks on every exchange. **Active-active** and the log report a difference above `clock_skew_warning_ms`. The measured value excludes anything the network delay could explain.

`max_clock_drift_ms` limits how far one wrong clock can affect the pair:

- A connected writer that is further ahead of its peer rejects new writes before committing. Correct its clock. Writes resume by themselves.
- Changes committed with a wrong clock during a split are not applied to the other writer. They stay queued at their origin, which shows `CLOCK_SKEW`. The other writer's changes still arrive.

If the held changes are only slightly early, correct the clock and wait. Delivery resumes when the receiver's clock comes within the limit. Otherwise accept the changes and then reset the clocks:

1. Correct the host clock and stop producers.
2. On the **receiving** node raise `max_clock_drift_ms` above the difference shown in the warning and restart it. The held changes now apply. They win over any change with an earlier timestamp, so compare important rows first.
3. Wait for **Verified** and export a [backup](#backup-and-recovery).
4. Restore that archive into two fresh writers under a new `cluster_id` with the original limit. Restored writers start without the old timestamps.

A pair can continue without steps 3 and 4. Until real time reaches the last commit's timestamp, independent changes made during a split are then ordered by the number of commits instead of the time. The dashboard shows how far the newest commit is ahead.

### Timestamp history

Each writer keeps the timestamp of recent commits until both writers have moved past it. This covers ordinary SQL and time series with `CONFLICTS LATEST`. A connected writer without its own changes sends an empty batch after 256 such commits, at most once per second.

During a disconnect this history grows with the number of commits. It is held in memory. A point whose fields arrive in separate commits needs an entry of its own. To keep the history small during long outages, send larger batches and put all fields of a point in the same batch. Check **Commit timestamps kept** on the dashboard or `sqlHistoryEntries` in the API.

## Try a split

In the first dashboard's SQL editor, run the following statements once, one at a time. Or use `psql -h 127.0.0.1 -p 24581 -U lab -d lab`. Wait for the new tables on both writers.

```sql
CREATE TIMESERIES TABLE power (
  time TIMESTAMPTZ NOT NULL,
  meter TEXT NOT NULL,
  occurrence TEXT,
  watts DOUBLE PRECISION,
  volts DOUBLE PRECISION
) TIME time TAGS(meter, occurrence);
CREATE TIMESERIES TABLE power_review (
  time TIMESTAMPTZ NOT NULL,
  meter TEXT NOT NULL,
  watts DOUBLE PRECISION
) TIME time TAGS(meter) CONFLICTS REVIEW;
```

On writer 1, open **Active-active** and choose **Pause delivery**. Wait until writer 2 shows the partner disconnected. This stops both directions of data exchange while leaving clients connected. The pause persists across process restarts. On Windows call `curl.exe` if PowerShell maps `curl` to a cmdlet.

```sh
curl -i -H "Idempotency-Key: west-1" --data-binary "power,meter=M7 watts=20.0 1735689600" "http://127.0.0.1:24580/write?db=lab&precision=s"
curl -i -H "Idempotency-Key: east-1" --data-binary "power,meter=M7 volts=230.0 1735689600" "http://127.0.0.1:24590/write?db=lab&precision=s"
curl -i -H "Idempotency-Key: west-2" --data-binary "power,meter=M7 watts=16.0 1735689660" "http://127.0.0.1:24580/write?db=lab&precision=s"
curl -i -H "Idempotency-Key: east-2" --data-binary "power,meter=M7 watts=18.0 1735689660" "http://127.0.0.1:24590/write?db=lab&precision=s"
curl -i -H "Idempotency-Key: west-3" --data-binary "power_review,meter=M7 watts=16.0 1735689660" "http://127.0.0.1:24580/write?db=lab&precision=s"
curl -i -H "Idempotency-Key: east-3" --data-binary "power_review,meter=M7 watts=18.0 1735689660" "http://127.0.0.1:24590/write?db=lab&precision=s"
```

Read each local table, then choose **Resume delivery** on the node you paused. Wait for both queues to drain and both dashboards to show matching data. Then run these queries on either node.

```sql
SELECT time, meter, watts, volts FROM power ORDER BY time;
SELECT time, meter, watts FROM power_review;
SELECT table_name, field_name, candidates FROM monsterdb.measurement_conflicts ORDER BY time;
```

| Table | UTC | Watts | Volts | Explanation |
| --- | --- | --- | --- | --- |
| `power` | 2025-01-01 00:00 | 20 | 230 | Both writers supplied different fields on the same point. |
| `power` | 2025-01-01 00:01 | 18 | NULL | Writer 2 stored its value last. Neither side supplied volts here. |
| `power_review` | 2025-01-01 00:01 | NULL | | The two values are disputed. |

On the catalog owner's dashboard choose **Review** and select 16 or 18 for `power_review`. The choice, actor, alternatives and revision remain in the correction history. Retry the original HTTP commands. The chosen value still stands.

## Write and query contract

- Create the time-series table on the catalog owner before ingesting. Use explicit sample timestamps. Time in nanoseconds plus all supplied tags identifies a point within its table. Omit missing optional tags. Supply a stable tag such as `occurrence` to preserve multiple independent readings at the same instant.
- Missing fields do nothing. An explicit SQL NULL is an observation distinct from JSON null and absence. JSON preserves text and JSONB uses its normalized representation. Stored generated columns are recomputed.
- With `CONFLICTS LATEST`, the last committed value of a field replaces the previous one, no matter which writer received it. Within one batch the last assignment wins. Sending an old reading again without its original `Idempotency-Key` makes it the newest value.
- With `CONFLICTS REVIEW`, identical values count once. Conflicting assignments within one batch reject the whole batch. Different observations for one field produce a disputed field even if both arrive at the same writer. Undisputed fields remain queryable. SQL and InfluxQL aggregates ignore the disputed NULL. Inspect the system view to distinguish missing and disputed samples. Resolution chooses an existing alternative and creates a higher revision. Replayed observations cannot overwrite it.
- Keep each ordinary transaction on one connection. Either node can originate it. The receiver applies the decided changes without rerunning SQL predicates. Shared time-series inserts use autocommit. Each node serves its own sessions.
- Keep schemas stable. Automatic table and column creation during ingest, schema alteration, table drops, new bulk imports and measurement updates or deletes are disabled. Prepare historical data before provisioning. Existing bulk time seals stay in force. Plan a coordinated re-provisioning for ownership or policy changes.

### Acknowledgments and retries

`POST /write` returns HTTP 204 with `X-MonsterDB-Copies` and `X-MonsterDB-Batch`. With the default policy, a disconnected writer can return success with one durable copy. When connected, it waits up to the configured timeout for the other node. A one-copy success is at risk if that disk is destroyed. The dashboard lists the latest acknowledgment and current queue separately.

With `require_two_copies: true`, a writer that knows its peer is unavailable rejects new writes with HTTP 503 and `nothing was committed`. If the connection fails during a commit, a timeout can still return HTTP 503 after the local commit. That error includes the token of the locally committed batch. Retry the identical body, parameters and producer-scoped `Idempotency-Key` on the same endpoint. A two-copy success confirms the remote WAL and application. The retry window is 24 hours. Replication and correction history survive expiration of the retry receipt. Reuse of a live request ID with different content on one node fails. Conflicting reuse at disconnected endpoints raises an incident when detected on exchange.

Cluster administrators can inspect `activeActiveIncidents` for the producer, original request ID, payload fingerprints and sequence numbers on both writers. Keep original request bodies at the producer if you need to reconstruct requests after the retry window.

Check the batch token at the destination before moving a read there. Send the following to `/graphql` on the management port. Bind `token` to the response header. The call checks that exact writer incarnation and waits up to 30 seconds. A false result means it has not yet been applied locally.

```graphql
query Seen($token: ID!) {
  activeActiveBatch(token: $token, waitMs: 2000)
}
```

PostgreSQL command tags retain normal client behavior. Use the [management API](management.md#active-active-writers) to check progress. Keep the same writer for reads that must immediately see a PostgreSQL write. If a PostgreSQL statement or COMMIT times out with a locally committed batch, check its token and the affected keys before retrying. PostgreSQL sessions have no automatic request ID. Blindly rerunning a statement such as an increment can apply it twice.

## Replication and capacity

Each local commit durably records the mutation and its outbound sequence together. Both sides exchange contiguous, checksummed frames. Repeated delivery cannot count a point twice. Received batches advance the partner's position without being sent back. Independent checkpoints move pending frames into compressed Parquet delivery packs. Query scans exclude these packs. A durable acknowledgment lets the sender release old ranges. A node can resume in the middle of a pack, including after a crash.

Each side builds and compacts its own query files. Verification compares a common pair of origin positions, a verified starting snapshot, schema, logical values, deletes, conflict sets and correction history. Local log indexes and physical file boundaries can differ. The catalog owner coordinates a short admission barrier for snapshot capture and releases it before background hashing finishes. On timeout, ingestion proceeds and verification retries. Sealed history is checked at restore and protected by normal storage checksums. Routine catch-up sends only changes.

- **Verified** means both sides agreed at the displayed positions. They can agree about a disputed field. Check the dispute count separately.
- **Catching up** and **Verifying** distinguish outstanding delivery from a pending comparison. Check local and peer positions, pending bytes, oldest batch, free space and net drain rate. A nonpositive drain rate gives no reliable completion time.
- **Disconnected** or **Paused** allows local ingestion after enrollment, subject to the capacity limits. Queue size counts encoded payload before compression. Include room for query files, checkpoints, indexes, logs and compaction when sizing disks. Exhausting the queue or disk allowance rejects new work. Buffer at the producer and retry.
- **Blocked** indicates incompatible or divergent state. Preserve both directories. Stop writers and investigate the reported identity, checksum or sequence error before recovery. Never overwrite either history based on its file count or larger local log position.

## Backup and recovery

For an existing dataset, produce and verify one [portable backup](operations.md). Restore that **same** archive once into each fresh writer using `monsterdb restore --config node.yaml --backup scada.mdbpack` with the respective config. Start both without `--bootstrap`. Each writer gets its own incarnation. A different archive, wrong node identity or different enrolled partner prevents normal exchange.

For a temporary outage restart the returning writer on its own intact storage. A replacement writer or lost disk requires operator intervention. Fence the lost or retired installation externally. Prevent cloned directories from running concurrently. A disconnected node cannot discover a clone by itself. A destroyed disk's unreplicated data may be unrecoverable.

### Recover after losing a writer for good

The survivor keeps accepting eligible writes until its queue or disk reserve is reached. A replacement cannot join it directly. Move to a fresh pair instead.

1. Stop the lost writer or isolate it from every client. Never let it run again under the old deployment.
2. On the survivor open **Active-active → Declare writer lost**, or call `declareWriterLost` as cluster administrator. The request is refused while the other writer still answers. **This cannot be undone.** The node stops exchanging data permanently and shows `PEER_LOST`.
3. Compare the last applied batch of the lost writer with any records you have of it. Changes it accepted later are missing from the survivor.
4. Stop producers, then export a [backup](operations.md#backup-and-restore) from the survivor. It no longer needs the other writer's agreement. Writes accepted after the export are not included.
5. Verify the backup and restore that same archive into two fresh writers under a new `cluster_id`. Start both without `--bootstrap` and wait for **Verified** before resuming producers.

With `require_two_copies: true` the survivor rejects writes before committing once the peer is declared lost. Catalog changes stay unavailable until the new pair is connected.

Unless a writer was declared lost, only export from an active-active deployment with both nodes connected, queues drained and a verified common state. Pause producers for a final migration backup. Restoring to a fresh active-active deployment preserves conflict and decision metadata. Each restored table keeps its conflict rule. Tables from earlier builds [get one](#choose-how-conflicts-are-handled). It starts fresh sequence and retry spaces. Resolve all disputes before moving to a single history. Keep any application-level revision rules when leaving active-active mode.

This implementation supports two full replicas. Automated divergent range repair, online writer replacement, automatic catalog owner failover and sharding are outside this mode. Test separate failure domains before deploying to independent hosts.

See the [design and acceptance tests](../plans/active-active.md) for the disposable lab and the SCADA trial, and the [plan for measurement conflicts](../plans/measurement-conflicts.md) for the reasoning behind both rules.
