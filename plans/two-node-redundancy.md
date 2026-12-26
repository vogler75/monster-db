# Two-node redundancy

**Goal** — Run MonsterDB on two servers as an active/passive pair. The active accepts writes and ships its write-ahead log to the passive. The passive answers queries. After an outage the returning node synchronizes itself, including Parquet files where needed.

**Status** — Manual active/passive mode implemented and tested locally. See the [operator guide](../docs/redundancy.md) for current behavior and limitations.

The [active-active mode](../docs/active-active.md) lets both nodes change ordinary rows and write measurements independently during an outage. The [design and acceptance criteria](active-active.md) describe how those histories converge.

**Agreed client behavior** — One writer. All public data interfaces read locally on the passive. Reject writes there, even for administrators. Never proxy, redirect, queue for later delivery or migrate sessions. A client chooses the active endpoint for its next write. See the [local acceptance suite](pair-acceptance.md) and [GraphQL contract](../api/schema.graphql).

## Starting point

Before pair mode a deployment was either standalone or had [3 to 31 voters](../docs/operations.md#deployment-choices). Two voters would stop accepting writes after the first failure. The replication layer already provides most of the transport.

| Need | Today |
| --- | --- |
| Ship the log | [OpenRaft](../src/replication/network.rs) sends entries to voters and non-voting learners. |
| Catch up after a short outage | Raft replays the missing entries from the [log store](../src/replication/log.rs). |
| Catch up after a long outage | A [snapshot](../src/replication/rpc.rs) sends the manifest and only those Parquet files whose SHA-256 is missing on the target, then Raft replays the rest. |
| Compare both copies | [Membership verification](../src/replication/membership.rs) compares logical fingerprints at one index. |
| Query a non-voter | Missing. `Replica::leader` rejects every node that is not a voter. |
| Take over without a majority | Missing. A learner cannot elect itself. |
| Return of the former active | Missing. As the only voter it would elect itself and accept writes. |

## Design

The active is the **only voter**, the passive a **permanent learner**. Both hold the full dataset. The Raft log stays the single write path, so SQL, Line Protocol, bulk imports, schema changes and settings need no separate shipping.

### Terms

| Term | Meaning |
| --- | --- |
| Active | Node that accepts writes. At most one per epoch. |
| Passive | Node that receives the log and serves read-only queries. |
| Epoch | Counter that increases with every change of the active. Stored durably on both nodes. |
| Fork point | Last log ID the passive had received when it was promoted. |
| Diverged | A former active holds log entries after the fork point. |

Each node stores a **pair record** in `raft.redb` with the epoch, active node ID, timeout, revision, single-copy flag, pending switch and operation history.

### Acknowledging writes

| State | Behavior | Durable copies per acknowledged write |
| --- | --- | --- |
| `IN_SYNC` | Acknowledge after both nodes have stored the entry. | 2 |
| `ALONE` | Acknowledge after local storage. Report lost redundancy. | 1 |
| `CATCHING_UP` | As `ALONE`, while the passive replays or receives files. | 1 |

- `Replica::submit` waits after the local commit until the replication metrics show the passive at that log index. After `ack_timeout_ms`, 2,000 by default, the pair changes to `ALONE`.
- Store the change to `ALONE` durably **before** acknowledging the first write with one copy.
- On first join and after recovery, pin a common applied index and compare logical fingerprints across all databases, including normal tables, schema, measurements, tombstones, settings and retry state. Record that verified index. Require a matching log ID and durable catch-up to the current commit barrier before returning to `IN_SYNC`. Never infer durability from bytes sent or an applied row count. Prototype the follower's flush acknowledgment explicitly. New writes then wait again.
- A write is visible on the active slightly before its acknowledgment. If the active fails in between, the outcome is unknown to the client, as today. An `Idempotency-Key` makes the retry safe.

This deliberately relaxes the [redundancy goal](design-goals.md#requirements) of two copies for every acknowledged write. It applies only to the pair profiles. Clusters with three or more voters keep the strict rule.

### Queries on the passive

- Read the local applied snapshot without asking the active. Queries continue while the active is down.
- Show the lag as log entries and as the time since the last contact. Results can be slightly older than on the active.
- Reject writes, DDL and settings changes with SQLSTATE `25006`. Do not forward them.
- Report `default_transaction_read_only` and `in_hot_standby` over PostgreSQL. Drivers with several hosts can then find the active through `target_session_attrs=read-write`.
- `/health/leader` succeeds only on the active, so the [HAProxy example](../examples/haproxy.cfg) keeps working for writes. `/health/ready` also succeeds on a usable passive.

### Client sessions and the write fence

Enforce one admission rule in the shared command path, covering all protocol adapters. Check authorization first. A writer must hold the local active role and the current epoch when its command enters the ordered log. Recheck under the same gate used to close admission at switchover. Pair replication traffic and authenticated recovery controls use dedicated paths. The ordinary cluster forwarding path is disabled for pairs.

| Interface | Passive behavior |
| --- | --- |
| PostgreSQL | Allow local reads. Reject DML, DDL, COPY FROM, write transactions and prepared writes at execution with `25006`. A client cannot clear read-only mode. Return an active endpoint hint only when known and authorized. |
| Influx, Prometheus and HTTP | Serve local read queries, including POST queries. Reject Line Protocol, mutating InfluxQL, bulk uploads and any enabled ingestion route with HTTP 409 and code `READ_ONLY` before accepting a payload. No redirects. Unsupported routes remain unsupported. |
| GraphQL and dashboard | Allow introspection, local status, subscriptions, catalog browsing, read-only query creation, pagination and cancellation of the caller's own jobs. Reject data, schema, settings, export and membership changes with `extensions.code = READ_ONLY`. Classify by actual operation, including SQL inside a resolver. |
| Internal replication | Only the authenticated partner can install a snapshot or replay the current epoch's entries. This never grants client write privileges. |

Keep sockets, cursors, prepared statements and query jobs on the node that owns them. Existing reads may finish against a pinned snapshot. Reject new reads with an unavailable error until a node has a complete snapshot. A transaction remembers its starting epoch. Abort unfinished write transactions during a switch and require rollback before reuse. An old write must never succeed after demotion, even if the node becomes active again. Idle sessions see their local node's new role on their next statement. A new transaction on the promoted node may write. Do not retry a command with an unknown outcome without its original idempotency key.

### Changing the active

**Planned switch.** Initiate only on the current active while both nodes are healthy and `IN_SYNC`. Require the expected pair ID, active ID, partner ID and epoch. Reject concurrent transitions. Persist the operation ID, close write admission, resolve in-flight commits, abort uncommitted writers and pin the final log ID. The passive must durably store and apply through that ID and verify the same logical state. Never fall back to one-copy acknowledgments during the switch.

Persist a restart-safe fence on the old active **before** enabling the new writer. Transfer the single vote, increment the epoch once and retain the old active as learner. Confirm both roles and verify that the old active rejects writes before reporting success. Before transfer a failed switch can reopen the old writer only after proving the old epoch is still authoritative. After an ambiguous transfer both sides must fail closed until the persisted operation and epoch are reconciled. Never promote on a dashboard timeout. The prototype must prove these crash boundaries.

**Takeover after a failure.** A cluster administrator first fences the former active from all client writes, for example by powering it off. A network split between the partners alone is insufficient. The operator then promotes the passive through the dedicated recovery operation with explicit confirmation of fencing and possible loss. In one durable redb transaction the passive:

1. Keeps its entire received log, including entries it does not yet know to be committed.
2. Appends a membership entry in a higher term with itself as the only voter and the partner as learner.
3. Increases the epoch and stores the fork point.

It then restarts Raft, elects itself and commits the log. Before confirming, show the operator the last contact time and warn that later writes on the old active may be missing. The passive cannot know whether the active continued alone, so it must not claim zero loss.

### Starting and rejoining

Two nodes cannot distinguish a failed partner from a broken connection. Every node therefore contacts its partner **before** it starts Raft and accepts writes.

One exception is initial provisioning. A fresh bootstrap or pair restore creates an initial epoch, one voter and a durable one-use authorization for node 1 to start alone. Consume it before the first write. Node 2 always starts empty as the designated learner and never self-bootstraps. An existing node must never recover this privilege by retrying bootstrap or restore.

| Situation at startup | Result |
| --- | --- |
| Partner has the same epoch | Resume the stored roles. |
| Partner has a higher epoch | Become passive and synchronize. |
| Partner unreachable, last role passive | Stay passive and serve queries. |
| Partner unreachable, last role active | Serve queries only and wait. An operator can confirm the active role after checking that the partner is not active. |
| Both claim the active role in the same epoch | Refuse writes on both and report the conflict. |

A former active compares its log with the fork point.

| Its state | Synchronization |
| --- | --- |
| No entries after the fork point | Keep all data, adopt the new term and replay what is missing. |
| Diverged, last checkpoint at or before the fork point | Preserve the extra entries, cut the log at the fork point, reload the checkpoint and replay. |
| Diverged, checkpoint already contains later entries | Preserve the old state, reset the Raft metadata and install a snapshot. Reuse every Parquet file whose hash matches. |

**Preserved writes.** Keep the old `raft.redb` and hard links to its Parquet files under `diverged/<epoch>/`. Show this in the dashboard until an operator deletes it. A command lists or exports the extra writes. MonsterDB never merges them automatically.

### Size of a resynchronization

Data is partitioned by UTC day. Unchanged days keep their files, and bulk segments are identical on both nodes. For other days each node writes and compacts on its own schedule, so equal data can have different hashes. A snapshot can then transfer far more than the actual change.

- **More log.** `retained_logs` defaults to 512 entries. Raise it for pairs and add a byte limit. OpenRaft limits by count only, so the byte limit needs its own purge trigger. Startup reads and verifies the whole log, which limits how much is reasonable.
- **Aligned files, only if measurements justify it.** Replicate checkpoints as log entries so that both nodes write files at the same index with the same compaction choice. This helps only if the Parquet writer produces identical bytes, which is unverified.

### Automatic takeover with a witness

Automatic takeover is unsafe with only two participants. Add an optional `monsterdb witness` process on a third machine. It stores only the epoch, the active node, a lease and the in-sync flag.

| Event | Rule |
| --- | --- |
| Passive lost | The active registers `ALONE` with the witness before acknowledging alone. |
| Witness lost | The active continues while the passive is connected. |
| Passive and witness lost | The active stops writes before its lease expires. |
| Active lost | The witness grants a new epoch only after the lease has expired and only to a passive marked in sync. |

Measure leases with monotonic clocks and include a safety margin. Without a witness, takeover stays manual.

## Configuration

| Key | Proposal |
| --- | --- |
| `profile` | Add `secure-pair` with TLS and accounts, and `local-pair` for loopback tests. |
| `cluster.voters` | Exactly two Raft addresses, ordered by node ID. The pair record decides which node votes. |
| `cluster.pair.ack_timeout_ms` | Default 2,000 |
| `cluster.pair.witness` | Optional address, added with step 6 |
| `storage.retained_log_bytes` | Byte limit for retained log entries, added with step 5 |

The storage identity records whether a directory is standalone. An existing standalone database moves to a pair through [backup and restore](../docs/operations.md#backup-and-restore) with a new cluster ID. Direct conversion is a possible later addition.

## GraphQL and dashboard

The [management schema](../api/schema.graphql) includes the redundancy contract. It is tested against the existing GraphQL schema by [pair.test.cjs](../api/pair.test.cjs). No additional public port is needed.

- Expose `redundancy` locally on both nodes, null outside pair mode. Return the last observed partner state with its timestamp. Unknown lag, partner progress and active identity stay null. Never show an unreachable peer as healthy. Update the dashboard via `redundancyChanged` with a five-second polling fallback.
- Add a **Redundancy** panel and persistent header badge. Display the connected node, active node, role, epoch, write availability, last contact, replication lag, both durable and applied positions, verification index, snapshot bytes, divergence and visible single-copy warning. Distinguish the role from permission to write. A fenced active is read-only. Link to the partner explicitly without sharing credentials or moving a session.
- Monitors may inspect status. Only a cluster administrator on the writable active can change the acknowledgment timeout. Show units, current effective value, revision and consequences of single-copy writes. Validate the 100–60,000 ms range, reject stale revisions, replicate the update and verify it after restart and promotion. Identity, ports, credentials and storage paths stay in local YAML. On the passive disable all data and settings edits. Keep the query editor available for reads.
- **Switch active** is available only on the synchronized active. Show source, destination, pending transactions and expected epoch. Explain that connections stay on their original server. Require explicit confirmation. Submit `switchActive` once, follow the request ID through drain, sync, transfer and verification. Reconnect the status subscription to the same endpoint after interruption and poll `redundancyOperation`. Keep the old console open in read-only mode after success. Never replay a mutation on another host.
- Keep **Emergency promotion** and **Confirm isolated active** separate from the planned switch. These narrowly scoped administrative controls are the only exceptions to the client write gate. Require a verified administrator, the expected epoch, identification of the fenced partner and explicit safety confirmations. A declaration is an operator assertion, not proof of fencing. Never expose takeover through anonymous LAN or cross-origin read access.
- Persist operation receipts across restarts and role changes. The same request ID and payload returns the original operation. Reject reuse with different input, stale epochs, incorrect partners and simultaneous changes. Recheck authorization and state server-side. Audit actor, nodes, old/new epochs, request ID, barrier index, confirmations and outcome without credentials or SQL data.

## Implementation sequence

### 1. Prototype the risky parts

- [x] Force a learner to become the only voter by appending a membership entry, then restart and write after log purge.
- [ ] Exercise an explicitly staged uncommitted tail during emergency promotion.
- [x] Preserve divergent history and rejoin through reset and replay or snapshot without enabling `allow_log_reversion`.
- [x] Move the single vote between two running nodes with a normal membership change.
- [x] Decide from the results whether promotion can run inside the live process or needs a restart. Stop and revise this plan if OpenRaft cannot support one of these cases.

### 2. Pair mode

- [x] Add the profiles, validation and pair record. Bootstrap node 1 as voter and admit node 2 as learner automatically.
- [x] Adapt the voter checks in [cluster.rs](../src/replication/cluster.rs), [membership.rs](../src/replication/membership.rs) and [log.rs](../src/replication/log.rs). Reject the general membership endpoint in pair mode.
- [x] Add the acknowledgment states and their durable change.
- [x] Regenerate the [configuration schema](../schemas/monsterdb-config.schema.json) and add a pair example.

### 3. Queries on the passive

- [x] Split current reads from local reads in `Backend::read`. Apply read-only behavior to SQL, HTTP, GraphQL and bulk imports.
- [x] Extend health probes, `/cluster/status`, GraphQL and the dashboard with role, epoch, state and lag.

### 4. Takeover and rejoin

- [x] Load the durable epoch before starting Raft, check it on peer traffic and require the partner handshake before reopening writes after restart.
- [x] Add administrator commands for planned switch, promotion and confirming the active role. Each requires the expected epoch and writes an operational log entry.
- [x] Use incremental catch-up, snapshot transfer or archival and full reset according to history.
- [x] Implement the GraphQL contract and dashboard controls above, then pass the [local acceptance gates](pair-acceptance.md) in both directions.

**Steps 2 to 4 form the first release.** Do not ship pair mode without the startup handshake.

### 5. Reduce resynchronization

- [ ] Measure transferred bytes against changed bytes after outages of one minute, one hour and one day, with live ingestion and compaction.
- [ ] Add the byte limit and choose defaults from the results, including startup time.
- [ ] Check whether Parquet output is reproducible. Align checkpoints only if the measured transfer is a real problem.

### 6. Witness

- [ ] Implement the witness, leases and automatic takeover. Repeat every partition test with each connection cut separately.

## Acceptance tests

Extend the [cluster lab](../tests/cluster/README.md) and [Raft tests](../tests/raft.rs) with two processes. Reuse the existing test controls for isolation, delayed flushes and crashes.

| Scenario | Required result |
| --- | --- |
| Flush on the passive delayed while `IN_SYNC` | No acknowledgment until the second copy is durable or the timeout has changed the state to `ALONE`. |
| Passive stopped under write load | Writes continue after the timeout. Lost redundancy is visible. |
| Passive returns with and without the required log | It catches up during live writes. Fingerprints match at one index. |
| Active killed while `IN_SYNC`, passive promoted | Every acknowledged write exists exactly once. Retries with the same `Idempotency-Key` add nothing. |
| Active killed while `ALONE`, passive promoted | The warning appears. After rejoin the extra writes are preserved and both nodes match. |
| Connection cut, passive promoted, connection restored | The older epoch stops accepting writes and rejoins as passive. |
| Former active restarts without a connection | It never accepts writes without confirmation. |
| Both nodes restart, in either order | Roles resume without operator action once they reach each other. |
| Crash at each step of promotion, log cut, reset and snapshot | Restart completes the operation or keeps the previous valid state. |
| Queries on the passive during replay, snapshot and active failure | Each query sees one consistent snapshot. Writes fail with `25006`. |

**Known limit.** With manual takeover, an isolated active continues writing `ALONE` while the operator promotes the passive. Both then accept writes until the connection returns. The epoch resolves which node wins, and the other node's writes are preserved but not merged. Operators must stop or isolate the old active first. Only the witness removes this risk.

Run `cargo test --locked --all-features`, `cargo test --locked --manifest-path tests/cluster/Cargo.toml`, `npm test` in `api` and `npm run test:release` against the rebuilt executable. Also test power loss and network separation on two physical machines before recommending pair mode for production.

## Documentation

- [x] Add a pair guide covering setup, routing, takeover, rejoin and preserved writes. State clearly when only one copy exists.
- [x] Update the [design goals](design-goals.md#high-availability), [architecture](../docs/architecture.md#6-cluster-operation-and-boundaries), [operations](../docs/operations.md) and [configuration](../docs/configuration.md) guides.
- [x] Document coordinated upgrades and block replication across versions. Rolling upgrades remain deferred.

## Implementation notes

The first implementation uses a durable switch intent and resumes it from the monitor. It fences replication before admitting a different epoch. Emergency promotion restarts the local service. A returning older active always archives its old state and rejoins from a reset, avoiding speculative truncation. Routine passive downtime uses normal log replay or a snapshot. Both binaries must have the same version. Upgrade both in a maintenance window. The optimization and witness work remains separate from manual failover.

## First-version decisions

| Question | Proposed default |
| --- | --- |
| What if the passive does not answer? | Continue alone after 2 seconds. A strict mode that stops writes could be optional. |
| Who triggers a takeover? | An operator. Automatic only with a witness. |
| Writes sent to the passive? | Reject them on every data interface. No forwarding or session transfer. |
| Active restarts and cannot reach its partner? | Wait for confirmation. This favors consistent data over availability. |

## Out of scope

More than one passive, writes on both nodes, automatic merging of diverged data and replication between separate clusters.
