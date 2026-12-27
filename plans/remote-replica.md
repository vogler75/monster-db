# Asynchronous replication to a remote passive

**Goal** — Keep a readable copy of an active/passive pair at a distant site. Writes on the active never wait for the link. The passive follows by receiving the log, and operators can see how far behind it is.

**Status** — Proposal. Nothing is implemented. The findings come from reading MonsterDB at commit `3914c6c` and OpenRaft 0.10.2. No slow link has been tested yet, so step 1 measures the current behavior first.

This extends the [pair design](two-node-redundancy.md). Roles, epochs, fencing and manual takeover stay as they are.

## Decisions for review

| Decision | Recommendation | Consequence |
| --- | --- | --- |
| Which mode to extend | Active/passive with a new asynchronous policy | One writer and one history. No merge rules or table restrictions as in active/active. |
| How to enable it | `cluster.pair.replication: asynchronous` in the YAML of **both** nodes. The default stays `synchronous`. | Same pattern as `require_two_copies`. Changing it needs a restart of both nodes. |
| What a successful write means | Durable on the active only | Losing the active site loses every write the passive has not received. |
| What happens when the lag grows | Warn and keep accepting writes | The link can never stop production. Lag is bounded by monitoring, not by the server. |
| Failover | Manual, as today | A planned switch loses nothing. An emergency promotion can lose the lag. |
| Active restarts while the link is down | Keep waiting for an operator to confirm | Safe against two writers, but a reboot during a link outage pauses writes. See [open questions](#open-questions). |

**Target for the first release:** 300 ms round trip, 10 Mbit/s, 1% packet loss and link outages of one hour, without a full resynchronization.

## Why the pair does not work over a slow link today

The log is already shipped and a passive that falls behind already receives missing files. Six details assume a local network.

| # | Finding | Effect over distance |
| --- | --- | --- |
| 1 | **Each append must finish within 160 ms.** OpenRaft uses `heartbeat_interval` as the limit for log replication, and [network.rs](../src/replication/network.rs) applies it to the whole request. That includes the upload of up to 8 MiB and the disk sync on the passive. | Above about 160 ms the active never sees a confirmation. It resends the same entries after a 200 ms pause until the log is purged, then sends a snapshot instead. Large batches fail at lower latency too: 8 MiB in 160 ms needs over 400 Mbit/s. |
| 2 | **Opening a connection must finish within 500 ms**, including TLS ([tls.rs](../src/tls.rs)). A new TCP and TLS 1.3 connection takes two round trips. The peer client uses HTTP/1.1, so a request that times out also costs its connection. | Above about 250 ms the peers cannot connect at all. This limit affects active/active as well. |
| 3 | **At most 64 entries per request, one request at a time** ([cluster.rs](../src/replication/cluster.rs)). | About 640 entries per second at 100 ms, however fast the link is. |
| 4 | **Synchronized writes wait** for the append and then for a separate status request ([pair.rs](../src/replication/pair.rs), `ack_pair`). | About two round trips per write. After a timeout the pair works alone, catches up and starts waiting again, so latency swings. |
| 5 | **The comparison needs both nodes at the same index at the same moment** ([membership.rs](../src/replication/membership.rs), `compare` and `pin`). It blocks new writes for each attempt. | Under steady writes the passive is always slightly behind. The pin keeps failing, the pair never becomes verified, and every attempt stalls writers for a round trip. |
| 6 | **Only 512 log entries are kept after a checkpoint** (`retained_logs`), and checkpoints run every 30 seconds. | At 100 entries per second an outage of a minute can require a snapshot. The nodes write and merge Parquet files independently, so a snapshot may resend far more than what changed. |

Two smaller points matter on metered or lossy links. Both nodes probe each other every 250 ms, and each answer contains up to 128 stored operations. One failed probe also resets the verified state.

Findings 1, 2, 3, 5 and 6 are worth fixing for **synchronous** pairs too.

## Design

### Write path

In asynchronous mode `ack_pair` returns after the local commit. It keeps the final role check, so a write that races with a switch still fails. It never changes the single-copy flag and never waits for the peer.

- Store the pair as single-copy when it opens in this mode. If an operator later returns to `synchronous`, the pair starts in `CATCHING_UP` and must verify before it claims two copies.
- Report `requiredDurableCopies` as 1.
- Reject `require_two_copies: true` together with `asynchronous` at startup.
- Add the mode to the pair contract in `Transport::new`. Nodes with different modes then refuse to connect.

### Transport

- **Append limit.** For pairs, ignore the OpenRaft limit and allow 5 seconds plus the payload size at 256 KiB/s. A pair has one voter, so a slow append cannot cause an election. OpenRaft leaves enforcement to the transport and keeps polling a late heartbeat. Majority clusters keep the current rule.
- **Connections.** Allow 5 seconds to connect for pairs and active/active. Keep 500 ms for majority clusters, where a dead leader must be noticed quickly.
- **Batches.** For pairs raise `max_payload_entries` from 64 to 4,096. The existing 8 MiB read limit then bounds a request. At 100 ms this allows more than a 100 Mbit/s link can carry, so parallel requests are unnecessary. Lower the byte limit if step 1 shows that large requests delay recovery on slow links.
- **Probes.** Omit the operation history from regular probes. Send only the last operation, which is enough to recognize a completed switch. In asynchronous mode probe every second and report the peer as lost after 10 seconds without an answer.

No new timeout setting is needed. Both limits follow from the profile and the payload.

### Log retention

The passive should catch up from the log after an outage. Snapshots stay the fallback.

- Turn off OpenRaft's automatic purge for pairs by setting `max_in_snapshot_log_to_keep` to its maximum. Purge explicitly with `raft.trigger().purge_log(index)` after each checkpoint, on both nodes. OpenRaft still refuses to purge entries that no snapshot covers.
- On the active, keep every entry the passive has not durably stored, up to the new `storage.retained_log_bytes`. Keep at least `retained_logs` entries as today. On the passive, `retained_logs` alone applies.
- Beyond the byte limit, or when free disk space falls below a reserve, purge anyway. Log a warning that the passive will need a snapshot.
- Track entry sizes when appending. Rebuild the totals in `Disk::open`, which already reads and verifies every entry. This makes startup time grow with the retained log, so measure it before choosing the default. Start with 4 GiB.
- While a snapshot is being sent, keep the entries after its index under the same limit. Otherwise a transfer that takes hours is followed by another snapshot.

This also completes the open byte limit from [step 5 of the pair plan](two-node-redundancy.md#5-reduce-resynchronization). `raft.redb` reuses freed pages but does not shrink after a large backlog. Document that.

### Verification without stopping writes

Replace "pin now" with "pin when you reach index N".

1. The active captures its current state at index N and sends the pin request. It does not block writers.
2. The passive arms the pin. When `Machine::apply` reaches N, it captures that state. It applies one entry at a time, so N always exists unless a snapshot skips it.
3. If the passive is already past N, it reports that and the active retries with a newer index.
4. Both sides hash as today. The active holds the snapshot, not the writers.

A pin expires after 60 seconds without being reached, or when the epoch changes. Use the same method for synchronous pairs and for adding a cluster member. Only the planned switch still compares while writes are paused.

### State and lag

Add `STREAMING` to `PairState`. It means the copies matched at the last verification and the passive is following. `IN_SYNC` stays reserved for pairs whose writes wait for both copies.

| State in asynchronous mode | Meaning |
| --- | --- |
| `CATCHING_UP` | The passive is receiving a snapshot or has not been compared since a restart. |
| `STREAMING` | Verified and following. The lag tells how current it is. |
| `ALONE` | No contact for 10 seconds. The active keeps writing. |

Report the lag in units an operator can act on:

- **Seconds.** The active samples its log index and a monotonic clock at most every 100 ms in a bounded buffer. The lag is the age of the oldest commit the passive has not durably applied. It is zero when nothing is pending, even if no writes arrive.
- **Bytes.** The log bytes after the passive's position, from the same totals as retention. Show how much of `retained_log_bytes` is used, because reaching it means a snapshot.
- **Data as of.** The passive reports the commit time of its newest applied command. Every command already carries this time and `Receipts::advance` keeps its maximum. It needs no contact with the active, so it is available when the active is lost and an operator must decide on a promotion.

### Changing the active

**Planned switch.** Allow it from `STREAMING`. Check that the lag is below a few seconds, close the write gate, wait up to 60 seconds until the passive has durably applied everything, compare, then transfer as today. If anything fails before the switch intent is stored, reopen the gate and keep the active. No write is lost, but writes pause for the drain and the comparison.

**Emergency promotion.** The existing safeguards apply. Show **Data as of** and the last known lag before confirmation, and record both in the operation log. In this mode lost writes are the normal result of a failover, not an exception.

**Return of the old active.** It already archives its state under `diverged/<epoch>` and rejoins. There is still no tool to read that archive. Add an offline command that lists the log entries after the fork point and exports them, so that operators can recover the missing readings.

## Configuration

```yaml
cluster:
  pair:
    # Both nodes must agree. Default: synchronous
    replication: asynchronous
storage:
  # Log kept for a passive that is behind. Default to be confirmed by step 3.
  retained_log_bytes: 4294967296
  # Set this below the capacity of the link.
  snapshot_bytes_per_second: 1000000
```

`ack_timeout_ms` has no effect in asynchronous mode. Reject `updateRedundancySettings` there and hide the control. Regenerate the [configuration schema](../schemas/monsterdb-config.schema.json) and add an example for a remote passive.

## API and dashboard

| Field on `Redundancy` | Type | Meaning |
| --- | --- | --- |
| `replicationMode` | `SYNCHRONOUS` or `ASYNCHRONOUS` | Configured policy |
| `lagSeconds` | `Float` | Age of the oldest commit missing on the passive. Null without contact. |
| `lagBytes` | `UInt64` | Log bytes missing on the passive |
| `retainedLogBytes`, `retainedLogLimit` | `UInt64` | Space used and available before a snapshot is needed |
| `dataAsOf` | `Instant` | Commit time of the newest change applied on this node |

- On the Redundancy page show the lag in seconds as the main value, then bytes, retention use and **Data as of**. Do not call a healthy `STREAMING` pair degraded, as the current banner would for every state other than `IN_SYNC`.
- Warn when the lag exceeds 60 seconds, when retention is above 80%, and when the peer is lost. Log each change once.
- Add the lag to the metric history so that a slow trend is visible.

## Implementation sequence

### 1. Reproduce and measure

- [ ] Add test controls that delay peer requests, limit their throughput and drop some of them. They run on every platform.
- [ ] Record the current behavior at 20, 100, 200 and 400 ms: write latency, lag, state changes, appended and resent bytes, snapshots.
- [ ] Repeat with a secure pair and `tc netem` on Linux. The test controls cannot show the cost of real TCP and TLS round trips.
- [ ] Measure idle traffic per day and how many Parquet files have equal hashes on both nodes.

**Stop and revise** if the measurements contradict the findings above.

### 2. Fix the transport and verification for all pairs

- [ ] Append limit, connection limit, batch size and smaller probes.
- [ ] Pin at a future index. Remove the write gate from `compare`.
- [ ] Check that synchronous pairs on a local network keep their latency and still detect a lost peer.

This step is useful alone and can ship first.

### 3. Keep the log for the passive

- [ ] Explicit purge, byte totals, `retained_log_bytes` and the free space reserve.
- [ ] Measure startup time with 1, 4 and 8 GiB of retained log and set the default.

### 4. Asynchronous mode

- [ ] Setting, contract, write path, `STREAMING`, lag and **Data as of**.
- [ ] Planned switch with a bounded drain. Promotion with the additional information.
- [ ] GraphQL schema, example operations, dashboard and warnings.

### 5. Recovery and documentation

- [ ] Command to list and export writes preserved under `diverged`.
- [ ] Guide for a remote passive: sizing the link and the retained log, first copy, monitoring, both kinds of failover. Update [redundancy](../docs/redundancy.md), [replication modes](../docs/replication-modes.md), [configuration](../docs/configuration.md) and the [design goals](design-goals.md#high-availability).

### 6. Optional, only if measurements justify it

- [ ] Compress append requests with zstd. Log entries are uncompressed today.
- [ ] Start a passive from a backup archive carried to the remote site. A 50 GB first copy takes about 11 hours at 10 Mbit/s.

Steps 1 to 5 form the first release of the mode.

## Acceptance tests

Extend the [pair acceptance suite](pair-acceptance.md). Compare logical fingerprints at one index after each scenario.

| Scenario | Required result |
| --- | --- |
| 300 ms round trip, 10 Mbit/s, 1% loss, steady writes for 10 minutes | Write latency on the active matches a standalone node within measurement noise. The lag stays bounded, the pair stays `STREAMING` and no snapshot is sent. |
| Same link, synchronous mode | Writes are slow but the pair reaches and keeps `IN_SYNC`. |
| First comparison under continuous writes | It completes. No write waits for it. |
| 16 MiB commit on a slow link | It arrives once. Later entries follow without a snapshot. |
| Link down for one hour under load | Writes continue. The passive catches up from the log and reports a decreasing lag. |
| Outage beyond `retained_log_bytes` | A warning appears, a snapshot is sent and the passive then streams again. |
| Snapshot interrupted several times | Finished files are not sent again. |
| Active killed with a known lag, passive promoted | **Data as of** matches the newest row on the passive. The missing writes can be listed and exported after the old active returns. |
| Planned switch under load | No acknowledged write is lost. Writes pause for a bounded time. |
| Planned switch with the link failing during the drain | The active resumes writes. The epoch is unchanged. |
| Modes differ between the nodes | They refuse to connect and explain why. |
| Mode changed back to `synchronous` | The pair verifies before it reports `IN_SYNC`. |
| Existing local pair tests | Pass unchanged. |

A link simulated on one machine does not prove behavior between two sites. Run one test over a real remote connection before recommending the mode for production.

## Open questions

1. **Should an active resume writes after a reboot while the link is down?** Today it waits, because the passive might have been promoted meanwhile. For a remote copy that means a site can be stopped by its own backup link. An opt-in setting could allow it, at the risk of two writers until the link returns. Recommendation: keep waiting in the first release and decide with operators.
2. **Is one hour of outage the right target?** It determines the default of `retained_log_bytes`.
3. **Should a passive be able to lag on purpose**, for example by one hour, to protect against accidental deletes? Not planned here.

## Out of scope

More than one passive, a remote passive attached to a majority cluster, automatic takeover, chained replication and replication between separate clusters. The retention and transport changes are prerequisites for the second of these.

## Related work

- Issue 9 and issue 13 also change the transport limits, for majority clusters.
- Issue 12 removes a disk sync per append, which shortens every append on the passive.
- Issue 15 adds the pair suites to CI. The new scenarios belong there.
