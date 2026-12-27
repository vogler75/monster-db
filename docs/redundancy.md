# Two-node active/passive redundancy

[Compare replication modes](replication-modes.md) · [Two independent writers](active-active.md) · [Majority cluster](operations.md)

Use a pair for one writable database and one locally readable replica. Choose a three-voter cluster instead when a minority must never acknowledge a write. A disconnected pair cannot distinguish a failed peer from a broken link. It never automatically promotes the passive.

## Start a local pair

1. Copy [pair.yaml](../examples/pair.yaml) to two fresh directories as node.yaml. Pick a unique cluster_id. Keep the same ordered endpoints and database in both. On the second copy set node_id to 2, change data_dir to pair2 and increment only the four network ports by ten.
2. In the first directory run `monsterdb serve --config node.yaml --bootstrap` once. In the second run `monsterdb serve --config node.yaml`. Restart either without --bootstrap. Never bootstrap two copies. For an existing backup restore only node 1 under a new identity and skip bootstrap.
3. Inspect [node 1](http://127.0.0.1:24283/ui/#redundancy) and [node 2](http://127.0.0.1:24293/ui/#redundancy). Wait for IN_SYNC and compare the applied indexes before testing. Use PostgreSQL ports 24281 and 24291 or HTTP ports 24280 and 24290. These ports overlap the small acceptance lab.
4. Keep local-pair on a trusted loopback host. For separate machines use secure-pair with certificates, both peer fingerprints and accounts as described in [operations](operations.md). Keep independent disks and enough free space for snapshots, archived state and backups.

## Interpreting activity on both nodes

Open **Overview** on either endpoint. **Ready nodes** counts the nodes reporting local read readiness to that endpoint. A healthy pair shows **2 / 2** from both sides. A node can answer reads with a stale copy after losing contact. For write routing check the active role and its writable flag. For replication check **Redundancy**, the last verified index and the current lag.

**Node activity** shows the two processes side by side. The CPU reading is the number of logical CPU cores used over the last sample. One busy core is about 6.25% on a machine with 16 available logical CPUs. Choose a node on Overview to view its recent CPU history. Two nodes on the same host have separate readings.

| What the dashboard shows | What is happening |
| --- | --- |
| Comparing replicas | Both processes compare a common snapshot of their logical data after either one starts, or after the passive received a snapshot. A short disconnect needs no comparison. While they are checking it, the log positions can be equal and the pair can still show CATCHING_UP. |
| Receiving or installing a snapshot | A replica is transferring or installing data. Check transferred bytes and the applied index. |
| Building tag indexes | A local worker reads tag columns from Parquet for one bulk table at a time. Watch the completed segment count for that table and the number of ready tables. The counts measure work on that node, independently of replication lag. |
| Tag indexes pending | Some bulk tables still need to load their local cache or start indexing. Skipped tables use the ordinary scan path. |
| Unreachable | A peer status request failed. Its current activity is unknown. Check the other dashboard, the peer addresses, certificates, pair ID and epoch before considering recovery. |

Tag caches are derived locally. A newly copied replica can be IN_SYNC and serve reads while it builds them. Tag lookups may take longer during this period. Completed caches are reused on restart when their segment hashes still match. An interrupted table may need another scan. Avoid repeatedly restarting the worker while it is making progress. A difference in cache counts alone does not require a reseed or a role switch.

During sustained ingestion the active can commit a batch before it finishes applying the rows. Readiness can briefly fall during this interval. Both dashboards check the writer's role and availability independently of the applied position. If the passive loses contact with the active, the dashboard warns that local results may be stale. After a disconnect each node logs a warning once and reports recovery with the outage duration when contact resumes.

## Write guarantees

One Raft voter commits locally and streams to a nonvoting learner. A new replica receives missing immutable segments plus the log tail. A logical comparison at a common applied index establishes synchronization. While synchronized the active waits for the passive's durable and applied positions before replying. If the wait expires, the active records single-copy mode and may acknowledge with only its own disk. The initial timeout is 2,000 ms. Change it in Redundancy while synchronized (100–60,000 ms). The persisted revision takes precedence over YAML.

ALONE is a warning. A disconnected passive can serve stale results. A fresh replica cannot read data before installation. Read from the active when you need the latest writes. A successful write during an outage can be lost if the active is destroyed or the passive is promoted before catch-up. Backups remain necessary.

### Require two copies

Set `cluster.pair.require_two_copies: true` on **both nodes** if losing an acknowledged write is worse than pausing. The default is `false`. Nodes with different values refuse to connect to each other.

- While the passive is known to be unavailable or not yet in sync, the active rejects every write before committing. Clients receive SQLSTATE 53300, HTTP 503 or a rejected GraphQL operation. Nothing was stored, so the write can be repeated later.
- If the passive fails during a write, the active may have committed it already. The client receives SQLSTATE 57P03 once the acknowledgment timeout expires. The result is uncertain. Check it, or retry with the same request ID or `Idempotency-Key`, which reports success only after the second copy is confirmed.
- Writes resume by themselves once both nodes are in sync. Reads continue on both nodes.
- A new pair accepts its first write after the passive has joined. After an emergency promotion or a confirmed active, writes stay paused until the other node returns or is replaced. To continue with one node, stop it, set the option to `false` and start it again.

`redundancy.writable` is false while writes are paused, and `redundancy.requireTwoCopies` shows the mode. `/health/leader` still identifies the active.

### Return to IN_SYNC

If both processes kept running, the replicated log proves that their data still matches. The pair returns to IN_SYNC as soon as the passive has caught up, however large the tables are. After a restart, a role switch or a snapshot transfer, the nodes compare their data again. Each keeps the digests of unchanged UTC hours in memory and reads only what changed. A process that just started has no digests and reads all native tables once. The comparison may take as long as it needs while rows are being processed. It is repeated if the other node reports no progress for 60 seconds.

## Compatibility and monitoring

Use identical binaries, database names, accounts and peer lists. The pair checks the build version and configuration before accepting replication. Upgrade during a maintenance window by draining clients, verifying both copies, taking a backup and stopping both nodes. Update both before resuming traffic. Mixed-version rolling upgrades are unsupported.

Use /health/ready for local reads, /health/leader for routing writers, and /cluster/status for observed progress. The management dashboard uses GraphQL. A healthy local read alone says nothing about replication lag.

## Switch and recover

Use Redundancy → Switch active on the current active while synchronized. Drain application writers first. The operation fences writes, changes membership and advances the epoch. Sessions stay on their original endpoint. Reconnect writers to the new active. Passive writes fail with SQLSTATE 25006, HTTP 409 or GraphQL READ_ONLY. Retry an uncertain operation with the same request ID and arguments. Query redundancyOperation to inspect progress.

After a restart an isolated active waits for its peer. Prefer bringing both nodes back. Only confirm an isolated active after independently fencing the other node and verifying which copy is authoritative. If the active is lost, first stop it or isolate it from every writer, including local clients. Verify the last applied position and explicitly accept potential data loss before promoting the passive. Loss of network contact alone is insufficient. Emergency recovery restarts the database service, disconnecting sessions. A returning older active preserves its previous state under data_dir/diverged before rebuilding from the promoted node. There is no automatic merge. Preserve this history for reconciliation.

**Interrupted switch.** If a node fails during a switch, both nodes stay read-only and show SWITCHING. Bring the failed node back and the switch completes by itself. If it is permanently lost, fence it and use Redundancy → Emergency promotion on the surviving node, whichever role it had. The epoch then increases by two, because the lost node may already have completed the switch. If it returns later, it preserves its state and rejoins as passive.

The [GraphQL schema](../api/schema.graphql) and [example operations](../api/examples/dashboard.graphql) cover status, subscriptions, settings, switch, promotion and confirmation on each management endpoint. Use cluster administrator credentials for operations. The [acceptance suite](../plans/pair-acceptance.md) describes the destructive failure tests on disposable data only.
