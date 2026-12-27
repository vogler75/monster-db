# Clustering and two-node redundancy

**If two sites lose contact, which one should keep accepting writes?** Start with that question when choosing a replication mode.

| What the application needs | Choose | Main trade-off |
| --- | --- | --- |
| Every successful write survives the loss of one server. Another server takes over automatically. | [Majority cluster](#majority-cluster) with three voters | Two voters must be able to communicate. |
| One production writer and a readable standby on two machines. Operators control the switch. | [Active/passive](#activepassive-redundancy) | Losing the active requires intervention. Writes made with just one copy are at risk. |
| Two sites must keep recording independently during a network outage. | [Active/active](#activeactive-redundancy) | Local results can differ. The application must accept the merge rules. |

**Redundancy** means keeping additional copies of the data. All three modes do that. In MonsterDB, **cluster** usually means several voting nodes sharing one Raft log. The dashboard's **Redundancy** page is for the active/passive pair. **Active-active** has its own page for two independent writers. A standalone server keeps a single copy.

[Client behavior](#what-the-client-sees) · [Writer + catalog](#the-catalog-owner) · [Conflict examples](#what-merges-after-a-split) · [Check a deployment](#check-a-running-deployment) · [Start or restore](#start-or-restore-the-right-topology)

## What the client sees

| Question | Majority cluster | Active/passive | Active/active |
| --- | --- | --- | --- |
| Who orders writes? | One elected leader for the whole cluster | One designated active node | Each writer orders its own changes |
| Where can I send a write? | Any healthy voter. Followers forward commands to the leader. | Only the active. The passive rejects writes. | Either writer for ordinary SQL and eligible time series |
| What does a successful write guarantee? | A durable majority, at least two of three | Normally both copies while in sync. The active can fall back to one unless you require two. | At least one copy by default. You can require confirmation of both. |
| Where can I read? | Any voter that confirms the current position through the leader and catches up | Both nodes. The passive can be stale. | Both nodes. Each sees its local state. |
| What if the current writer goes down? | The remaining majority elects a new leader. | The passive stays read-only until promoted. | The other writer continues eligible work. Catalog ownership stays fixed. |
| How does a returning node catch up? | Replay the shared log or install a snapshot and replay the tail | Follow the active's history | Exchange missing batches in both directions and merge by key or field |

Keep a transaction on one connection. No mode moves an open SQL session to another server. After a lost commit response, check the outcome before retrying an operation such as an increment.

## Majority cluster

Use this for a shared inventory, a reservation system, or a plant that requires a second durable copy before reporting success.

Suppose A is the elected leader and B and C are followers. A write sent to B goes to A for ordering. Once two nodes have persisted the entry, the cluster can commit it. A copy in the durable log counts even before the next Parquet checkpoint. The third node may still be catching up.

If A becomes isolated, B and C can elect a leader. A cannot acknowledge new writes or establish that a new read is current. If all three lose contact with each other, writes stop everywhere. When A returns, it follows the committed history. **There are no competing committed histories to merge.**

A majority is more than half of the voters. Three voters tolerate one unavailable voter and five tolerate two. With only two voters, both would have to be reachable for every commit. MonsterDB therefore offers separate two-node modes with different guarantees.

[Start a local cluster](../tests/cluster/README.md) · [Route clients](operations.md#routing-and-diagnostics) · [Replace a member](operations.md#return-or-replace-a-member)

## Active/passive redundancy

Use this for a primary SCADA server and a standby that can run reports. The active is the only Raft voter. The passive follows the log as a non-voting replica.

- **Passive or link fails.** A running active normally waits for the passive to persist and apply the write. After the acknowledgment timeout it can continue with one copy. If the active disk is then lost, the latest writes may be lost too. Set [`require_two_copies`](redundancy.md#require-two-copies) to pause writes instead.
- **Active fails.** The passive can still serve its installed snapshot. It rejects writes across PostgreSQL, HTTP and GraphQL. Loss of contact alone never promotes it. An isolated active that restarts also waits for confirmation.
- **Planned switch.** Drain writers, wait for `IN_SYNC`, choose **Redundancy → Switch active** on the active node, then reconnect writers to the new active.
- **Emergency promotion.** First prevent the old active from accepting *any* writes, including from local clients. This is called fencing. Check the last known replication position and accept any potential loss before promotion. This also recovers a survivor of an [interrupted switch](redundancy.md#switch-and-recover). On return, the former active preserves its divergent state and rebuilds from the new active. Operators must reconcile any missing work separately.

Route writes using `/health/leader`. A successful `/health/ready` on the passive indicates local read availability. For a read immediately following a write, use the active.

[Set up a pair](redundancy.md#start-a-local-pair) · [Switch and recover](redundancy.md#switch-and-recover) · [Pair acceptance tests](../plans/pair-acceptance.md)

## Active/active redundancy

Use this when two sites need to keep collecting data during a partition. Each writer has its own single-voter log and a durable queue of changes for its peer. Once the writers have enrolled, either can restart and work offline within its queue and disk limits. When the link returns, both send missing batches and compare the resulting data.

### The catalog owner

The dashboard labels one node **Writer + catalog** and the other **Writer**. The catalog contains database and table definitions. Both nodes hold a copy. One node has authority to change it so the two sites cannot independently create incompatible definitions. The [example configurations](configuration.md#two-independent-writers) set `cluster.active_active.catalog_owner` to `1` on both machines.

| Operation | Writer + catalog | Writer |
| --- | --- | --- |
| Read local data, including joins | Yes | Yes |
| Insert, update, delete and commit transactions on ordinary SQL tables | Yes | Yes |
| Insert points into a time series | Yes | Yes |
| Write a time series with a required measurement field | Yes | Read only |
| Create databases and tables | While connected | No |
| Change managed settings | Yes | No |
| Resolve a disputed measurement field | At a verified common position | No |

If node 1 goes offline, node 2 can still accept shared writes. It cannot take over catalog duties automatically.

MonsterDB detects [eligible tables](active-active.md#automatic-table-selection) from the schema in every database. There is no table list to maintain. Both nodes can write all ordinary tables and time series. The exception is a time series created with `CONFLICTS REVIEW` whose measurement **fields** do not all allow `NULL`. Check `sharedWrites` and `ownerOnlyReason` in the [management API](management.md#active-active-writers). Pre-create time-series tables before ingestion and prepare bulk history before provisioning the pair.

### What merges after a split

Suppose both sites start with machine M7 in Hall A. Both record data while disconnected.

| Changes accepted at the two sites | Result after delivery |
| --- | --- |
| A inserts machine M8 and B inserts M9. | Both rows survive. |
| A renames M7. B moves M7 to Hall B using the original name. B has the newer commit stamp. | B's **whole row** wins, including the original name. |
| A updates M7. B deletes it with a newer stamp. | M7 stays deleted. Replaying the older update cannot bring it back. |
| At the same timestamp and tags, A supplies 20 watts and B supplies 230 volts. | One point contains both fields. Equal observations count once. |
| At another timestamp, A reports 16 watts and B reports 18 watts for the same point. | Both alternatives are retained. The watts field reads as `NULL` until reviewed. Other fields remain available. |

For **ordinary SQL**, the newest row or delete wins per primary key. MonsterDB compares the server's UTC time, then a logical counter. Writer 2 wins an exact tie. Keep clocks synchronized because [clock skew](active-active.md#clock-differences) can change the winner during a split. The order of delivery and timestamps supplied in SQL columns have no effect.

Transactions are atomic locally, but concurrent changes can supersede individual keys. If two disconnected sites both increment a counter from 10 to 11, the merged value is **11**. Use a majority cluster for a shared counter that must record both increments.

For **time series**, the database, table, full tag set and timestamp identify the point. The newest value of each field wins by the same clock. A table created with [`CONFLICTS REVIEW`](active-active.md#choose-how-conflicts-are-handled) shows `NULL` instead until you review the field on the catalog owner. SQL and InfluxQL averages skip such disputed values. Check `monsterdb.measurement_conflicts` before treating an average as complete. If two readings at one instant are separate events, give them distinct stable tags such as `occurrence`.

### What an acknowledgment means

By default a connected writer waits briefly for the other copy. A disconnected writer can acknowledge a local commit. Losing that disk before delivery can lose the change. With `require_two_copies` enabled, writes are rejected before committing while the peer is known to be unavailable. A connection that fails during a commit can still leave a committed local change. **Requiring two copies changes when the client receives success. It does not create a shared order for writes.**

Keep reads on the originating writer for immediate visibility. For Line Protocol, check `X-MonsterDB-Copies` and use the `X-MonsterDB-Batch` token to [check delivery on the other writer](active-active.md#acknowledgments-and-retries).

[Try SQL on both writers](active-active.md#try-ordinary-sql-on-both-writers) · [Simulate a split](active-active.md#try-a-split) · [Recovery and limitations](active-active.md#backup-and-recovery)

## Check a running deployment

Open the console on each node or send this read-only query to `/graphql` on its management port with monitoring access.

```graphql
query ReplicationCheck {
  localNode { id ready }
  cluster { leaderId quorum requiredDurableCopies nodes { id voter } }
  redundancy { role state activeNodeId writable lagEntries }
  activeActive {
    state catalogOwnerId acceptingWrites connected
    queuedBatches lastWriteCopies conflictCount
  }
}
```

| What to inspect | How to interpret it |
| --- | --- |
| `redundancy` has a value | Active/passive. Check `writable` before sending writes. `ALONE` warns that the peer is unreachable. `CATCHING_UP` may include a data comparison. |
| `activeActive` has a value | Active/active. Check **Local queue** on both nodes, then **Applied batches by origin** and **Disputed fields**. `VERIFIED` means both agree at the displayed positions. They can agree that a field is disputed. |
| Both are `null` | Check the configured profile and voters. In a majority cluster, inspect the leader and quorum. A standalone node has one voter. |

Both active/active nodes can pass `/health/leader` because each leads its own log. During a split, node 2 can report `leaderId: "2"`, `catalogOwnerId: "1"` and `connected: false` at the same time. It can commit locally while the catalog owner is unreachable. **Ready nodes** counts readable nodes and cannot tell you how many copies exist for a particular write.

## Start or restore the right topology

Choose the [deployment profile](operations.md#deployment-choices) on each node before initializing storage. Two entries in the YAML `cluster.voters` list identify the machines for either two-node mode. The profile determines how they replicate.

| Mode | Empty deployment | Restoring a verified backup into a new deployment |
| --- | --- | --- |
| [Majority cluster](operations.md#first-start-and-restart) | Start the other voters, then bootstrap node 1 once. | Restore node 1 only. The other members catch up from it. |
| [Active/passive](redundancy.md) | Bootstrap node 1 once. Start node 2 without bootstrap. | Restore node 1 only. Start the passive with empty storage. |
| [Active/active](active-active.md#start-two-fresh-writers) | Bootstrap **each** writer once. Wait for enrollment and verification. | Restore the **same archive** separately into both new writers. |

Start restored nodes and normal restarts **without** `--bootstrap`. To change modes, use a [verified backup and a fresh cluster identity](operations.md#backup-and-restore). For an active/active source, stop producers, drain both queues and verify agreement. If a writer is gone for good, [recover from the survivor](active-active.md#recover-after-losing-a-writer-for-good). Resolve all disputes before moving to a single history.

Each node needs its own directory and space for the full dataset. Nodes write and compact their own Parquet files. Different file counts can represent identical data. Never copy a live directory over its peer or select a winner by file timestamp. Use separate hosts and disks to survive hardware failure. Keep independent backups. Replication also propagates accidental deletes.
