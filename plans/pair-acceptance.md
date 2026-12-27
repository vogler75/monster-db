# Two-node redundancy acceptance

Use the [pair design](two-node-redundancy.md) and [operating guide](../docs/redundancy.md). The [runner](../api/pair.mjs) starts two distinct processes on one machine. Every client address is on 127.0.0.1. The source database does not participate.

| Process | Time-series HTTP | PostgreSQL | Private replication | Dashboard and GraphQL |
| --- | ---: | ---: | ---: | ---: |
| Offline source clone during export | 24080 | 24081 | 24082 | 24083 |
| SCADA node 1 | 24180 | 24181 | 24182 | 24183 |
| SCADA node 2 | 24190 | 24191 | 24192 | 24193 |
| Small node 1 | 24280 | 24281 | 24282 | 24283 |
| Small node 2 | 24290 | 24291 | 24292 | 24293 |

## Reproduce

From the repository root, build the debug server, install the locked client dependencies and check the API and workload separately.

```powershell
cargo build --locked --bin monsterdb
npm ci --prefix api
npm --prefix api test
npm --prefix api run test:pair-fixture
npm --prefix api run test:pair
npm --prefix api run test:pair-ingest
npm --prefix api run test:pair-secure
```

For a browser switch set `MDB_PAIR_UI=1` and optionally `CHROME_PATH`. To inject disk and network failures, build with `cargo build --locked --features test-controls --bin monsterdb`, set `MDB_PAIR_FAULTS=1` and run the small test. Run `npm --prefix api run test:pair-faults` with the same build for P17 and P18. Keep test controls on loopback only. Rebuild without the feature for ordinary deployments.

The standalone workload check alone never counts as a replication pass. The small test retains both data directories and server logs under the printed `.local/integration-*` directory. Run only one instance of each lab at a time. Stop on port conflicts. Never stop unrelated processes.

## Large data preparation on Windows

1. Stop the standalone source before copying. The [cold-copy script](../scripts/copy-pair-seed.ps1) requires exclusive access to its existing node lock. It refuses links and existing lab directories. Budget five copies plus 10 GiB of spare space. Keep this unencrypted lab on a protected test drive.
2. Run the first two commands below once. They use `D:\MonsterDB\single\data` as a read-only source. The offline clone in `D:\MonsterDB\redu\source` uses temporary loopback endpoints. Its server streams a backup to node 1. Verification extracts into temporary storage on D:. No multi-gigabyte file is buffered in JavaScript.
3. For an already prepared lab run only the last command, with the verified `scada.mdbpack` and `seed.json` in node1 and an empty node2. The runner refuses existing replicas. For repeat runs preserve the previous lab separately and use a fresh lab. Never copy a voter identity to the passive.

```powershell
.\scripts\copy-pair-seed.ps1
node --max-old-space-size=256 api/pair-seed.mjs
npm --prefix api run test:pair-scada
```

For subsequent builds run `npm --prefix api run test:pair-recheck` with both test processes stopped. This reopens the existing SCADA copies without bootstrap, checks the original catalog and sampled counts, and switches the active role once. The secure pair test generates temporary certificates with OpenSSL.

## Acceptance gates

Allow 90 seconds per small convergence check and one hour per large transfer or cold startup. A timeout is a failure. No manual copying or re-importing after the first restore. Verify the pinned logical fingerprint at one applied index. Byte-for-byte equality of independently compacted files is unnecessary.

| ID | Action | Required observation |
| --- | --- | --- |
| P01 | Restore only node 1 under a new pair ID without bootstrap. Start it with node 2 absent. | Verify every archived file, compare the SCADA inventory with the saved source inventory and check exact row counts on the three largest tables of each kind. No hard-coded measurement name. |
| P02 | Write a keyed relational table with JSONB and a measurement, then start empty node 2. | Node 2 obtains history, schema and the new log tail through the peer protocol. Require two matching roles, an identical epoch, a verified index at least as high as the seed, durable and applied progress through the barrier, and matching inventory. |
| P03 | Kill node 2. Change a JSONB value, delete a row, insert one, commit, roll back another, create an event table and write two time points out of order. Retry the same batch key. | Active reports ALONE. The original measurements and normal rows remain readable. After rejoin both contain only IDs 1 and 3, revisions 2 and 1, event 11, and powers 10, 20, 30 in time order. InfluxQL mean is 20. |
| P04 | Try PostgreSQL, Line Protocol and GraphQL writes on the passive. | SQLSTATE 25006, HTTP 409 with no redirect and GraphQL READ_ONLY. Neither node contains the rejected changes. |
| P05 | Hold sessions to both nodes and an uncommitted write on node 1. Switch through GraphQL. | Epoch increases exactly once. Old transaction cannot commit. Sessions stay on their original server. New writes on node 2 appear on node 1. |
| P06 | Stop former active, then write an ordinary SQL row and measurement to node 2. Restart node 1. | Both contain exactly events 11, 12, 13 and powers 10, 20, 30, 40. |
| P07 | Change the timeout, retry with identical ID and attempt a stale revision. | Apply once. Reject stale update. New active shows the same revision and value. |
| P08 | Kill active, read locally, attempt unsafe promotion, then confirm fencing and loss acceptance. | No automatic takeover. Reject missing confirmation. After promotion and restart, a new row replicates to the returning former active. |
| P09 | Exercise the browser on both nodes. | Both show 2 / 2 ready and both processes' activity. Select the remote CPU chart on each tab. Check roles, lag, timeout and progress. Editing and switching are disabled for a passive or unprivileged user. Confirming a switch changes the badges on both tabs without moving either connection. |
| P10 | Delay passive durability, interrupt snapshots, exhaust retained logs, restart both in each order and split the network. | Check the additional [failure matrix](two-node-redundancy.md#acceptance-tests). Test actual power loss and independent disks separately before production use. |
| P11 | Crash after the switch intent, after the peer fence, then after role publication in separate runs. Restart the affected node. | The pending switch completes once, the previous request ID returns the successful receipt and both replicas agree on the new epoch. |
| P12 | Leave an unreplicated event on the failed active. Crash during promotion and after archival on the returning node. | The promoted node accepts a new event. Both live copies exclude the divergent event and the former writer reports its archived epoch. |
| P16 | Lose one node for good during a switch, in turn the source before the peer fence, the source after it, the target after the fence and the target after it took the vote. Promote the survivor, write, then restart the lost node. | The survivor accepts writes without the peer. The epoch never ties with a switch the lost node completed. The returning node archives its state and rejoins as passive with the same rows. |
| P17 | Fill a large native table and slow down every comparison batch. Interrupt the network briefly, with and without writes. Then restart both nodes with the slow comparison on the passive. | After the interruption the pair is IN_SYNC without comparing data. After the restart the comparison takes longer than the stall limit of the test build and still succeeds. |
| P18 | Require two copies. Write before the passive joins, while it is isolated during a write, while it is known to be gone and after it returns. | Early writes fail with 53300 and store nothing. The interrupted write is uncertain, and its retry succeeds only once both copies exist. Writes resume without intervention. |
| P13 | Query the active from the passive and vice versa, before and after a switch. Repeat the status check with a monitor account on a secure pair. Stop the active on a disposable pair. | Both can report remote readiness and metric history when healthy. The remaining readable passive reports an unreachable peer and no available writer. Monitoring grants no access to admin operations. |
| P14 | Watch a newly restored SCADA node while the other has a warm tag cache. Open both dashboards. | Both report the same indexing node. Its current table and segment progress advance automatically. The pair can be IN_SYNC while indexing. Once finished, the current job clears and CPU drops. Counts and selected readings match on both nodes. A cached restart skips completed scans. |
| P15 | Poll both dashboards while ingesting 100,000 points in ten batches. Sample the interval between commit and application. Stop the active separately in the browser test. | A confirmed writer remains visible during application. Both SQL counts match. A real outage clears the leader and the passive warns that local data may be stale. |

For each failure keep the request ID, pair ID, logs, epoch, commit and applied indexes and the original archive. Never treat a single-host run as proof of hardware fault isolation.

## Local validation record

On 2026-12-26 the Windows debug lab restored a verified 9,636-file archive at index 50,001 to node 1. Node 2 started empty. The source catalog had 277 tables and an estimated 2,349,067,634 rows. The inventory check sampled exact counts for Meter_Input.Signal (86,138,112), PV.Calc.BurnWatt (89,287,315) and PV.Calc.FlowWatt (96,177,453). The test created additional relational and measurement fixtures independently.

After initial synchronization, passive downtime, a planned switch and reverse catch-up, node 2 was active at verified index 50,015. Reopening both copies on the final debug build verified the original catalog and sampled counts again. Switching back produced epoch 3 with node 1 active and matching applied, durable and verified positions at 50,019.

For P13 and P14 the SCADA pair was reopened with its existing configurations. Both dashboards reported two ready nodes at verified index 50,021 while the passive was still building local tag indexes. The segment counter advanced on both pages. After the last of 274 bulk tables finished, the passive dropped from about one busy core to less than 0.1. On a subsequent passive-first restart, node 2 reported one ready node and no available writer until node 1 returned. Both reused all 274 caches and showed replica comparison in progress. Both then reported IN_SYNC at index 50,022 with zero lag and no role change. Read-only checks agreed on the 280-table catalog, sampled SQL counts and the latest ten PV.Calc.FlowWatt readings. CPU usage and timing will vary by host and build.

The small lab separately exercised session fencing, delayed flushes, network isolation, missing logs, interrupted snapshots, interrupted switches, promotion, archival and both restart orders. TLS authorization and the browser controls ran in separate checks. No independent-host power-loss test was performed.
