# Three local MonsterDB nodes

[Project](../../README.md) · [Test cases](../../docs/testing.md) · [Architecture](../../docs/architecture.md)

This independent Rust client generates three isolated configurations, starts the supplied server binary and verifies its behavior. There is no simulated success mode. Building, unit tests and `init` can run independently of the server.

## From a Windows package

Open a terminal in the extracted directory. Start a persistent local cluster for interactive testing, or initialize a second disposable cluster to run the automatic failover checks. The commands below use separate lab directories and port ranges.

```powershell
.\mdb-cluster-test.exe init lab-check 18200
.\mdb-cluster-test.exe check lab-check .\monsterdb.exe --prometheus
.\mdb-cluster-test.exe init lab 18080
.\mdb-cluster-test.exe up lab .\monsterdb.exe
```

Open [the console on node 1](http://127.0.0.1:18083/ui/) while `up` is running. Stop with Ctrl+C and run the same `up` command to resume. These local profiles are for trusted loopback testing. Use [the operations guide](../../docs/operations.md) for a secure deployment.

## Building the harness

Run these commands from `mdb/tests/cluster` with a recent stable Rust toolchain. The first build downloads the dependencies pinned in [Cargo.lock](Cargo.lock).

```powershell
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo run --locked -- init ../../.local/lab-a
```

`init` creates one new lab. Existing directories are never overwritten. The lab contains `cluster.yaml` and a `node.yaml` and `data/` directory for each node. Startup creates a `server.log` per node and a lab-wide startup lock and first-start marker. Runtime data lives outside the source tree and is ignored by Git.

| Process | Influx and Prometheus HTTP | PostgreSQL | Raft | Management |
|---|---:|---:|---:|---:|
| node-1 | 18080 | 18081 | 18082 | 18083 |
| node-2 | 18090 | 18091 | 18092 | 18093 |
| node-3 | 18100 | 18101 | 18102 | 18103 |

All addresses use `127.0.0.1`. The optional final number on `init` replaces the base port 18080. Startup checks that all twelve ports are free. If there is a conflict, create another lab with a different base port. Labs can run concurrently if their port ranges do not overlap. Keep the base port below 32700. Linux assigns ports from 32768 upwards to outgoing connections by default, and such a connection can occupy a node's port while the node is stopped.

## Running with the server

`up` supervises all three processes in the foreground. First run `cargo build --locked` from `mdb` to build the server at the path below. Omit `.exe` on Linux.

```powershell
cargo run --locked -- up ../../.local/lab-a ../../target/debug/monsterdb.exe
```

The runner prints the ports and elected leader. Use the leader's HTTP port for Grafana and direct manual tests to that node. On Ctrl+C or unexpected exit of a process, the runner forcibly terminates its own children. It preserves their data. Running `up` again on the same lab restarts without bootstrapping. Graceful production shutdown and automatic client routing are separate concerns.

`check` is a self-contained integration test. It starts all processes itself and requires a **freshly initialized** lab on each run. A previous `up` must have released the ports in use.

```powershell
cargo run --locked -- init ../../.local/check-a 19080
cargo run --locked -- check ../../.local/check-a ../../target/debug/monsterdb.exe
```

Use a separate lab to test the Prometheus profile.

```powershell
cargo run --locked -- init ../../.local/check-b 20080
cargo run --locked -- check ../../.local/check-b ../../target/debug/monsterdb.exe --prometheus
```

1. Wait until all three processes report the same membership, term and reachable leader.
2. Insert machine records through SQL and check isolation and rollback. Ingest the measurements twice, provoke a type conflict and compare externally visible results.
3. Forcibly stop the leader. Both remaining processes must report a higher term, the same new leader and at least the previous commit position. Repeat every query.
4. Update the machine location through the new leader. Restart the old node, wait until it catches up to the new commit index and rerun the queries.
5. Stop both followers. The single remaining node must reject a new measurement with HTTP 503. Success and silence both fail the test. A previously submitted command may still have an unknown outcome.
6. Stop the last process too. Start all three without bootstrap and recheck the location and measurements. Success returns exit code 0. Failed checks report errors and clean up processes.

**Limits of this test.** Reads go through the current leader. The test checks follower progress, which alone cannot prove synchronization on two physical disks. Use the delayed flush described in the [test plan](../../docs/testing.md) to verify that condition.

## Server contract

The runner switches each process to its own node directory and invokes the binary with `serve --config node.yaml`. Only node 1 gets `--bootstrap` during initial setup. Nodes 2 and 3 start first and wait for shared initialization. Restarts must reuse identity, membership and log files.

`node.yaml` contains a shared `cluster.cluster_id`, numeric `cluster.node_id` from 1 to 3, four listener addresses and `cluster.voters` as an ordered list of Raft addresses for nodes 1, 2 and 3. `storage.data_dir` is relative to the node directory. The `local-test` profile exposes database `lab` and PostgreSQL user `lab` without TLS or a password on loopback only. A server must never bind this mode to external network interfaces.

The management port on each node returns HTTP 200 and JSON for `GET /cluster/status`. Here is a sample from node 2 after the first election with example progress values and cluster ID.

```json
{
  "cluster_id": "lab-example",
  "node_id": 2,
  "leader_id": 1,
  "term": 1,
  "voters": [1, 2, 3],
  "commit_index": 12,
  "applied_index": 12,
  "ready": true
}
```

`ready` means the node has recovered and participates in the cluster. The ID must match the generated configuration exactly. During an election the status endpoint may temporarily return HTTP 503. The runner allows about 30 seconds per election, one second per management request and 60 seconds per client phase. These are test timeouts, with no production availability commitment.

## Diagnostics and structure

| File | Purpose |
|---|---|
| [plan.rs](src/plan.rs) | Create labs, compare configurations and detect port conflicts |
| [cluster.rs](src/cluster.rs) | Manage processes and locks, check status and await rejoin |
| [cases.rs](src/cases.rs) | PostgreSQL and HTTP clients with exact result assertions |
| [main.rs](src/main.rs) | Commands, phases, timeouts and error handling |
| [fixtures](fixtures/) | Small reproducible inputs |

If a node exits unexpectedly, the error shows the last 40 lines of its `server.log`. Start diagnosis there. After incomplete first startup with empty data directories, the next startup stops as a precaution. Choose a new directory for a fresh test. The first-start marker must never trigger automatic reinitialization of an old cluster.
