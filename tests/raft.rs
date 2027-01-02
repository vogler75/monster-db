//! Independent, in-process cluster with real TCP, disk log, elections and snapshots.
//! The separate cluster runner also kills entire server processes.
use monsterdb::{
    config::{Config, Peer},
    engine::State,
    ingest,
    replication::{cluster::Replica, rpc},
    sql::session::{Backend, Session},
    value::Value,
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};

async fn write(n: &Replica, body: &str) {
    let state = n.read().await.unwrap();
    let cmd = ingest::prepare(&state, "lab", body, "s", 0).unwrap();
    n.commit(cmd).await.unwrap();
}
async fn leader(nodes: &[Replica]) -> usize {
    timeout(Duration::from_secs(12), async {
        loop {
            for (i, n) in nodes.iter().enumerate() {
                if n.status().leader_id == Some(n.config.node_id)
                    && n.status().ready
                    && n.barrier().await.is_ok()
                {
                    return i;
                }
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .unwrap()
}
async fn same(nodes: &[Replica]) -> Arc<State> {
    let id = leader(nodes).await;
    let s = nodes[id].read().await.unwrap();
    for node in nodes {
        let st = node.read().await.unwrap();
        assert_eq!(s.fingerprint().unwrap(), st.fingerprint().unwrap());
    }
    s
}
/// Three nodes with their own directories below `dir`.
async fn cluster(dir: &Path) -> (Vec<Replica>, Vec<JoinHandle<()>>) {
    limited(dir, [1 << 30; 3]).await
}
/// The same with the memory for the key index of each node.
async fn limited(dir: &Path, limits: [u64; 3]) -> (Vec<Replica>, Vec<JoinHandle<()>>) {
    let mut listeners = vec![];
    let mut peers = BTreeMap::new();
    for id in 1..=3 {
        let mut sockets = vec![];
        for _ in 0..4 {
            sockets.push(TcpListener::bind("127.0.0.1:0").await.unwrap())
        }
        let peer = Peer {
            raft: sockets[0].local_addr().unwrap(),
            http: sockets[1].local_addr().unwrap(),
            admin: sockets[2].local_addr().unwrap(),
            postgres: sockets[3].local_addr().unwrap(),
        };
        peers.insert(id, peer);
        listeners.push(sockets);
    }
    let mut nodes = vec![];
    let mut tasks = vec![];
    for (pos, mut listeners) in listeners.into_iter().enumerate() {
        let id = pos as u64 + 1;
        let p = &peers[&id];
        let cfg = Config {
            mcp: None,
            query_log: Default::default(),
            pair_timeout: None,
            pair_two_copies: false,
            active_active: None,
            election: Default::default(),
            graphql: Default::default(),
            cluster_id: "internal-test".into(),
            node_id: id,
            http: p.http,
            postgres: p.postgres,
            raft: p.raft,
            admin: p.admin,
            voters: peers.values().map(|p| p.raft).collect(),
            peers: peers.clone(),
            data_dir: dir.join(id.to_string()),
            export_dir: None,
            external_dir: None,
            database: "lab".into(),
            profile: "local-test".into(),
            anonymous_read_access: None,
            anonymous_write_access: None,
            password_access: None,
            min_password_length: 32,
            bind_address: None,
            advertise_address: None,
            tls: None,
            accounts: vec![],
            checkpoint_interval: 8,
            retained_logs: 1,
            checkpoint_seconds: 30,
            snapshot_bytes_per_second: 32 << 20,
            table_memory_bytes: 0,
            scrub_seconds: 86_400,
            startup_verification: Default::default(),
            index_memory_bytes: limits[pos],
            test_controls: false,
        };
        let client = monsterdb::tls::Channels::new(&cfg).unwrap().client;
        let n = Replica::new(Arc::new(cfg), client, id == 1, &Default::default())
            .await
            .unwrap();
        let routes = rpc::router(n.clone());
        let addr = listeners.remove(0);
        tasks.push(tokio::spawn(async move {
            axum::serve(addr, routes).await.unwrap()
        }));
        nodes.push(n);
    }
    (nodes, tasks)
}
async fn stop(nodes: Vec<Replica>, tasks: Vec<JoinHandle<()>>) {
    for n in nodes {
        n.raft.shutdown().await.unwrap()
    }
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}
async fn caught_up(node: &Replica, leader: &Replica) {
    timeout(Duration::from_secs(20), async {
        while node.store.state.load().index < leader.store.state.load().index {
            sleep(Duration::from_millis(100)).await
        }
    })
    .await
    .unwrap();
}
/// Files of the measurement `m`, in order.
fn files(node: &Replica) -> Vec<String> {
    let state = node.store.state.load();
    let table = state.table("lab", "m").unwrap();
    table.files().map(|b| b.meta.hash.clone()).collect()
}
/// Let the files of one node look two hours old. Reading them picks up the
/// changed time, as the integrity check does. A checkpoint may still be deleting
/// replaced files, so skip those. The loaded state protects its own files.
fn age(node: &Replica) {
    let time = SystemTime::now() - Duration::from_secs(7200);
    let state = node.store.state.load_full();
    for block in state.files() {
        let file = std::fs::File::options()
            .write(true)
            .open(&block.path)
            .unwrap();
        file.set_modified(time).unwrap();
    }
    state.fingerprint().unwrap();
}
/// Run the background merge of an idle node until `m` has a single file.
async fn merge(node: &Replica) {
    age(node);
    let task = tokio::spawn(monsterdb::slices::merge(node.clone()));
    timeout(Duration::from_secs(20), async {
        while files(node).len() != 1 {
            sleep(Duration::from_millis(50)).await
        }
    })
    .await
    .unwrap();
    task.abort();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn replicas_merge_finished_days_independently() {
    let dir = tempfile::tempdir().unwrap();
    let (nodes, tasks) = cluster(dir.path()).await;
    let l = leader(&nodes).await;
    let follower = (l + 1) % 3;
    let lagging = (l + 2) % 3;
    for i in 1..=3 {
        write(&nodes[l], &format!("m,k=a v={i}i {i}\nm,k=b v={i}i 1")).await;
        same(&nodes).await;
        for n in &nodes {
            n.checkpoint(false).await.unwrap();
        }
    }
    for n in &nodes {
        assert_eq!(files(n).len(), 3);
    }

    // Only the leader merges. The logical contents stay equal.
    merge(&nodes[l]).await;
    same(&nodes).await;
    assert_eq!(files(&nodes[l]).len(), 1);
    assert_eq!(files(&nodes[follower]).len(), 3);

    // Late data reaches the merged day while a node with the old files is away.
    // It then has to install the leader's files.
    nodes[lagging].net.isolated.store(true, Ordering::Release);
    let old = files(&nodes[lagging]);
    for i in 4..=20 {
        write(&nodes[l], &format!("m,k=a v={i}i {i}\nm,k=b v={i}i 1")).await;
    }
    let target = nodes[l].checkpoint(false).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while nodes[l]
            .metrics()
            .purged
            .is_none_or(|id| id.index + 4 < target)
        {
            sleep(Duration::from_millis(40)).await
        }
    })
    .await
    .unwrap();
    nodes[lagging].net.isolated.store(false, Ordering::Release);
    caught_up(&nodes[lagging], &nodes[l]).await;
    let state = same(&nodes).await;
    assert_eq!(state.table("lab", "m").unwrap().rows, 21);
    assert!(files(&nodes[lagging]).iter().all(|f| !old.contains(f)));

    // The other nodes merge later. A new leader continues with its own files.
    // Automatic checkpoints vary the number of files, so first make sure that
    // each node has several and no pending rows.
    for i in [follower, lagging] {
        loop {
            write(&nodes[l], "m,k=b v=21i 1").await;
            same(&nodes).await;
            nodes[i].checkpoint(false).await.unwrap();
            if files(&nodes[i]).len() > 1 {
                break;
            }
        }
    }
    for i in [follower, lagging] {
        nodes[i].checkpoint(false).await.unwrap();
        merge(&nodes[i]).await;
    }
    same(&nodes).await;
    nodes[l].net.isolated.store(true, Ordering::Release);
    let new = leader(&nodes).await;
    assert_ne!(new, l);
    write(&nodes[new], "m,k=b v=99i 1").await;
    nodes[l].net.isolated.store(false, Ordering::Release);
    caught_up(&nodes[l], &nodes[new]).await;
    let state = same(&nodes).await;
    assert_eq!(state.table("lab", "m").unwrap().rows, 21);
    stop(nodes, tasks).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn quorum_snapshot_catchup_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let (nodes, tasks) = cluster(dir.path()).await;
    let l = leader(&nodes).await;
    let follower = (l + 1) % 3;
    let lagging = (l + 2) % 3;
    sleep(Duration::from_millis(400)).await;
    let mut session = Session::new("lab", "test");
    session
        .simple(
            &nodes[follower],
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, payload JSONB)",
        )
        .await
        .unwrap();
    session
        .simple(
            &nodes[l],
            r#"INSERT INTO docs VALUES (1,'{"value":9007199254740993}')"#,
        )
        .await
        .unwrap();
    write(&nodes[l], include_str!("cluster/fixtures/readings.lp")).await;
    same(&nodes).await;
    nodes[lagging].net.isolated.store(true, Ordering::Release);
    assert!(nodes[lagging].read().await.is_err());
    for i in 1..=16 {
        write(&nodes[l], &format!("m,k=a v={i}i {i}")).await;
    }
    nodes[l].checkpoint(true).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while nodes[l].metrics().purged.is_none_or(|id| id.index < 10) {
            sleep(Duration::from_millis(40)).await
        }
    })
    .await
    .unwrap();
    nodes[lagging].net.isolated.store(false, Ordering::Release);
    caught_up(&nodes[lagging], &nodes[l]).await;
    assert!(nodes[lagging].status().checkpoint_index > 0);
    let st = same(&nodes).await;
    assert_eq!(st.table("lab", "m").unwrap().rows, 16);
    nodes[l].net.isolated.store(true, Ordering::Release);
    assert!(nodes[l].barrier().await.is_err());
    let new = leader(&nodes).await;
    assert_ne!(new, l);
    let out = session
        .simple(&nodes[new], "SELECT payload->>'value' FROM docs")
        .await
        .unwrap();
    assert_eq!(out.rows[0][0], Value::Text("9007199254740993".into()));
    nodes[l].net.isolated.store(false, Ordering::Release);
    sleep(Duration::from_secs(1)).await;
    same(&nodes).await;
    stop(nodes, tasks).await;
}

/// Nodes with different limits keep different rows in memory. They must agree
/// on every commit, comparison and snapshot anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn replicas_with_different_index_limits_stay_equal() {
    let dir = tempfile::tempdir().unwrap();
    let (nodes, tasks) = limited(dir.path(), [2 << 20, 1 << 20, 1 << 30]).await;
    let jobs = nodes
        .iter()
        .flat_map(|n| {
            [
                tokio::spawn(monsterdb::slices::keep_limit(n.clone())),
                tokio::spawn(monsterdb::slices::merge(n.clone())),
            ]
        })
        .collect::<Vec<_>>();
    let l = leader(&nodes).await;
    let lagging = (l + 1) % 3;
    let batch = |round: i64| {
        let mut lines = String::new();
        for i in 0..200 {
            lines += &format!("m,k=k{} v={i}i {}\n", i % 7, round * 400 + i);
        }
        // A correction and a new late point far behind.
        lines += &format!("m,k=k1 v=-1i {}\nm,k=late v=1i {round}\n", round * 200 + 1);
        lines
    };
    for round in 0..60 {
        write(&nodes[l], &batch(round)).await;
    }
    same(&nodes).await;
    // Each node removes other parts of its index and its slices.
    let mut session = Session::new("lab", "test");
    let mut purge = async |seconds: i64, points: u64| {
        let sql = format!("DELETE FROM m WHERE time < to_timestamp({seconds})");
        let before = nodes[l]
            .read()
            .await
            .unwrap()
            .table("lab", "m")
            .unwrap()
            .rows;
        let out = session.simple(&nodes[(l + 2) % 3], &sql).await.unwrap();
        let left = nodes[l]
            .read()
            .await
            .unwrap()
            .table("lab", "m")
            .unwrap()
            .rows;
        assert_eq!(out.tag, format!("DELETE {}", before - left));
        assert!(before - left >= points, "{}", out.tag);
    };
    purge(10 * 400 + 50, 2_000).await;
    same(&nodes).await;
    nodes[lagging].net.isolated.store(true, Ordering::Release);
    purge(20 * 400 + 50, 1_900).await;
    for round in 60..90 {
        write(&nodes[l], &batch(round)).await;
    }
    nodes[l].checkpoint(false).await.unwrap();
    timeout(Duration::from_secs(10), async {
        let height = nodes[lagging].store.state.load().index;
        while nodes[l]
            .metrics()
            .purged
            .is_none_or(|id| id.index <= height)
        {
            sleep(Duration::from_millis(40)).await
        }
    })
    .await
    .unwrap();
    nodes[lagging].net.isolated.store(false, Ordering::Release);
    caught_up(&nodes[lagging], &nodes[l]).await;
    assert!(nodes[lagging].store.installed.load(Ordering::Acquire) > 0);
    write(&nodes[l], &batch(90)).await;
    purge(30 * 400 + 50, 1_900).await;
    same(&nodes).await;
    // The limit holds soon after the last write.
    timeout(Duration::from_secs(20), async {
        for (node, limit) in nodes.iter().zip([2 << 20, 1 << 20]) {
            while node.store.state.load().index_size() > limit / 4 * 3 {
                sleep(Duration::from_millis(50)).await
            }
        }
    })
    .await
    .unwrap();
    let slices = |i: usize| nodes[i].store.state.load().slice_totals().0;
    assert!(slices(0) > 0 && slices(1) > 0);
    same(&nodes).await;
    for job in jobs {
        assert!(!job.is_finished());
        job.abort();
    }
    stop(nodes, tasks).await;
}

/// An MQTT broker with several nodes uses one database. Its queue relies on
/// increasing numbers, whichever node takes a message and after a failover.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn broker_statements_on_several_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let (nodes, tasks) = cluster(dir.path()).await;
    let l = leader(&nodes).await;
    let others = [(l + 1) % 3, (l + 2) % 3];
    let mut a = Session::new("lab", "test");
    let mut b = Session::new("lab", "test");
    for sql in [
        "CREATE TABLE users (name TEXT PRIMARY KEY)",
        "CREATE TABLE rules (id SERIAL PRIMARY KEY, name TEXT REFERENCES users(name) ON DELETE CASCADE)",
        "CREATE TABLE queue (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, client TEXT NOT NULL, vt TIMESTAMPTZ DEFAULT now())",
        "CREATE INDEX queue_fetch ON queue (client, vt)",
        "INSERT INTO users VALUES ('u')",
        "INSERT INTO rules (name) VALUES ('u'), ('u')",
        "CREATE TABLE hits (id INT PRIMARY KEY, n INT)",
        "INSERT INTO hits VALUES (1, 0)",
    ] {
        a.simple(&nodes[others[0]], sql).await.unwrap();
    }
    let number = |out: &monsterdb::value::Output| match out.rows[0][0] {
        Value::Int(n) => n,
        _ => panic!("expected a number"),
    };
    let insert = "INSERT INTO queue (client) VALUES ('c') RETURNING id";
    let mut last = 0;
    for i in 0..10 {
        let (s, n) = if i % 2 == 0 {
            (&mut a, others[0])
        } else {
            (&mut b, others[1])
        };
        let id = number(&s.simple(&nodes[n], insert).await.unwrap());
        assert!(id > last, "{id} after {last}");
        last = id;
    }
    // Both nodes count at the same time and lose nothing.
    let count = async |s: &mut Session, n: usize| {
        for _ in 0..20 {
            let sql = "UPDATE hits SET n = n + 1 WHERE id = 1";
            while let Err(e) = s.simple(&nodes[n], sql).await {
                assert_eq!(e.code, "40001");
            }
        }
    };
    tokio::join!(count(&mut a, others[0]), count(&mut b, others[1]));
    let out = a.simple(&nodes[l], "SELECT n FROM hits").await.unwrap();
    assert_eq!(number(&out), 40);
    same(&nodes).await;
    nodes[l].net.isolated.store(true, Ordering::Release);
    let new = leader(&nodes).await;
    assert_ne!(new, l);
    let left = others.into_iter().find(|n| *n != new).unwrap();
    for n in [new, left, new, left] {
        let id = number(&a.simple(&nodes[n], insert).await.unwrap());
        assert!(id > last, "{id} after {last}");
        last = id;
    }
    a.simple(&nodes[left], "DELETE FROM users WHERE name = 'u'")
        .await
        .unwrap();
    a.simple(
        &nodes[left],
        "DELETE FROM queue WHERE client = 'c' AND id < 5",
    )
    .await
    .unwrap();
    nodes[l].net.isolated.store(false, Ordering::Release);
    caught_up(&nodes[l], &nodes[new]).await;
    let state = same(&nodes).await;
    assert_eq!(state.table("lab", "rules").unwrap().rows, 0);
    assert_eq!(state.table("lab", "queue").unwrap().rows, 10);
    stop(nodes, tasks).await;
}
