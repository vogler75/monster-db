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
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    net::TcpListener,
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
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn quorum_snapshot_catchup_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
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
            graphql: Default::default(),
            cluster_id: "internal-test".into(),
            node_id: id,
            http: p.http,
            postgres: p.postgres,
            raft: p.raft,
            admin: p.admin,
            voters: peers.values().map(|p| p.raft).collect(),
            peers: peers.clone(),
            data_dir: dir.path().join(id.to_string()),
            export_dir: None,
            database: "lab".into(),
            profile: "local-test".into(),
            anonymous_read_access: None,
            anonymous_write_access: None,
            bind_address: None,
            advertise_address: None,
            tls: None,
            accounts: vec![],
            checkpoint_interval: 8,
            retained_logs: 1,
            checkpoint_seconds: 30,
            snapshot_bytes_per_second: 32 << 20,
            scrub_seconds: 86_400,
            test_controls: false,
        };
        let client = monsterdb::tls::Channels::new(&cfg).unwrap().client;
        let n = Replica::new(Arc::new(cfg), client, id == 1).await.unwrap();
        let routes = rpc::router(n.clone());
        let addr = listeners.remove(0);
        tasks.push(tokio::spawn(async move {
            axum::serve(addr, routes).await.unwrap()
        }));
        nodes.push(n);
    }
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
    timeout(Duration::from_secs(20), async {
        while nodes[lagging].store.state.load().index < nodes[l].store.state.load().index {
            sleep(Duration::from_millis(100)).await
        }
    })
    .await
    .unwrap();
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
    for n in nodes {
        n.raft.shutdown().await.unwrap()
    }
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}
