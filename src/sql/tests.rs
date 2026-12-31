use super::{
    ddl,
    session::{Backend, Session},
    syntax,
};
use crate::{
    engine::{Applied, Command, State},
    error::Result,
    ingest,
    value::{Kind, Value},
};
use parking_lot::Mutex;
use std::sync::Arc;
struct Local(Mutex<State>);
#[path = "graph_tests.rs"]
mod graph;
#[async_trait::async_trait]
impl Backend for Local {
    async fn read(&self) -> Result<Arc<State>> {
        Ok(Arc::new(self.0.lock().clone()))
    }
    async fn commit(&self, command: Command) -> Result<Applied> {
        let mut s = self.0.lock();
        let index = s.index + 1;
        s.apply(&command, index)
    }
    async fn numbers(&self, db: &str, table: &str, column: usize, count: i64) -> Result<i64> {
        let end = super::session::reserve(self, db, table, column, 7, count).await?;
        Ok(end - count + 1)
    }
}
#[path = "broker_tests.rs"]
mod broker;
fn setup() -> (Local, Session, Session) {
    (
        Local(Mutex::new(State::initial("lab"))),
        Session::new("lab", "test"),
        Session::new("lab", "observer"),
    )
}
fn examples() -> Vec<&'static str> {
    include_str!("../../docs/json-sql.md")
        .split("\u{60}\u{60}\u{60}sql\n")
        .skip(1)
        .map(|p| p.split("\u{60}\u{60}\u{60}").next().unwrap())
        .collect()
}
#[tokio::test]
async fn nonbreaking_spaces_in_sql() {
    let (b, mut session, _) = setup();
    let sql = "WITH sample AS (\n\u{00a0}SELECT 1 AS n\n)\nSELECT n FROM sample;";
    let out = session.simple(&b, sql).await.unwrap();
    assert_eq!(out.fields[0].name, "n");
    assert_eq!(out.rows, [[Value::Int(1)]]);

    let out = session.simple(&b, "SELECT\u{00a0}1").await.unwrap();
    assert_eq!(out.rows, [[Value::Int(1)]]);

    let sql = "SELECT\u{00a0}'a\u{00a0}b'\u{00a0}AS\u{00a0}\"x\u{00a0}y\"";
    let out = session.simple(&b, sql).await.unwrap();
    assert_eq!(out.fields[0].name, "x\u{00a0}y");
    assert_eq!(out.rows, [[Value::Text("a\u{00a0}b".into())]]);
}

#[tokio::test]
async fn json_manual() {
    let (b, mut a, mut observer) = setup();
    let sql = examples();
    for s in syntax::parse(sql[0]).unwrap() {
        a.execute(&b, &s, &[]).await.unwrap();
    }
    let out = a.simple(&b, sql[1]).await.unwrap();
    assert_eq!(out.rows.len(), 2);
    assert_eq!(out.rows[0][3], Value::Null);
    assert_eq!(out.rows[1][3], Value::Text("A4".into()));
    assert_eq!(out.rows[1][4], Value::Float(22.));
    let out = a.simple(&b, sql[2]).await.unwrap();
    assert_eq!(
        out.rows.iter().map(|r| r[2].clone()).collect::<Vec<_>>(),
        [Value::Float(21.), Value::Float(30.), Value::Float(24.)]
    );
    let statement = syntax::one(sql[3]).unwrap();
    let (kinds, fields) = a.describe(&b, &statement, &[]).await.unwrap();
    assert_eq!(kinds, [Kind::Text, Kind::Jsonb]);
    assert_eq!(fields[0].kind, Kind::Time);
    let params = [
        (Kind::Text, Value::Text("M7".into())),
        (
            Kind::Jsonb,
            Kind::Jsonb.parse(r#"{"state":"run"}"#).unwrap(),
        ),
    ];
    assert_eq!(
        a.execute(&b, &statement, &params).await.unwrap().rows.len(),
        2
    );
    let alarms = a.simple(&b, sql[4]).await.unwrap();
    assert_eq!(
        alarms.rows,
        vec![vec![
            Value::Text("M7".into()),
            Value::Text("A4".into()),
            Value::Int(1)
        ]]
    );
    a.simple(&b, "BEGIN").await.unwrap();
    let updated = a.simple(&b, sql[5]).await.unwrap();
    assert_eq!(updated.rows[0][0], Value::Float(26.));
    let select =
        "SELECT temp_c FROM telemetry WHERE machine='M7' ORDER BY recorded_at DESC LIMIT 1";
    assert_eq!(
        observer.simple(&b, select).await.unwrap().rows[0][0],
        Value::Float(24.)
    );
    assert_eq!(
        a.simple(&b, select).await.unwrap().rows[0][0],
        Value::Float(26.)
    );
    a.simple(&b, "ROLLBACK").await.unwrap();
    assert_eq!(
        a.simple(&b, select).await.unwrap().rows[0][0],
        Value::Float(24.)
    );
}
#[tokio::test]
async fn count_tracks_visible_keys() {
    let (b, mut a, mut observer) = setup();
    let count = "SELECT COUNT(*) AS n FROM things t";
    a.simple(&b, "CREATE TABLE things (id INT PRIMARY KEY, label TEXT)")
        .await
        .unwrap();
    assert_eq!(a.simple(&b, count).await.unwrap().rows[0], [Value::Int(0)]);
    a.simple(&b, "INSERT INTO things VALUES (1,'one'),(2,NULL)")
        .await
        .unwrap();
    a.simple(&b, "BEGIN").await.unwrap();
    a.simple(&b, "INSERT INTO things VALUES (3,'three')")
        .await
        .unwrap();
    assert_eq!(a.simple(&b, count).await.unwrap().rows[0], [Value::Int(3)]);
    assert_eq!(
        observer.simple(&b, count).await.unwrap().rows[0],
        [Value::Int(2)]
    );
    a.simple(&b, "ROLLBACK").await.unwrap();
    assert_eq!(a.simple(&b, count).await.unwrap().rows[0], [Value::Int(2)]);
    for sql in [
        "SELECT count(label) FROM things",
        "SELECT count(*) FROM things WHERE id=2",
        "SELECT count(*) FROM (SELECT * FROM things LIMIT 1) t",
        "SELECT count(*) FILTER (WHERE id=1) FROM things",
    ] {
        assert_eq!(
            a.simple(&b, sql).await.unwrap().rows[0],
            [Value::Int(1)],
            "{sql}"
        );
    }
    a.simple(&b, "BEGIN").await.unwrap();
    observer
        .simple(&b, "DELETE FROM things WHERE id=1")
        .await
        .unwrap();
    assert_eq!(a.simple(&b, count).await.unwrap().rows[0], [Value::Int(2)]);
    a.simple(&b, "ROLLBACK").await.unwrap();
    assert_eq!(a.simple(&b, count).await.unwrap().rows[0], [Value::Int(1)]);
}
#[tokio::test]
async fn conflicting_delete_and_pinned_snapshot() {
    let (b, mut a, mut c) = setup();
    let d = tempfile::tempdir().unwrap();
    for sql in [
        "CREATE TABLE places (id TEXT PRIMARY KEY, site TEXT)",
        "INSERT INTO places VALUES ('x','A')",
        "CREATE TABLE other (id TEXT PRIMARY KEY)",
        "BEGIN",
        "INSERT INTO other VALUES ('y')",
    ] {
        a.simple(&b, sql).await.unwrap();
    }
    c.simple(&b, "DELETE FROM places WHERE id='x'")
        .await
        .unwrap();
    let (persisted, image) = b.0.lock().checkpoint(d.path(), true).unwrap();
    let restored = image.load(d.path()).unwrap();
    assert_eq!(
        persisted.fingerprint().unwrap(),
        restored.fingerprint().unwrap()
    );
    *b.0.lock() = restored;
    assert_eq!(
        a.simple(&b, "SELECT * FROM places")
            .await
            .unwrap()
            .rows
            .len(),
        1
    );
    a.simple(&b, "UPDATE places SET site='B' WHERE id='x'")
        .await
        .unwrap();
    assert_eq!(a.simple(&b, "COMMIT").await.unwrap_err().code, "40001");
    assert_eq!(
        c.simple(&b, "SELECT * FROM other")
            .await
            .unwrap()
            .rows
            .len(),
        0
    );
    assert_eq!(
        c.simple(&b, "SELECT * FROM places")
            .await
            .unwrap()
            .rows
            .len(),
        0
    );
}
#[tokio::test]
async fn drop_database() {
    let (b, mut a, _) = setup();
    a.simple(&b, "CREATE DATABASE plant").await.unwrap();
    let mut p = Session::new("plant", "test");
    p.simple(&b, "CREATE TABLE items (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let stale = b.read().await.unwrap();
    p.simple(&b, "CREATE TABLE more (id INT PRIMARY KEY)")
        .await
        .unwrap();
    // A table created since the snapshot must not disappear unnoticed.
    let cmd = ddl::drop_database(&stale, "plant").unwrap();
    assert_eq!(b.commit(cmd).await.unwrap_err().code, "40001");
    p.simple(&b, "BEGIN").await.unwrap();
    p.simple(&b, "INSERT INTO items VALUES (1)").await.unwrap();
    for (sql, code) in [
        ("DROP DATABASE lab", "55006"),
        ("DROP DATABASE missing", "3D000"),
        ("DROP DATABASE plant CASCADE", "0A000"),
    ] {
        assert_eq!(a.simple(&b, sql).await.unwrap_err().code, code, "{sql}");
    }
    a.simple(&b, "BEGIN").await.unwrap();
    let err = a.simple(&b, "DROP DATABASE plant").await.unwrap_err();
    assert_eq!(err.code, "25001");
    a.simple(&b, "ROLLBACK").await.unwrap();
    a.grants = vec!["lab".into()];
    for sql in ["DROP DATABASE plant", "DROP DATABASE IF EXISTS plant"] {
        assert_eq!(a.simple(&b, sql).await.unwrap_err().code, "42501");
    }
    a.grants.push("plant".into());
    a.drop_objects = false;
    let err = a.simple(&b, "DROP DATABASE plant").await.unwrap_err();
    assert_eq!(err.code, "42501");
    a.drop_objects = true;
    a.simple(&b, "DROP DATABASE plant").await.unwrap();
    a.simple(&b, "DROP DATABASE IF EXISTS plant").await.unwrap();
    assert_eq!(p.simple(&b, "COMMIT").await.unwrap_err().code, "3D000");
    // A new database with the same name starts empty.
    a.simple(&b, "CREATE DATABASE plant").await.unwrap();
    let err = p.simple(&b, "SELECT * FROM items").await.unwrap_err();
    assert_eq!(err.code, "42P01");
}

#[tokio::test]
async fn insert_and_join() {
    let (b, mut a, mut c) = setup();
    a.simple(
        &b,
        "CREATE TABLE machines (machine TEXT PRIMARY KEY, site TEXT NOT NULL)",
    )
    .await
    .unwrap();
    let q = syntax::one("INSERT INTO machines (machine,site) VALUES ($1,$2)").unwrap();
    let params = [
        (Kind::Text, Value::Text("M7".into())),
        (Kind::Text, Value::Text("A".into())),
    ];
    a.execute(&b, &q, &params).await.unwrap();
    a.simple(&b, "BEGIN").await.unwrap();
    a.simple(&b, "INSERT INTO machines VALUES ('M8','B')")
        .await
        .unwrap();
    assert_eq!(
        c.simple(&b, "SELECT count(*) FROM machines")
            .await
            .unwrap()
            .rows[0][0],
        Value::Int(1)
    );
    a.simple(&b, "COMMIT").await.unwrap();
    assert_eq!(a.execute(&b, &q, &params).await.unwrap_err().code, "23505");
    let cmd = ingest::prepare(
        &b.0.lock(),
        "lab",
        include_str!("../../tests/cluster/fixtures/readings.lp"),
        "s",
        0,
    )
    .unwrap();
    b.commit(cmd).await.unwrap();
    let report = a
        .simple(&b, include_str!("../../tests/cluster/fixtures/report.sql"))
        .await
        .unwrap();
    assert_eq!(
        report.rows[0][2..],
        [Value::Int(3), Value::Float(22.), Value::Int(3)]
    );
    a.simple(&b, "BEGIN").await.unwrap();
    assert_eq!(
        a.simple(
            &b,
            "INSERT INTO readings (time, machine, temperature) VALUES ('2025-01-01','M9',2.0)"
        )
        .await
        .unwrap_err()
        .code,
        "25001"
    );
    assert_eq!(a.simple(&b, "SELECT 1").await.unwrap_err().code, "25P02");
    a.simple(&b, "ROLLBACK").await.unwrap();
}
#[tokio::test]
async fn segment_inventory() {
    let (b, mut session, _) = setup();
    let dir = tempfile::tempdir().unwrap();
    let mut state = State::initial("lab");
    let cmd =
        ingest::prepare(&state, "lab", "sensor value=2 10\nsensor value=1 5", "s", 0).unwrap();
    state.apply(&cmd, 1).unwrap();
    let (persisted, _) = state.checkpoint(dir.path(), false).unwrap();
    *b.0.lock() = persisted;
    let query = "SELECT table_name, file_name, row_count, size_bytes, min_time, max_time
                 FROM monsterdb.segments WHERE database_name = 'lab'";
    let inventory = session.simple(&b, query).await.unwrap();
    let state = b.0.lock();
    let file = state
        .table("lab", "sensor")
        .unwrap()
        .files()
        .next()
        .unwrap();
    assert_eq!(
        inventory.rows,
        vec![vec![
            Value::Text("sensor".into()),
            Value::Text(format!("{}.parquet", file.meta.hash)),
            Value::Int(2),
            Value::Int(file.meta.size as i64),
            Value::Time(5_000_000_000),
            Value::Time(10_000_000_000),
        ]]
    );
}

#[tokio::test]
async fn projection_after_parquet() {
    let (b, mut a, _) = setup();
    let dir = tempfile::tempdir().unwrap();
    a.simple(
        &b,
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, raw JSON NOT NULL)",
    )
    .await
    .unwrap();
    a.simple(
        &b,
        r#"INSERT INTO docs VALUES (1,' { "v":1, "v": 9007199254740993 } ')"#,
    )
    .await
    .unwrap();
    let (persisted, _) = b.0.lock().checkpoint(dir.path(), false).unwrap();
    *b.0.lock() = persisted;
    a.simple(&b,"ALTER TABLE docs ADD COLUMN n BIGINT GENERATED ALWAYS AS (JSON_VALUE(raw,'$.v' RETURNING BIGINT ERROR ON EMPTY ERROR ON ERROR)) STORED").await.unwrap();
    let out = a.simple(&b, "SELECT raw, n FROM docs").await.unwrap();
    assert_eq!(
        out.rows[0],
        [
            Value::Json(r#" { "v":1, "v": 9007199254740993 } "#.into()),
            Value::Int(9007199254740993)
        ]
    );
    assert!(
        a.simple(&b, "INSERT INTO docs (id,raw) VALUES (2,'{}')")
            .await
            .is_err()
    );
    assert!(a.simple(&b, "UPDATE docs SET n=10").await.is_err());
}
