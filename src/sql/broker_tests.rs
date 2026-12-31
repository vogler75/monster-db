//! Tables and statements of an MQTT broker that expects PostgreSQL.
use super::*;

async fn run(b: &Local, s: &mut Session, sql: &str) -> crate::value::Output {
    try_run(b, s, sql)
        .await
        .unwrap_or_else(|e| panic!("{e:?}: {sql}"))
}
async fn try_run(b: &Local, s: &mut Session, sql: &str) -> Result<crate::value::Output> {
    let mut out = Default::default();
    for stmt in syntax::parse(sql)? {
        out = s.execute(b, &stmt, &[]).await?;
    }
    Ok(out)
}
async fn code(b: &Local, s: &mut Session, sql: &str) -> String {
    match try_run(b, s, sql).await {
        Err(e) => e.code.to_string(),
        Ok(out) => panic!("expected an error from {sql}, got {out:?}"),
    }
}
fn text(out: &crate::value::Output) -> Vec<Vec<String>> {
    out.rows
        .iter()
        .map(|r| r.iter().map(ToString::to_string).collect())
        .collect()
}
const TABLES: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (client_id VARCHAR(65535) PRIMARY KEY, node_id VARCHAR(65535),
  clean_session BOOLEAN, connected BOOLEAN, update_time TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
  information JSONB, last_will_message BYTEA, last_will_qos INT);
CREATE TABLE IF NOT EXISTS subscriptions (client_id VARCHAR(65535), topic TEXT[], qos INT, wildcard BOOLEAN,
  PRIMARY KEY (client_id, topic));
CREATE INDEX IF NOT EXISTS subscriptions_wildcard_idx ON subscriptions (wildcard) WHERE wildcard = TRUE;
CREATE TABLE IF NOT EXISTS queue (msg_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, message_uuid VARCHAR(36) NOT NULL,
  client_id VARCHAR(65535) NOT NULL, payload BYTEA, vt TIMESTAMPTZ NOT NULL DEFAULT now(), read_ct INT NOT NULL DEFAULT 0,
  creation_time BIGINT, message_expiry_interval BIGINT);
CREATE INDEX IF NOT EXISTS queue_fetch_idx ON queue (client_id, vt ASC);
CREATE INDEX IF NOT EXISTS "queue_uuid_idx" ON queue USING btree (client_id, message_uuid);
CREATE TABLE IF NOT EXISTS users (username VARCHAR(255) PRIMARY KEY, enabled BOOLEAN DEFAULT TRUE, created_at TIMESTAMP DEFAULT NOW());
CREATE TABLE IF NOT EXISTS acl (id SERIAL PRIMARY KEY, username VARCHAR(255) REFERENCES users(username) ON DELETE CASCADE,
  topic VARCHAR(1024) NOT NULL, priority INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS deviceconfigs (name VARCHAR(255) PRIMARY KEY, type VARCHAR(20) NOT NULL DEFAULT 'OPCUA', config JSONB NOT NULL,
  CONSTRAINT deviceconfigs_name_format CHECK (name ~ '^[a-zA-Z0-9_-]+$'));
CREATE TABLE IF NOT EXISTS metrics ("timestamp" TIMESTAMPTZ NOT NULL, metric_type VARCHAR(30) NOT NULL, identifier VARCHAR(255) NOT NULL,
  metrics JSONB NOT NULL, CONSTRAINT metrics_pkey PRIMARY KEY ("timestamp", metric_type, identifier));
"#;

#[tokio::test]
async fn tables_in_transactions() {
    let (b, mut a, mut c) = setup();
    run(&b, &mut a, "BEGIN").await;
    run(&b, &mut a, TABLES).await;
    assert!(!a.notices.is_empty());
    // Everything exists already, also after changing rows.
    run(&b, &mut a, "INSERT INTO users (username) VALUES ('x')").await;
    run(&b, &mut a, TABLES).await;
    assert_eq!(
        code(&b, &mut a, "CREATE TABLE late (id INT PRIMARY KEY)").await,
        "25001"
    );
    run(&b, &mut a, "ROLLBACK").await;
    assert_eq!(
        text(&run(&b, &mut c, "SELECT count(*) FROM users").await),
        [["0"]]
    );
    run(
        &b,
        &mut a,
        "ALTER TABLE deviceconfigs DROP CONSTRAINT IF EXISTS other;
         INSERT INTO deviceconfigs (name, config) VALUES ('a', '{}');
         ALTER TABLE deviceconfigs ADD COLUMN IF NOT EXISTS namespace VARCHAR(100) NOT NULL DEFAULT 'none';",
    )
    .await;
    assert_eq!(
        text(&run(&b, &mut a, "SELECT type, namespace FROM deviceconfigs").await),
        [["OPCUA", "none"]]
    );
    assert_eq!(
        code(
            &b,
            &mut a,
            "INSERT INTO deviceconfigs (name, config) VALUES ('a b', '{}')"
        )
        .await,
        "23514"
    );
    assert_eq!(
        code(
            &b,
            &mut a,
            "ALTER TABLE deviceconfigs ADD CONSTRAINT no CHECK (name <> 'a')"
        )
        .await,
        "23514"
    );
    run(&b, &mut a, "DROP TABLE IF EXISTS deviceconfigs CASCADE").await;
}

#[tokio::test]
async fn upserts() {
    let (b, mut a, _) = setup();
    run(&b, &mut a, TABLES).await;
    let put = |v: &str| {
        format!(
            "INSERT INTO sessions (client_id, node_id, connected) VALUES {v} ON CONFLICT (client_id)
             DO UPDATE SET node_id = EXCLUDED.node_id, connected = EXCLUDED.connected, update_time = CURRENT_TIMESTAMP"
        )
    };
    assert_eq!(
        run(&b, &mut a, &put("('c', 'n1', true)")).await.tag,
        "INSERT 0 1"
    );
    assert_eq!(
        run(&b, &mut a, &put("('c', 'n2', false), ('d', 'n2', true)"))
            .await
            .tag,
        "INSERT 0 2"
    );
    assert_eq!(
        text(
            &run(
                &b,
                &mut a,
                "SELECT client_id, node_id FROM sessions ORDER BY client_id"
            )
            .await
        ),
        [["c", "n2"], ["d", "n2"]]
    );
    assert_eq!(
        code(&b, &mut a, &put("('e', 'n', true), ('e', 'm', true)")).await,
        "21000"
    );
    assert_eq!(
        code(
            &b,
            &mut a,
            "INSERT INTO sessions (client_id) VALUES ('c') ON CONFLICT (node_id) DO NOTHING"
        )
        .await,
        "42P10"
    );
    for target in ["", "(client_id)", "ON CONSTRAINT sessions_pkey"] {
        let sql = format!(
            "INSERT INTO sessions (client_id) VALUES ('c') ON CONFLICT {target} DO NOTHING"
        );
        assert_eq!(run(&b, &mut a, &sql).await.tag, "INSERT 0 0");
    }
    assert_eq!(
        code(&b, &mut a, "INSERT INTO sessions (client_id) VALUES ('c')").await,
        "23505"
    );
    // Expressions with both versions of a row, and a condition.
    let sql = "INSERT INTO sessions AS s (client_id, node_id, last_will_qos) VALUES ('c', 'x', 5), ('d', 'y', 1)
        ON CONFLICT (client_id) DO UPDATE SET last_will_qos = COALESCE(s.last_will_qos, 10) + EXCLUDED.last_will_qos
        WHERE EXCLUDED.node_id = 'x' RETURNING client_id, last_will_qos";
    let out = run(&b, &mut a, sql).await;
    assert_eq!(
        (out.tag.as_str(), text(&out)),
        ("INSERT 0 1", vec![vec!["c".into(), "15".into()]])
    );
}

#[tokio::test]
async fn queue_statements() {
    let (b, mut a, _) = setup();
    run(&b, &mut a, TABLES).await;
    run(
        &b,
        &mut a,
        "INSERT INTO queue (message_uuid, client_id, payload) VALUES ('u1', 'c', '\\x01ff'), ('u2', 'c', NULL), ('u3', 'd', NULL)",
    )
    .await;
    assert_eq!(
        code(
            &b,
            &mut a,
            "INSERT INTO queue (msg_id, message_uuid, client_id) VALUES (9, 'u', 'c')"
        )
        .await,
        "428C9"
    );
    let fetch = "SELECT msg_id, message_uuid, payload FROM queue WHERE client_id = 'c' AND vt <= clock_timestamp()
        AND (message_expiry_interval IS NULL OR ((EXTRACT(EPOCH FROM now()) * 1000 - creation_time) / 1000) < message_expiry_interval)
        ORDER BY msg_id ASC LIMIT 10";
    let out = run(&b, &mut a, fetch).await;
    assert_eq!(text(&out)[0], ["1", "u1", "\\x01ff"]);
    let hide = syntax::one(
        "UPDATE queue SET vt = clock_timestamp() + make_interval(secs => $1), read_ct = read_ct + 1 WHERE msg_id = ANY ($2)",
    )
    .unwrap();
    let (kinds, _) = a.describe(&b, &hide, &[]).await.unwrap();
    assert_eq!(kinds, [Kind::F64, Kind::IntArray]);
    let bind = [
        (Kind::F64, Value::Float(30.)),
        (Kind::IntArray, Value::IntArray(vec![Some(1), Some(3)])),
    ];
    assert_eq!(a.execute(&b, &hide, &bind).await.unwrap().tag, "UPDATE 2");
    assert_eq!(text(&run(&b, &mut a, fetch).await).len(), 1);
    let out = run(&b, &mut a, "SELECT read_ct FROM queue ORDER BY msg_id").await;
    assert_eq!(text(&out), [["1"], ["0"], ["1"]]);
    // The edge broker locks and reads its messages in one statement.
    let take = syntax::one(
        "UPDATE queue SET read_ct = read_ct + 1 WHERE msg_id IN (SELECT msg_id FROM queue
            WHERE client_id = $1 ORDER BY msg_id LIMIT $2 OFFSET $3 FOR UPDATE SKIP LOCKED) RETURNING msg_id",
    )
    .unwrap();
    let (kinds, _) = a.describe(&b, &take, &[]).await.unwrap();
    assert_eq!(kinds, [Kind::Text, Kind::I64, Kind::I64]);
    let bind = [
        (Kind::Text, Value::Text("c".into())),
        (Kind::I64, Value::Int(1)),
        (Kind::I64, Value::Int(1)),
    ];
    let out = a.execute(&b, &take, &bind).await.unwrap();
    assert_eq!(text(&out), [["2"]]);
    let sql = "DELETE FROM queue WHERE client_id = 'c' AND message_uuid = ANY (ARRAY['u1','u2']) RETURNING msg_id";
    assert_eq!(run(&b, &mut a, sql).await.rows.len(), 2);
    // Columns that differ only in a parameter, as in the archive of the edge broker.
    let sums = syntax::one(
        "SELECT client_id AS bucket, count(CASE WHEN client_id = $1 THEN 1 END), count(CASE WHEN client_id = $2 THEN 1 END)
            FROM queue GROUP BY bucket ORDER BY bucket",
    )
    .unwrap();
    let (kinds, fields) = a.describe(&b, &sums, &[]).await.unwrap();
    assert_eq!((kinds.len(), fields.len()), (2, 3));
    assert_eq!(fields[2].name, "count");
    let bind = ["d", "c"].map(|v| (Kind::Text, Value::Text(v.into())));
    let out = a.execute(&b, &sums, &bind).await.unwrap();
    assert_eq!(text(&out), [["d", "1", "0"]]);
    let out = run(&b, &mut a, "SELECT qty, qty, 1, 1 FROM (VALUES (5)) t(qty)").await;
    assert_eq!(text(&out), [["5", "5", "1", "1"]]);
    // An unknown pattern must not end up in the result.
    let sql = "SELECT to_char(now(), 'Month')";
    assert_eq!(code(&b, &mut a, sql).await, "0A000");
    // Subscriptions have an array in the key.
    let sql =
        "INSERT INTO subscriptions VALUES ('c', ARRAY['a','+'], 1, true), ('gone', '{b}', 0, false)
        ON CONFLICT (client_id, topic) DO UPDATE SET qos = EXCLUDED.qos";
    run(&b, &mut a, sql).await;
    run(&b, &mut a, sql).await;
    run(&b, &mut a, "INSERT INTO sessions (client_id) VALUES ('c')").await;
    let sql = "DELETE FROM subscriptions s WHERE NOT EXISTS (SELECT 1 FROM sessions x WHERE x.client_id = s.client_id)";
    assert_eq!(run(&b, &mut a, sql).await.tag, "DELETE 1");
    let sql = "DELETE FROM subscriptions WHERE client_id = 'c' RETURNING topic, qos";
    assert_eq!(text(&run(&b, &mut a, sql).await), [["{a,+}", "1"]]);
}

#[tokio::test]
async fn foreign_keys_and_storage() {
    let (b, mut a, mut c) = setup();
    run(&b, &mut a, TABLES).await;
    let acl = "INSERT INTO acl (username, topic) VALUES ('u', 't')";
    assert_eq!(code(&b, &mut a, acl).await, "23503");
    run(&b, &mut a, "BEGIN; INSERT INTO users (username) VALUES ('u'), ('v'); INSERT INTO acl (username, topic) VALUES ('u', 't'), ('v', 't'), (NULL, 't'); COMMIT").await;
    let state = b.0.lock().clone();
    let dir = tempfile::tempdir().unwrap();
    let (_, image) = state.checkpoint(dir.path(), true).unwrap();
    let data = rmp_serde::to_vec(&image).unwrap();
    let image: crate::engine::Image = rmp_serde::from_slice(&data).unwrap();
    let loaded = image.load(dir.path()).unwrap();
    assert_eq!(state.fingerprint().unwrap(), loaded.fingerprint().unwrap());
    *b.0.lock() = loaded;
    assert_eq!(
        run(&b, &mut a, "DELETE FROM users WHERE username = 'u'")
            .await
            .tag,
        "DELETE 1"
    );
    assert_eq!(
        text(&run(&b, &mut a, "SELECT id, username FROM acl ORDER BY id").await),
        [["3", "v"], ["4", "NULL"]]
    );
    // The number after a restart is new.
    let sql = "INSERT INTO acl (username, topic) VALUES ('v', 'x') RETURNING id";
    assert_eq!(text(&run(&b, &mut a, sql).await), [["5"]]);
    // A new child of a row that another client removes.
    run(
        &b,
        &mut a,
        "BEGIN; INSERT INTO acl (username, topic) VALUES ('v', 'y')",
    )
    .await;
    run(&b, &mut c, "DELETE FROM users WHERE username = 'v'").await;
    assert_eq!(code(&b, &mut a, "COMMIT").await, "40001");
    assert_eq!(code(&b, &mut a, "DROP TABLE users").await, "2BP01");
    run(&b, &mut a, "DROP TABLE users CASCADE").await;
    run(&b, &mut a, acl).await;
}

#[tokio::test]
async fn conflicts_are_repeated() {
    let (b, mut a, mut c) = setup();
    run(&b, &mut a, TABLES).await;
    run(
        &b,
        &mut a,
        "INSERT INTO queue (message_uuid, client_id) VALUES ('u1', 'c'), ('u2', 'c')",
    )
    .await;
    let add = "UPDATE queue SET read_ct = read_ct + 1 WHERE client_id = 'c'";
    run(&b, &mut a, "BEGIN").await;
    run(&b, &mut a, add).await;
    run(&b, &mut c, add).await;
    run(&b, &mut a, "COMMIT").await;
    let read = "SELECT read_ct FROM queue ORDER BY msg_id";
    assert_eq!(text(&run(&b, &mut c, read).await), [["2"], ["2"]]);
    // The client has seen a value that is no longer true.
    run(&b, &mut a, "BEGIN").await;
    run(&b, &mut a, read).await;
    run(&b, &mut a, add).await;
    run(&b, &mut c, add).await;
    assert_eq!(code(&b, &mut a, "COMMIT").await, "40001");
    // Fewer rows are an error unless the client accepts them.
    for (setting, result) in [("exact", Some("40001")), ("lower", None)] {
        run(
            &b,
            &mut a,
            &format!("SET monsterdb.conflict_counts TO '{setting}'"),
        )
        .await;
        run(&b, &mut a, "BEGIN").await;
        run(&b, &mut a, add).await;
        run(
            &b,
            &mut c,
            "DELETE FROM queue WHERE msg_id = (SELECT min(msg_id) FROM queue)",
        )
        .await;
        match result {
            Some(expected) => assert_eq!(code(&b, &mut a, "COMMIT").await, expected),
            None => drop(run(&b, &mut a, "COMMIT").await),
        }
        run(
            &b,
            &mut c,
            "INSERT INTO queue (message_uuid, client_id) VALUES ('u', 'c')",
        )
        .await;
    }
}

#[tokio::test]
async fn implicit_groups_and_locks() {
    let (b, mut a, mut c) = setup();
    run(&b, &mut a, TABLES).await;
    let count = "SELECT count(*) FROM users";
    let insert =
        |n: &str| syntax::one(&format!("INSERT INTO users (username) VALUES ('{n}')")).unwrap();
    let state = b.read().await.unwrap();
    assert!(a.groups(&state, &insert("a")));
    a.begin_group(&b).await.unwrap();
    a.execute(&b, &insert("a"), &[]).await.unwrap();
    a.execute(&b, &insert("b"), &[]).await.unwrap();
    assert_eq!(text(&run(&b, &mut c, count).await), [["0"]]);
    a.end_group(&b).await.unwrap();
    assert_eq!(text(&run(&b, &mut c, count).await), [["2"]]);
    // An error discards the group. BEGIN turns it into a transaction.
    a.begin_group(&b).await.unwrap();
    a.execute(&b, &insert("c"), &[]).await.unwrap();
    assert!(a.execute(&b, &insert("a"), &[]).await.is_err());
    a.end_group(&b).await.unwrap();
    a.begin_group(&b).await.unwrap();
    a.execute(&b, &insert("c"), &[]).await.unwrap();
    run(&b, &mut a, "BEGIN").await;
    a.end_group(&b).await.unwrap();
    assert!(a.in_tx());
    run(&b, &mut a, "ROLLBACK").await;
    assert_eq!(text(&run(&b, &mut c, count).await), [["2"]]);
    // Locks need a transaction.
    let lock = "SELECT username FROM users ORDER BY username LIMIT 1 FOR UPDATE SKIP LOCKED";
    assert_eq!(code(&b, &mut a, lock).await, "0A000");
    run(&b, &mut a, "BEGIN").await;
    assert_eq!(text(&run(&b, &mut a, lock).await), [["a"]]);
    // A cancelled statement must not leave the transaction.
    let sql = syntax::one("DELETE FROM users WHERE upper(username) = 'A'").unwrap();
    let mut work = Box::pin(a.execute(&b, &sql, &[]));
    assert!(futures::poll!(&mut work).is_pending());
    drop(work);
    assert!(a.in_tx() && a.failed());
    assert_eq!(code(&b, &mut a, "DELETE FROM users").await, "25P02");
}

#[tokio::test]
async fn index_paths_find_the_same_rows() {
    let (b, mut a, _) = setup();
    run(
        &b,
        &mut a,
        "CREATE TABLE q (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, c TEXT NOT NULL, vt TIMESTAMPTZ NOT NULL, n INT, f DOUBLE PRECISION, b BOOLEAN, u BYTEA);
         CREATE INDEX q1 ON q (c, vt); CREATE INDEX q2 ON q (n); CREATE INDEX q3 ON q (b, n) WHERE b;
         CREATE INDEX q4 ON q (f); CREATE INDEX q5 ON q (u);
         CREATE TABLE p (c TEXT, k INT, d NUMERIC(8,2), v INT, PRIMARY KEY (c, k, d))",
    )
    .await;
    let mut rows = vec![];
    let mut other = vec![];
    for i in 0..600i64 {
        let x = i * 7919 % 601;
        let n = if x % 11 == 0 {
            "NULL".into()
        } else {
            (x % 40 - 20).to_string()
        };
        let f = if x % 13 == 0 {
            "NULL".into()
        } else {
            format!("{}", (x % 30 - 15) as f64 / 4.)
        };
        let flag = ["true", "false", "NULL"][x as usize % 3];
        rows.push(format!(
            "('{}', TIMESTAMPTZ '2025-01-01' + make_interval(secs => {}), {n}, {f}, {flag}, '\\x{:02x}')",
            ["a", "ab", "b", ""][x as usize % 4], x % 50, x % 5
        ));
        other.push(format!(
            "('{}', {}, {}, {i})",
            ["a", "ab", "b"][x as usize % 3],
            i - 300,
            x % 20
        ));
    }
    run(
        &b,
        &mut a,
        &format!(
            "INSERT INTO q (c, vt, n, f, b, u) VALUES {}",
            rows.join(",")
        ),
    )
    .await;
    run(
        &b,
        &mut a,
        &format!("INSERT INTO p VALUES {}", other.join(",")),
    )
    .await;
    run(&b, &mut a, "DELETE FROM q WHERE id % 17 = 3; UPDATE q SET vt = vt + make_interval(secs => 9), n = n + 1 WHERE id % 5 = 1").await;
    let t = "TIMESTAMPTZ '2025-01-01T00:00:20Z'";
    let filters = [
        format!("c = 'a' AND vt <= {t}"),
        format!("c = 'ab' AND vt < {t} AND n IS NOT NULL"),
        format!("{t} < vt AND c = ''"),
        format!("vt > {t}"),
        "c IN ('a', 'b', 'zz') AND n > 3".into(),
        "id = ANY ('{5,3,3,900,NULL,41}'::bigint[])".into(),
        "c = ANY (ARRAY['a','ab']) AND id > 100".into(),
        "id >= 100 AND id < 130".into(),
        "id > 100 AND id > 590".into(),
        "id = 7 OR n = 5".into(),
        "n = 5".into(),
        "n >= -3 AND n <= 3".into(),
        "n < 0".into(),
        "n > 5 AND n < 2".into(),
        "NOT (n > 0)".into(),
        "n IS NULL".into(),
        "n NOT IN (1, 2)".into(),
        "n + 1 = 6".into(),
        "n = 2.0".into(),
        "b".into(),
        "b = false AND n > 2".into(),
        "b AND n = 4".into(),
        "f > 1.5".into(),
        "f = -1.25 OR f IS NULL".into(),
        "u = '\\x02'".into(),
        "(n IS NULL OR ((EXTRACT(EPOCH FROM now()) * 1000 - id) / 1000) < n) AND c = 'a'".into(),
        "q.c > 'a' AND q.c <= 'b'".into(),
        "c = 'a' AND c = 'b'".into(),
        "n / 2 = 2 AND c <> 'b'".into(),
        "true".into(),
    ];
    let keys = [
        "c = 'a'",
        "c = 'ab' AND k = 4",
        "c = 'b' AND k > 10 AND k <= 40",
        "c = 'a' AND k IN (-10, -7, 8)",
        "k = 5",
        "c > 'a'",
        "c = 'a' AND k = 9 AND d > 5",
        "c = 'a' AND d = 5",
    ];
    let mut statements = vec![];
    for f in &filters {
        statements.push(format!("SELECT * FROM q WHERE {f} ORDER BY id"));
        statements.push(format!(
            "SELECT id AS i, c, n FROM q WHERE {f} ORDER BY id LIMIT 7"
        ));
        statements.push(format!(
            "SELECT vt, id FROM q WHERE {f} ORDER BY vt DESC, id LIMIT 9"
        ));
        statements.push(format!(
            "SELECT vt, id FROM q WHERE {f} ORDER BY c, vt, id DESC"
        ));
        statements.push(format!("SELECT count(*), sum(n) FROM q WHERE {f}"));
    }
    statements.extend(
        keys.iter()
            .map(|f| format!("SELECT * FROM p WHERE {f} ORDER BY c, k, d")),
    );
    for sql in &statements {
        let mut results = vec![];
        for level in 0..3 {
            crate::access::LEVEL.set(level);
            let out = run(&b, &mut a, sql).await;
            let kinds = out
                .fields
                .iter()
                .map(|f| (f.name.clone(), f.kind))
                .collect::<Vec<_>>();
            results.push((kinds, text(&out), out.tag));
        }
        assert_eq!(results[0], results[1], "{sql}");
        assert_eq!(results[0], results[2], "{sql}");
    }
    let state = b.0.lock().clone();
    for f in &filters {
        for change in [
            "UPDATE q SET n = COALESCE(n, 0) + 2, vt = now()",
            "UPDATE q SET n = n * 2, b = NULL",
            "DELETE FROM q",
        ] {
            let mut results = vec![];
            for level in 0..3 {
                crate::access::LEVEL.set(level);
                *b.0.lock() = state.clone();
                let tag = run(&b, &mut a, &format!("{change} WHERE {f}")).await.tag;
                let all = run(&b, &mut a, "SELECT id, c, n, f, b FROM q ORDER BY id").await;
                results.push((tag, text(&all)));
            }
            assert!(
                results[0] == results[1] && results[0] == results[2],
                "{change} {f}"
            );
        }
    }
    crate::access::LEVEL.set(2);
}

/// Apply a command with a chosen time.
fn at(b: &Local, minute: i64, changes: Vec<crate::engine::Change>) {
    let mut s = b.0.lock();
    let mut cmd = Command::new("lab", s.index, changes).marked();
    cmd.issued = crate::value::now() + minute * 60_000_000_000;
    let index = s.index + 1;
    s.apply(&cmd, index).unwrap();
}
fn store(b: &Local, dir: &std::path::Path) -> crate::engine::Image {
    let mut s = b.0.lock();
    let (saved, image) = s.checkpoint(dir, false).unwrap();
    s.adopt(&saved, 0);
    let data = rmp_serde::to_vec(&image).unwrap();
    rmp_serde::from_slice(&data).unwrap()
}

#[tokio::test]
async fn deleted_keys_are_forgotten() {
    let (b, mut a, mut c) = setup();
    let dir = tempfile::tempdir().unwrap();
    run(&b, &mut a, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    let size = |b: &Local| b.0.lock().table("lab", "t").unwrap().key_memory();
    let fill = |from: i32| {
        let rows = (from..from + 12_000)
            .map(|i| format!("({i}, 'x')"))
            .collect::<Vec<_>>();
        format!("INSERT INTO t VALUES {}", rows.join(","))
    };
    run(&b, &mut a, &fill(0)).await;
    run(&b, &mut a, &fill(12_000)).await;
    store(&b, dir.path());
    let full = size(&b);
    // An open transaction protects what it may still need.
    run(
        &b,
        &mut c,
        "BEGIN; INSERT INTO t VALUES (-1, 'late') ON CONFLICT DO NOTHING",
    )
    .await;
    let sql = "DELETE FROM t WHERE id >= 100";
    assert_eq!(run(&b, &mut a, sql).await.tag, "DELETE 23900");
    store(&b, dir.path());
    assert_eq!(size(&b), full);
    let before = b.0.lock().clone();
    for minute in [5, 11, 12] {
        at(&b, minute, vec![]);
    }
    assert!(b.0.lock().horizon() > 0);
    let kept = b.0.lock().fingerprint().unwrap();
    let image = store(&b, dir.path());
    assert!(size(&b) < full / 100, "{} of {full}", size(&b));
    // Nodes clean up at different times and still agree.
    assert_eq!(b.0.lock().fingerprint().unwrap(), kept);
    let loaded = image.load(dir.path()).unwrap();
    assert_eq!(loaded.fingerprint().unwrap(), kept);
    assert_eq!(loaded.table("lab", "t").unwrap().rows, 100);
    assert_eq!(loaded.horizon(), b.0.lock().horizon());
    *b.0.lock() = loaded;
    assert_eq!(
        text(&run(&b, &mut a, "SELECT count(*), max(id) FROM t").await),
        [["100", "99"]]
    );
    // A clock that jumps back does not lower the horizon.
    let before_jump = b.0.lock().horizon();
    for minute in [-60, -59, -50, -40] {
        at(&b, minute, vec![]);
        assert!(b.0.lock().horizon() >= before_jump);
    }
    // A change prepared before the deletion must not revive a row.
    let schema = before.table("lab", "t").unwrap().schema.clone();
    let row = vec![Value::Int(5_000), Value::Null];
    let change = crate::engine::Change::write(
        &schema,
        vec![crate::engine::Mutation {
            key: schema.key(&row).unwrap(),
            row: Some(Arc::new(row)),
        }],
    );
    let old = Command::new("lab", before.index - 1, vec![change]);
    let index = b.0.lock().index + 1;
    assert_eq!(b.0.lock().apply(&old, index).unwrap_err().code, "40001");
    // The statement itself runs again on the new state.
    run(&b, &mut c, "COMMIT").await;
    run(&b, &mut a, "INSERT INTO t VALUES (5000, 'new')").await;
    assert_eq!(
        text(&run(&b, &mut a, "SELECT count(*) FROM t").await),
        [["102"]]
    );
}

#[tokio::test]
async fn deletes_more_rows_than_a_commit_can_insert() {
    let (b, mut a, _) = setup();
    run(&b, &mut a, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    for block in 0..5 {
        let rows = (0..30_000).map(|i| format!("({}, 'x')", block * 30_000 + i));
        run(
            &b,
            &mut a,
            &format!(
                "INSERT INTO t VALUES {}",
                rows.collect::<Vec<_>>().join(",")
            ),
        )
        .await;
    }
    run(&b, &mut a, "BEGIN; UPDATE t SET v = 'y' WHERE id = 1").await;
    assert_eq!(
        run(&b, &mut a, "DELETE FROM t WHERE id >= 10").await.tag,
        "DELETE 149990"
    );
    run(&b, &mut a, "COMMIT").await;
    assert_eq!(
        text(&run(&b, &mut a, "SELECT count(*), max(v) FROM t").await),
        [["10", "y"]]
    );
}

#[tokio::test]
async fn ordinary_tables_have_a_memory_limit() {
    let (b, mut a, _) = setup();
    run(
        &b,
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a')",
    )
    .await;
    let s = b.0.lock().clone();
    assert!(s.table_memory() > 0);
    let schema = s.table("lab", "t").unwrap().schema.clone();
    let write = |id, row: Option<crate::value::Row>| {
        let key = schema.key(&[Value::Int(id), Value::Null]).unwrap();
        let m = crate::engine::Mutation {
            key,
            row: row.map(Arc::new),
        };
        Command::new(
            "lab",
            s.index,
            vec![crate::engine::Change::write(&schema, vec![m])],
        )
    };
    let new = write(2, Some(vec![Value::Int(2), Value::Null]));
    s.admit_rows(&new, usize::MAX).unwrap();
    s.admit_rows(&new, 1 << 20).unwrap();
    assert_eq!(s.admit_rows(&new, 1).unwrap_err().code, "53200");
    s.admit_rows(&write(1, Some(vec![Value::Int(1), Value::Null])), 1)
        .unwrap();
    s.admit_rows(&write(1, None), 1).unwrap();
}

#[tokio::test]
async fn old_points_are_deleted_by_time() {
    let (b, mut a, mut c) = setup();
    run(
        &b,
        &mut a,
        "CREATE TIMESERIES TABLE h (time TIMESTAMPTZ NOT NULL, topic TEXT NOT NULL, v DOUBLE PRECISION) TIME time TAGS (topic)",
    )
    .await;
    let mut rows = vec![];
    for i in 0..600 {
        rows.push(format!(
            "(TIMESTAMPTZ '2025-01-01' + make_interval(hours => {}), 't{}', {i})",
            i / 4,
            i % 4
        ));
    }
    run(
        &b,
        &mut a,
        &format!("INSERT INTO h VALUES {}", rows.join(",")),
    )
    .await;
    let old = b.0.lock().clone();
    let tag = run(
        &b,
        &mut a,
        "DELETE FROM h WHERE time < TIMESTAMPTZ '2025-01-03T12:00:00Z'",
    )
    .await
    .tag;
    assert_eq!(tag, "DELETE 240");
    let count = "SELECT count(*), min(time)::text FROM h";
    let left = text(&run(&b, &mut a, count).await);
    assert_eq!(left[0][0], "360");
    assert!(left[0][1].starts_with("2025-01-03T12:00:00"), "{left:?}");
    let sql = "DELETE FROM h WHERE '2025-01-03T12:00:00Z'::timestamptz >= time";
    assert_eq!(run(&b, &mut a, sql).await.tag, "DELETE 4");
    assert_eq!(run(&b, &mut a, sql).await.tag, "DELETE 0");
    // A point prepared before the deletion is refused, a new one is not.
    let late = "INSERT INTO h VALUES (TIMESTAMPTZ '2025-01-01T05:00:00Z', 't0', -1)";
    let (_, changes) = crate::sql::dml::prepare(
        &b,
        old.database("lab").unwrap(),
        syntax::one(late).unwrap().statement().unwrap(),
        &[],
        false,
        None,
    )
    .await
    .unwrap();
    let cmd = Command::new("lab", old.index, changes);
    let index = b.0.lock().index + 1;
    assert_eq!(b.0.lock().apply(&cmd, index).unwrap_err().code, "40001");
    run(&b, &mut a, late).await;
    let rows = text(
        &run(
            &b,
            &mut a,
            "SELECT v FROM h WHERE time < '2025-01-03'::timestamptz",
        )
        .await,
    );
    assert_eq!(rows, [["-1"]]);
    for sql in [
        "DELETE FROM h",
        "DELETE FROM h WHERE time > now()",
        "DELETE FROM h WHERE time < now() AND topic = 't1'",
        "DELETE FROM h WHERE time < now() RETURNING *",
    ] {
        assert_eq!(code(&b, &mut a, sql).await, "0A000", "{sql}");
    }
    // The time can be an expression without columns.
    let out = run(&b, &mut c, "DELETE FROM h WHERE time <= to_timestamp(0)").await;
    assert_eq!(out.tag, "DELETE 0");
    // An explicit transaction cannot change a time series.
    run(&b, &mut c, "BEGIN").await;
    assert_eq!(
        code(&b, &mut c, "DELETE FROM h WHERE time < now()").await,
        "25001"
    );
    let dir = tempfile::tempdir().unwrap();
    let hash = b.0.lock().fingerprint().unwrap();
    let image = store(&b, dir.path());
    let loaded = image.load(dir.path()).unwrap();
    assert_eq!(loaded.fingerprint().unwrap(), hash);
    let sql = "DELETE FROM h WHERE time < now() - make_interval(hours => 1)";
    assert_eq!(run(&b, &mut a, sql).await.tag, "DELETE 357");
    assert_eq!(b.0.lock().table("lab", "h").unwrap().partitions(), 0);
}

/// Loses the answers of some commits. Another session then acts before the
/// client can look for the outcome.
struct Lossy {
    inner: Local,
    /// Whether the next lost command is applied, and what follows it.
    next: Mutex<Option<(bool, &'static str)>>,
}
#[async_trait::async_trait]
impl Backend for Lossy {
    async fn read(&self) -> Result<Arc<State>> {
        self.inner.read().await
    }
    async fn commit(&self, command: Command) -> Result<Applied> {
        let next = self.next.lock().take();
        let Some((applied, sql)) = next else {
            return self.inner.commit(command).await;
        };
        if applied {
            self.inner.commit(command).await?;
        }
        run(&self.inner, &mut Session::new("lab", "other"), sql).await;
        Err(crate::error::Error::new("57P03", "leader lost"))
    }
    async fn numbers(&self, db: &str, table: &str, column: usize, count: i64) -> Result<i64> {
        self.inner.numbers(db, table, column, count).await
    }
    fn settles(&self) -> bool {
        true
    }
}
#[tokio::test]
async fn lost_answers_neither_repeat_nor_invent_changes() {
    let (inner, mut a, _) = setup();
    let b = Lossy {
        inner,
        next: Mutex::new(None),
    };
    run(
        &b.inner,
        &mut a,
        "CREATE TABLE n (id INT PRIMARY KEY, v INT);
         CREATE TABLE q (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, m TEXT);
         INSERT INTO n VALUES (1, 0), (7, 0)",
    )
    .await;
    let add = "UPDATE n SET v = v + 1 WHERE id = 1";
    let value = async |b: &Lossy, sql: &str| {
        let out = run(&b.inner, &mut Session::new("lab", "reader"), sql).await;
        text(&out)[0][0].clone()
    };
    // Applied, and then the same change by another session, or without that.
    for (applied, other, sum) in [
        (true, add, "2"),
        (false, add, "4"),
        (true, "SELECT 1", "5"),
        (false, "SELECT 1", "6"),
        (true, "UPDATE n SET v = v * 2 WHERE id = 1", "14"),
    ] {
        *b.next.lock() = Some((applied, other));
        assert_eq!(a.simple(&b, add).await.unwrap().tag, "UPDATE 1");
        assert_eq!(value(&b, "SELECT v FROM n WHERE id = 1").await, sum);
    }
    // A message that is already gone is not queued again.
    *b.next.lock() = Some((true, "DELETE FROM q"));
    a.simple(&b, "INSERT INTO q (m) VALUES ('x')")
        .await
        .unwrap();
    assert_eq!(value(&b, "SELECT count(*) FROM q").await, "0");
    // Only one of two sessions gets the row.
    *b.next.lock() = Some((false, "DELETE FROM n WHERE id = 7"));
    let out = a
        .simple(&b, "DELETE FROM n WHERE id = 7 RETURNING id")
        .await;
    assert_eq!(out.unwrap().rows.len(), 0);
    // The same for a transaction.
    a.simple(&b, "BEGIN").await.unwrap();
    a.simple(&b, add).await.unwrap();
    *b.next.lock() = Some((true, add));
    a.simple(&b, "COMMIT").await.unwrap();
    assert_eq!(value(&b, "SELECT v FROM n WHERE id = 1").await, "16");
}

/// Nodes forget deleted keys at different times but must decide the same.
#[tokio::test]
async fn forgotten_keys_do_not_change_a_decision() {
    let (b, mut a, _) = setup();
    let dir = tempfile::tempdir().unwrap();
    run(&b, &mut a, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    let rows = (0..12_000).map(|i| format!("({i}, 'x')"));
    let rows = rows.collect::<Vec<_>>().join(",");
    run(&b, &mut a, &format!("INSERT INTO t VALUES {rows}")).await;
    store(&b, dir.path());
    // Without a mark, as in the log of an earlier version.
    let key = |i: i64| {
        let s = b.0.lock();
        let schema = &s.table("lab", "t").unwrap().schema;
        let row = vec![Value::Int(i), Value::Null];
        (schema.clone(), schema.key(&row).unwrap(), row)
    };
    let (schema, gone, _) = key(11_999);
    let delete = crate::engine::Change::write(
        &schema,
        vec![crate::engine::Mutation {
            key: gone,
            row: None,
        }],
    );
    let old = Command::new("lab", b.0.lock().index, vec![delete]);
    b.commit(old).await.unwrap();
    assert!(b.0.lock().history.is_empty());

    run(&b, &mut a, "DELETE FROM t WHERE id >= 100").await;
    store(&b, dir.path());
    let base = b.0.lock().index;
    // A clock that is far ahead moves the horizon beyond recent snapshots.
    for minute in [1, 2, 30] {
        at(&b, minute, vec![]);
    }
    assert!(b.0.lock().horizon() > base);
    let mut keeps = b.0.lock().clone();
    store(&b, dir.path());
    let (schema, key, row) = key(5_000);
    assert_eq!(b.0.lock().table("lab", "t").unwrap().version(&key), Ok(0));
    assert!(keeps.table("lab", "t").unwrap().version(&key).unwrap() > 0);
    let write = crate::engine::Change::write(
        &schema,
        vec![crate::engine::Mutation {
            key,
            row: Some(Arc::new(row)),
        }],
    );
    let late = Command::new("lab", base, vec![write]);
    let index = keeps.index + 1;
    assert_eq!(keeps.apply(&late, index).unwrap_err().code, "40001");
    assert_eq!(b.0.lock().apply(&late, index).unwrap_err().code, "40001");
}

#[tokio::test]
async fn rules_keep_their_meaning_in_special_cases() {
    let (b, mut a, mut c) = setup();
    // The time of the insert, not of the table.
    run(
        &b,
        &mut a,
        "CREATE TABLE d (id INT PRIMARY KEY, x TIMESTAMPTZ DEFAULT (now()),
         y TIMESTAMPTZ DEFAULT now()::timestamptz, z TIMESTAMPTZ DEFAULT clock_timestamp())",
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let start = crate::value::now();
    run(&b, &mut a, "INSERT INTO d (id) VALUES (1)").await;
    for v in &run(&b, &mut a, "SELECT x, y, z FROM d").await.rows[0] {
        assert!(matches!(v, Value::Time(t) if *t >= start), "{v}");
    }
    let sql = "CREATE TABLE e (id INT PRIMARY KEY, x TEXT DEFAULT now())";
    assert_eq!(code(&b, &mut a, sql).await, "0A000");
    // The same in seconds, as the edge broker keeps the visibility of a message.
    let epoch = "BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT";
    run(
        &b,
        &mut a,
        &format!(
            "ALTER TABLE d ADD COLUMN s {epoch}; INSERT INTO d (id) VALUES (2);
             INSERT INTO d (id, s) VALUES (3, 0); UPDATE d SET s = DEFAULT WHERE id = 3"
        ),
    )
    .await;
    let old = run(&b, &mut a, "SELECT s FROM d").await.rows;
    let seconds = start / 1_000_000_000;
    assert_eq!(old.len(), 3);
    for v in old {
        assert!(
            matches!(v[0], Value::Int(s) if (seconds..seconds + 60).contains(&s)),
            "{v:?}"
        );
    }
    let sql =
        "CREATE TABLE e (id INT PRIMARY KEY, x TEXT DEFAULT EXTRACT(EPOCH FROM now())::BIGINT)";
    assert_eq!(code(&b, &mut a, sql).await, "0A000");

    // Subqueries of DO UPDATE use their own columns and all rows.
    run(
        &b,
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT); CREATE TABLE other (id INT PRIMARY KEY, v TEXT);
         INSERT INTO t VALUES (1, 'old'), (2, 'two'); INSERT INTO other VALUES (5, 'new')",
    )
    .await;
    let sql = "INSERT INTO t VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET v = excluded.v || v
               WHERE EXISTS (SELECT 1 FROM other WHERE id = 5)";
    assert_eq!(run(&b, &mut a, sql).await.tag, "INSERT 0 1");
    let sql = "INSERT INTO t VALUES (1, 'x') ON CONFLICT (id) DO UPDATE
               SET v = (SELECT max(v) FROM other) || (SELECT count(*) FROM t) RETURNING v";
    assert_eq!(text(&run(&b, &mut a, sql).await), [["new2"]]);

    // A setting of the transaction applies to its own commit.
    for (outside, inside, fails) in [("lower", "exact", true), ("exact", "lower", false)] {
        run(&b, &mut a, "UPDATE t SET v = 'free'").await;
        let set = "SET monsterdb.conflict_counts =";
        run(
            &b,
            &mut a,
            &format!("{set} '{outside}'; BEGIN; {set} '{inside}'"),
        )
        .await;
        run(&b, &mut a, "UPDATE t SET v = 'a' WHERE v = 'free'").await;
        run(&b, &mut c, "UPDATE t SET v = 'b' WHERE id = 1").await;
        assert_eq!(try_run(&b, &mut a, "COMMIT").await.is_err(), fails);
    }

    // DDL without an effect keeps the snapshot.
    run(&b, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    run(&b, &mut a, "SELECT v FROM t WHERE id = 1").await;
    run(&b, &mut c, "UPDATE t SET v = 'c' WHERE id = 1").await;
    run(
        &b,
        &mut a,
        "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v TEXT)",
    )
    .await;
    run(&b, &mut a, "UPDATE t SET v = 'lost' WHERE id = 1").await;
    assert_eq!(code(&b, &mut a, "COMMIT").await, "40001");
    run(
        &b,
        &mut a,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT v FROM t",
    )
    .await;
    assert_eq!(
        code(&b, &mut a, "CREATE TABLE u (id INT PRIMARY KEY)").await,
        "25001"
    );
    run(&b, &mut a, "ROLLBACK").await;

    // Replacing a rule guards the rows as well as adding one.
    run(
        &b,
        &mut a,
        "CREATE TABLE k (id INT PRIMARY KEY, n INT, CONSTRAINT x CHECK (n < 100))",
    )
    .await;
    let sql =
        syntax::one("ALTER TABLE k DROP CONSTRAINT x, ADD CONSTRAINT y CHECK (n > 0)").unwrap();
    let (_, cmd) = crate::sql::ddl::prepare(&b.0.lock(), "lab", &sql).unwrap();
    run(&b, &mut c, "INSERT INTO k VALUES (1, -5)").await;
    assert_eq!(b.commit(cmd.unwrap()).await.unwrap_err().code, "40001");
}

/// The short path and the planner give the same answer in special cases.
#[tokio::test]
async fn paths_agree_in_special_cases() {
    let (b, mut a, _) = setup();
    let long = "z".repeat(20_000);
    run(
        &b,
        &mut a,
        &format!(
            "CREATE TABLE p (id INT PRIMARY KEY, b BYTEA, n TEXT, body TEXT NOT NULL, at TIMESTAMPTZ);
             INSERT INTO p VALUES (1, '\\x0102', NULL, '{long}', now() - INTERVAL '30 hours'),
             (2, '\\x03', 'a', 'a', now())"
        ),
    )
    .await;
    let out = run(
        &b,
        &mut a,
        "SELECT avg(id::NUMERIC), avg(id::NUMERIC) FILTER (WHERE id > 9) FROM p",
    )
    .await;
    assert!(matches!(out.fields[0].kind, Kind::Decimal(38, _)));
    assert_eq!(text(&out), [["1.50000000000000", "NULL"]]);
    for level in [0, 2] {
        crate::access::LEVEL.set(level);
        for (sql, ids) in [
            ("SELECT id FROM p WHERE b IN ('\\x0102')", vec!["1"]),
            ("SELECT id FROM p WHERE b NOT IN ('\\x0102')", vec!["2"]),
            (
                "SELECT id FROM p WHERE b BETWEEN '\\x02' AND '\\x04'",
                vec!["2"],
            ),
            ("SELECT count(*) FROM p WHERE b IN ('\\x0102')", vec!["1"]),
            (
                "SELECT x.id FROM p x JOIN p y ON x.id = y.id AND y.b = '\\x03'",
                vec!["2"],
            ),
            (
                "SELECT CASE WHEN b = '\\x03' THEN 1 ELSE 0 END FROM p ORDER BY id",
                vec!["0", "1"],
            ),
            ("SELECT id FROM p ORDER BY body", vec!["2", "1"]),
            (
                "SELECT id FROM p WHERE NOT (n = ANY('{}'::text[])) ORDER BY id",
                vec!["1", "2"],
            ),
        ] {
            let out = text(&run(&b, &mut a, sql).await);
            assert_eq!(out.concat(), ids, "{level} {sql}");
        }
    }
    crate::access::LEVEL.set(2);
}
