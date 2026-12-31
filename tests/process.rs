//! Use the installed wire protocols against a separately launched process.
//! No calls into the database engine from these tests.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tokio_postgres::{Client, NoTls};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(dir: &Path, bootstrap: bool) -> Result<Server> {
    let mut c = Command::new(env!("CARGO_BIN_EXE_monsterdb"));
    c.current_dir(dir)
        .args(["serve", "--config", "node.yaml"])
        .stdin(Stdio::null());
    if bootstrap {
        c.arg("--bootstrap");
    }
    Ok(Server(c.spawn()?))
}
async fn connect(port: u16) -> Result<Client> {
    let (client, conn) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .connect_timeout(Duration::from_millis(500))
        .dbname("lab")
        .user("lab")
        .connect(NoTls)
        .await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}
async fn wait(s: &mut Server, port: u16) -> Result<Client> {
    timeout(Duration::from_secs(60), async {
        loop {
            if let Some(status) = s.0.try_wait()? {
                anyhow::bail!("server failed: {status}")
            }
            match connect(port).await {
                Ok(c) => return Ok(c),
                Err(e) => {
                    if let Some(db) = e
                        .downcast_ref::<tokio_postgres::Error>()
                        .and_then(|e| e.as_db_error())
                        && db.code().code() != "57P03"
                    {
                        return Err(e);
                    }
                }
            }
            sleep(Duration::from_millis(100)).await
        }
    })
    .await
    .context("startup timeout")?
}
async fn verify(c: &Client) -> Result<()> {
    let rows=c.query("SELECT d.id,d.raw::text AS original,d.payload,d.payload->'data' AS sub, d.degrees,r.pressure FROM docs d JOIN readings r ON d.id=r.machine WHERE d.id=$1 AND d.payload @> $2::jsonb ORDER BY r.time",&[&"M7",&json!({"state":"run"})]).await?;
    ensure!(rows.len() == 3);
    let r = &rows[1];
    let actual: &str = r.try_get("original")?;
    ensure!(
        actual == r#"  { "n":1, "n": 9007199254740993 } "#,
        "raw JSON was changed: {actual}"
    );
    let payload: Value = r.try_get("payload")?;
    ensure!(payload["id"] == 9007199254740993i64);
    let sub: Value = r.try_get("sub")?;
    ensure!(sub["temperature"] == 22);
    ensure!(r.try_get::<_, f64>("degrees")? == 22.);
    ensure!(r.try_get::<_, f64>("pressure")? == 4.1);
    Ok(())
}
fn configure(dir: &Path) -> Result<Vec<std::net::SocketAddr>> {
    let listeners = (0..4)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let addresses = listeners
        .iter()
        .map(|l| l.local_addr().unwrap())
        .collect::<Vec<_>>();
    let controls = if cfg!(feature = "test-controls") {
        "security:\n  test_controls: true\n"
    } else {
        ""
    };
    let config = format!(
        "profile: standalone
database: lab
network:
  raft: {}
  http: {}
  admin: {}
  postgres: {}
cluster:
  cluster_id: standalone-process
  node_id: 1
  voters: [{}]
  peers:
    1: {{raft: {}, http: {}, admin: {}, postgres: {}}}
storage:
  data_dir: data
{controls}",
        addresses[0],
        addresses[1],
        addresses[2],
        addresses[3],
        addresses[0],
        addresses[0],
        addresses[1],
        addresses[2],
        addresses[3],
    );
    std::fs::write(dir.join("node.yaml"), config)?;
    drop(listeners);
    Ok(addresses)
}
#[tokio::test]
async fn binary_copy_out() -> Result<()> {
    use futures::{TryStreamExt, pin_mut};
    use tokio_postgres::{binary_copy::BinaryCopyOutStream, types::Type};

    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let mut server = spawn(d.path(), true)?;
    let port = addresses[3].port();
    let c = wait(&mut server, port).await?;
    c.batch_execute(
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT, ready BOOLEAN, doc JSONB);
         INSERT INTO items VALUES (1, 'ü', true, '{\"x\":1}'), (2, NULL, false, NULL);
         BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
    )
    .await?;
    let other = connect(port).await?;
    other
        .batch_execute("INSERT INTO items (id) VALUES (3)")
        .await?;
    let stream = c
        .copy_out("COPY (SELECT * FROM items ORDER BY id) TO STDOUT (FORMAT \"binary\")")
        .await?;
    let rows = BinaryCopyOutStream::new(stream, &[Type::INT4, Type::TEXT, Type::BOOL, Type::JSONB]);
    pin_mut!(rows);
    let row = rows.try_next().await?.unwrap();
    ensure!(row.get::<i32>(0) == 1 && row.get::<&str>(1) == "ü" && row.get::<bool>(2));
    ensure!(row.get::<Value>(3) == json!({"x":1}));
    let row = rows.try_next().await?.unwrap();
    ensure!(row.get::<i32>(0) == 2 && row.get::<Option<String>>(1).is_none());
    ensure!(rows.try_next().await?.is_none());
    c.batch_execute("COMMIT").await?;

    let empty = c
        .copy_out("COPY (SELECT id FROM items WHERE false) TO STDOUT WITH (FORMAT binary)")
        .await?;
    let empty = BinaryCopyOutStream::new(empty, &[Type::INT4]);
    pin_mut!(empty);
    ensure!(empty.try_next().await?.is_none());
    let table = c.copy_out("COPY items (id) TO STDOUT BINARY").await?;
    let ids = BinaryCopyOutStream::new(table, &[Type::INT4]);
    pin_mut!(ids);
    let mut count = 0;
    while ids.try_next().await?.is_some() {
        count += 1;
    }
    ensure!(count == 3);

    for sql in [
        "COPY items TO STDOUT",
        "COPY items TO STDOUT (FORMAT csv)",
        "COPY items TO STDOUT (FORMAT binary, HEADER)",
        "COPY items TO 'forbidden' (FORMAT binary)",
        "COPY items FROM 'forbidden' (FORMAT binary)",
        "COPY items FROM STDIN",
        "COPY items FROM STDIN (FORMAT csv)",
        "COPY missing FROM STDIN (FORMAT binary)",
        "COPY items (missing) FROM STDIN (FORMAT binary)",
        "COPY (SELECT * FROM read_parquet('forbidden')) TO STDOUT (FORMAT binary)",
        "DELETE FROM items; COPY items TO STDOUT (FORMAT binary)",
    ] {
        ensure!(
            c.batch_execute(sql).await.is_err(),
            "unexpected success: {sql}"
        );
    }
    ensure!(
        c.query_one("SELECT COUNT(*) FROM items", &[])
            .await?
            .get::<_, i64>(0)
            == 3
    );
    let long = c
        .copy_out("COPY (SELECT * FROM generate_series(1,10000000)) TO STDOUT (FORMAT binary)")
        .await?;
    pin_mut!(long);
    ensure!(long.try_next().await?.is_some());
    c.cancel_token().cancel_query(NoTls).await?;
    let error = timeout(Duration::from_secs(10), async {
        while long.try_next().await?.is_some() {}
        Ok::<_, tokio_postgres::Error>(())
    })
    .await?
    .unwrap_err();
    ensure!(
        error.code().is_some_and(|code| code.code() == "57014"),
        "{error:?}"
    );
    c.batch_execute("BEGIN; SET statement_timeout = '1ms'")
        .await?;
    let timed = async {
        let stream = c
            .copy_out("COPY (SELECT * FROM generate_series(1,10000000)) TO STDOUT (FORMAT binary)")
            .await?;
        pin_mut!(stream);
        while stream.try_next().await?.is_some() {}
        Ok::<_, tokio_postgres::Error>(())
    };
    let error = timeout(Duration::from_secs(10), timed).await?.unwrap_err();
    ensure!(
        error.code().is_some_and(|code| code.code() == "57014"),
        "{error:?}"
    );
    let aborted = c.simple_query("SELECT 1").await.unwrap_err();
    ensure!(aborted.code().is_some_and(|code| code.code() == "25P02"));
    c.batch_execute("ROLLBACK").await?;
    c.simple_query("SELECT 1").await?;
    Ok(())
}

/// Rows of the binary COPY format as the Go and Python drivers send them.
#[tokio::test]
async fn binary_copy_in() -> Result<()> {
    use futures::{SinkExt, pin_mut};
    use tokio_postgres::{binary_copy::BinaryCopyInWriter, types::Type};

    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let mut server = spawn(d.path(), true)?;
    let port = addresses[3].port();
    let c = wait(&mut server, port).await?;
    c.batch_execute(
        "CREATE TABLE queue (id BIGSERIAL PRIMARY KEY, client TEXT NOT NULL, payload BYTEA, qos INTEGER NOT NULL,
           vt BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT, at TIMESTAMPTZ);
         CREATE TIMESERIES TABLE points (time TIMESTAMPTZ NOT NULL, tag TEXT NOT NULL, value DOUBLE PRECISION)
           TIME time TAGS (tag)",
    )
    .await?;
    let count = async |table: &str| -> Result<i64> {
        let sql = format!("SELECT count(*) FROM {table}");
        Ok(c.query_one(&sql, &[]).await?.get(0))
    };
    const COPY: &str = "COPY queue (client, payload, qos, at) FROM STDIN (FORMAT binary)";
    let types = [Type::TEXT, Type::BYTEA, Type::INT4, Type::TIMESTAMPTZ];
    let now = std::time::SystemTime::now();
    let fill = async |rows: i32| -> Result<u64> {
        let writer = BinaryCopyInWriter::new(c.copy_in(COPY).await?, &types);
        pin_mut!(writer);
        for n in 0..rows {
            let payload = (n % 2 == 0).then(|| vec![0u8, 255, n as u8]);
            writer.as_mut().write(&[&"ü", &payload, &n, &now]).await?;
        }
        Ok(writer.finish().await?)
    };
    ensure!(fill(3000).await? == 3000 && fill(0).await? == 0);
    let row = c
        .query_one(
            "SELECT client, payload, abs(vt - EXTRACT(EPOCH FROM at)) < 60, payload IS NULL FROM queue WHERE qos = 2",
            &[],
        )
        .await?;
    ensure!(row.get::<_, &str>(0) == "ü" && row.get::<_, &[u8]>(1) == [0, 255, 2]);
    ensure!(row.get::<_, bool>(2) && !row.get::<_, bool>(3));

    // As part of a transaction.
    c.batch_execute("BEGIN").await?;
    fill(5).await?;
    ensure!(count("queue").await? == 3005);
    c.batch_execute("ROLLBACK").await?;
    ensure!(count("queue").await? == 3000);

    let sink = c.copy_in("COPY points FROM STDIN (FORMAT binary)").await?;
    let writer = BinaryCopyInWriter::new(sink, &[Type::TIMESTAMPTZ, Type::TEXT, Type::FLOAT8]);
    pin_mut!(writer);
    writer.as_mut().write(&[&now, &"a", &1.5f64]).await?;
    ensure!(writer.finish().await? == 1 && count("points").await? == 1);

    // One bad row rejects all, and the connection stays usable.
    let header = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
    let short = [&header[..], &[0, 4, 0, 0, 0, 9, b'x']].concat();
    let narrow = [&header[..], &[0, 1, 0, 0, 0, 1, b'x', 0xff, 0xff]].concat();
    for (data, expected) in [
        (b"text\n".to_vec(), "22P04"),
        (short, "22P04"),
        (narrow, "22P04"),
        (vec![0; 17 << 20], "54000"),
    ] {
        let sink = c.copy_in::<_, bytes::Bytes>(COPY).await?;
        pin_mut!(sink);
        // The server can report the error before it has all data.
        let sent = sink.send(data.into()).await;
        let error = match sent {
            Ok(()) => sink.finish().await.map(drop),
            sent => sent,
        }
        .unwrap_err();
        ensure!(
            error.code().is_some_and(|code| code.code() == expected),
            "{error:?}"
        );
    }
    ensure!(count("queue").await? == 3000);
    drop(c.copy_in::<_, bytes::Bytes>(COPY).await?);
    ensure!(count("queue").await? == 3000);

    // Drivers for Go and Python start COPY with a simple query.
    let rows = [&header[..], &[0, 1, 0, 0, 0, 1, b'x', 0xff, 0xff]].concat();
    c.batch_execute("CREATE TABLE names (name TEXT PRIMARY KEY)")
        .await?;
    let reply = simple_copy(port, "COPY names FROM STDIN BINARY;", &rows).await?;
    ensure!(reply.contains("COPY 1"), "{reply}");
    let reply = simple_copy(port, "COPY names FROM STDIN BINARY;", &rows).await?;
    ensure!(reply.contains("23505"), "{reply}");
    ensure!(count("names").await? == 1);
    Ok(())
}
/// Send COPY as a simple query, and SELECT on the same connection after it.
/// Gives everything the server has answered.
async fn simple_copy(port: u16, sql: &str, rows: &[u8]) -> Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let message = |kind: &[u8], body: &[u8]| {
        let len = (body.len() as u32 + 4).to_be_bytes();
        [kind, &len, body].concat()
    };
    let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
    let startup = [
        &196_608u32.to_be_bytes()[..],
        b"user\0lab\0database\0lab\0\0",
    ]
    .concat();
    let query = |sql: &str| message(b"Q", &[sql.as_bytes(), b"\0"].concat());
    let all = [
        message(b"", &startup),
        query(sql),
        message(b"d", &rows[..7]),
        message(b"d", &rows[7..]),
        message(b"c", b""),
        query("SELECT 'still ' || 'here'"),
        message(b"X", b""),
    ];
    socket.write_all(&all.concat()).await?;
    let mut reply = vec![];
    timeout(Duration::from_secs(10), socket.read_to_end(&mut reply)).await??;
    let reply = String::from_utf8_lossy(&reply).into_owned();
    ensure!(reply.contains("still here"), "{reply}");
    Ok(reply)
}

/// Results and deletions above the limit of one insert, as an MQTT broker with
/// a long queue needs them.
#[tokio::test]
async fn large_results_and_deletes() -> Result<()> {
    use futures::{TryStreamExt, pin_mut};
    const ROWS: i64 = 120_000;
    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let mut server = spawn(d.path(), true)?;
    let port = addresses[3].port();
    drop(wait(&mut server, port).await?);
    let (c, connection) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("lab")
        .dbname("lab")
        .options("-c monsterdb.conflict_counts=lower")
        .connect(NoTls)
        .await?;
    tokio::spawn(connection);
    let shown = c.query_one("SHOW monsterdb.conflict_counts", &[]).await?;
    ensure!(shown.get::<_, &str>(0) == "lower");
    c.batch_execute("CREATE TABLE q (id BIGINT PRIMARY KEY, v TEXT)")
        .await?;
    for start in (0..ROWS).step_by(20_000) {
        let rows = (start..start + 20_000).map(|i| format!("({i},'v{i}')"));
        let rows = rows.collect::<Vec<_>>().join(",");
        c.batch_execute(&format!("INSERT INTO q VALUES {rows}"))
            .await?;
    }
    // The transaction sees its own change in every part of the result.
    c.batch_execute("BEGIN; UPDATE q SET v = 'mine' WHERE id = 110000")
        .await?;
    let all = c.query("SELECT id, v FROM q ORDER BY id", &[]).await?;
    ensure!(all.len() as i64 == ROWS);
    for (i, row) in all.iter().enumerate() {
        ensure!(row.get::<_, i64>(0) == i as i64);
    }
    ensure!(all[110_000].get::<_, &str>(1) == "mine");
    c.batch_execute("ROLLBACK").await?;
    let text = c.simple_query("SELECT id FROM q").await?;
    ensure!(text.len() as i64 >= ROWS);
    // A client that stops reading does not disturb the next statement.
    {
        let part = c.query_raw("SELECT id FROM q", &[] as &[i64; 0]).await?;
        pin_mut!(part);
        ensure!(part.try_next().await?.is_some());
    }
    // Rows arrive while the query runs, and a client can still cancel it.
    {
        let sql = "SELECT * FROM generate_series(1, 100000000)";
        let long = c.query_raw(sql, &[] as &[i64; 0]).await?;
        pin_mut!(long);
        ensure!(long.try_next().await?.is_some());
        c.cancel_token().cancel_query(NoTls).await?;
        let read = async {
            while long.try_next().await?.is_some() {}
            Ok::<_, tokio_postgres::Error>(())
        };
        let error = timeout(Duration::from_secs(10), read).await?.unwrap_err();
        ensure!(
            error.code().is_some_and(|code| code.code() == "57014"),
            "{error:?}"
        );
    }
    // An error in the last rows arrives after the first ones.
    let late = c
        .query("SELECT 1 / (id - 119999) FROM q ORDER BY id", &[])
        .await;
    ensure!(late.is_err());
    ensure!(c.execute("DELETE FROM q WHERE id >= 5", &[]).await? as i64 == ROWS - 5);
    ensure!(c.query("SELECT id FROM q", &[]).await?.len() == 5);

    c.batch_execute(
        "CREATE TIMESERIES TABLE h (time TIMESTAMPTZ NOT NULL, topic TEXT NOT NULL, v BIGINT)
         TIME time TAGS (topic)",
    )
    .await?;
    c.batch_execute(
        "INSERT INTO h VALUES ('2025-01-01T00:00:00Z','a',1), ('2025-01-02T00:00:00Z','a',2),
         ('2025-01-02T12:00:00Z','a',3), ('2025-01-03T00:00:00Z','a',4)",
    )
    .await?;
    let cut = std::time::UNIX_EPOCH + Duration::from_secs(1_735_819_200);
    let gone = c.execute("DELETE FROM h WHERE time < $1", &[&cut]).await?;
    ensure!(gone == 2, "{gone}");
    let gone = c
        .execute("DELETE FROM h WHERE time < now() - INTERVAL '30 days'", &[])
        .await?;
    ensure!(gone == 2, "{gone}");
    Ok(())
}

#[tokio::test]
async fn wire_json_commit_kill_restart() -> Result<()> {
    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let mut server = spawn(d.path(), true)?;
    let port = addresses[3].port();
    let mut c = wait(&mut server, port).await?;
    c.batch_execute("CREATE TABLE docs (id TEXT PRIMARY KEY, raw JSON, payload JSONB, degrees DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(payload, '$.data.temperature' RETURNING DOUBLE PRECISION NULL ON ERROR)) STORED)").await?;
    let p = json!({"id":9007199254740993i64,"state":"run","data":{"temperature":22}});
    c.execute(
        r#"INSERT INTO docs (id,raw,payload) VALUES ($1,'  { "n":1, "n": 9007199254740993 } ',$2)"#,
        &[&"M7", &p],
    )
    .await?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let write = format!("http://{}/write?db=lab&precision=s", addresses[1]);
    http.post(&write)
        .body(include_str!("cluster/fixtures/readings.lp"))
        .send()
        .await?
        .error_for_status()?;
    verify(&c).await?;
    let tx = c.transaction().await?;
    let r=tx.query_one("UPDATE docs SET payload=jsonb_set(payload,'{data,temperature}','26'::jsonb) WHERE id='M7' RETURNING degrees",&[]).await?;
    ensure!(r.try_get::<_, f64>(0)? == 26.);
    let other = connect(port).await?;
    verify(&other).await?;
    tx.rollback().await?;
    if cfg!(feature = "test-controls") {
        http.post(format!("http://{}/test/compact", addresses[2]))
            .send()
            .await?
            .error_for_status()?;
    }
    c.execute("INSERT INTO docs (id) VALUES ('tail')", &[])
        .await?;
    drop(server);
    let mut server = spawn(d.path(), false)?;
    let c = wait(&mut server, port).await?;
    verify(&c).await?;
    let r = c.query_one("SELECT COUNT(*) FROM docs", &[]).await?;
    ensure!(r.try_get::<_, i64>(0)? == 2);
    Ok(())
}

async fn refuses(dir: &Path, message: &str) -> Result<()> {
    let run = tokio::process::Command::new(env!("CARGO_BIN_EXE_monsterdb"))
        .current_dir(dir)
        .args(["serve", "--config", "node.yaml"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = timeout(Duration::from_secs(10), run)
        .await
        .context("a corrupt node kept running")??;
    let stderr = String::from_utf8_lossy(&out.stderr);
    ensure!(
        !out.status.success() && stderr.contains(message),
        "expected {message}, got {stderr}"
    );
    Ok(())
}

/// Simulate loss of an otherwise valid page by mutating complete records
/// through redb in a stopped, temporary node. This tests higher-level WAL
/// checks independently of the page checksums in the underlying store.
#[tokio::test]
async fn refuse_damaged_replication_state_before_serving() -> Result<()> {
    use redb::{Database, ReadableTable, TableDefinition};
    use std::fs;
    const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
    const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let mut node = spawn(d.path(), true)?;
    let c = wait(&mut node, addresses[3].port()).await?;
    c.batch_execute("CREATE TABLE equipment(id INT PRIMARY KEY);INSERT INTO equipment VALUES(1);INSERT INTO equipment VALUES(2)").await?;
    ensure!(
        c.query_one("SELECT COUNT(*) FROM equipment", &[])
            .await?
            .get::<_, i64>(0)
            == 2
    );
    drop(c);
    sleep(Duration::from_millis(100)).await;
    drop(node);
    let dir = d.path().join("data");
    let file = dir.join("raft.redb");
    let pristine = d.path().join("copy.redb");
    fs::rename(&file, &pristine)?;
    refuses(d.path(), "without consensus metadata").await?;
    for (mode, reason) in [
        ("corrupt", "checksum"),
        ("gap", "gap in Raft log"),
        ("tail", "missing committed"),
        ("identity", "missing its storage identity"),
        ("commit", "checksum"),
    ] {
        fs::copy(&pristine, &file)?;
        {
            let db = Database::open(&file)?;
            let tx = db.begin_write()?;
            {
                let mut log = tx.open_table(LOG)?;
                let mut meta = tx.open_table(META)?;
                let index = log.last()?.unwrap().0.value();
                ensure!(index >= 2);
                match mode {
                    "gap" => {
                        log.remove(index - 1)?;
                    }
                    "tail" => {
                        log.remove(index)?;
                    }
                    "identity" => {
                        meta.remove("identity")?;
                    }
                    "commit" => {
                        meta.insert("committed", &b"partial"[..])?;
                    }
                    _ => {
                        let mut record = log.get(index)?.unwrap().value().to_vec();
                        record[0] ^= 1;
                        log.insert(index, record.as_slice())?;
                    }
                }
            }
            tx.commit()?;
        }
        refuses(d.path(), reason).await?;
    }
    fs::copy(&pristine, &file)?;
    let mut node = spawn(d.path(), false)?;
    let c = wait(&mut node, addresses[3].port()).await?;
    ensure!(
        c.query_one("SELECT COUNT(*) FROM equipment", &[])
            .await?
            .get::<_, i64>(0)
            == 2
    );
    Ok(())
}

/// Run a client command and return its standard output, or its error text.
async fn tool(
    dir: &Path,
    admin: std::net::SocketAddr,
    args: &[&str],
) -> Result<Result<String, String>> {
    let run = tokio::process::Command::new(env!("CARGO_BIN_EXE_monsterdb"))
        .current_dir(dir)
        .args(args)
        .args(["--database", "lab", "--server", &format!("http://{admin}")])
        .env_remove("MONSTERDB_TOKEN")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = timeout(Duration::from_secs(90), run).await??;
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    Ok(if out.status.success() {
        Ok(text(&out.stdout))
    } else {
        Err(text(&out.stderr))
    })
}
async fn rows(c: &Client, sql: &str) -> Result<Vec<String>> {
    Ok(c.simple_query(sql)
        .await
        .with_context(|| sql.to_owned())?
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| format!("{:?}|", r.get(i))).collect())
            }
            _ => None,
        })
        .collect())
}
fn foreign(path: &Path, columns: Vec<(&str, datafusion::arrow::array::ArrayRef)>) -> Result<()> {
    let batch = datafusion::arrow::array::RecordBatch::try_from_iter(columns)?;
    let file = std::fs::File::create(path)?;
    let mut w = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None)?;
    w.write(&batch)?;
    w.close()?;
    Ok(())
}

#[tokio::test]
async fn tables_move_between_running_servers() -> Result<()> {
    use datafusion::arrow::array::{Float64Array, Int64Array, ListArray, StringArray};
    use std::sync::Arc;
    let (a, b) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let (from, to) = (configure(a.path())?, configure(b.path())?);
    let (mut first, mut second) = (spawn(a.path(), true)?, spawn(b.path(), true)?);
    let source = wait(&mut first, from[3].port()).await?;
    let target = wait(&mut second, to[3].port()).await?;
    source
        .batch_execute(
            r#"CREATE TABLE "Odd / name" (n BIGINT, k TEXT, small INT, big UINT64, amount DECIMAL(9,2), ok BOOLEAN, r REAL, at TIMESTAMPTZ, raw JSON, doc JSONB,
                 deg DOUBLE PRECISION GENERATED ALWAYS AS (JSON_VALUE(doc, '$.t' RETURNING DOUBLE PRECISION NULL ON ERROR)) STORED, PRIMARY KEY (k, n));
               INSERT INTO "Odd / name" (n,k,small,big,amount,ok,r,at,raw,doc) VALUES
                 (9007199254740993,'ä''x',-5,18446744073709551615,'-12.30',true,'0.1','2026-01-01T00:00:00.123456789Z','  { "n":1, "n": 9007199254740993 } ','{"t":21.5}'),
                 (2,'b',NULL,NULL,NULL,NULL,NULL,NULL,NULL,'null'), (3,'b',1,0,'0',false,'-1e30','1969-12-31T23:59:59Z','null',NULL);
               CREATE TIMESERIES TABLE points (time TIMESTAMPTZ NOT NULL, site TEXT NOT NULL, unit TEXT, value DOUBLE PRECISION, note TEXT) TIME time TAGS (site, unit);
               INSERT INTO points (time,site,value,note) VALUES ('2026-01-01T00:00:00Z','x',1.5,NULL), ('2026-01-02T00:00:00Z','x',NULL,'only');
               INSERT INTO points (time,site,unit,value) VALUES ('2026-01-01T00:00:00Z','x','C',2.5);
               CREATE TABLE empty (id INT PRIMARY KEY)"#,
        )
        .await?;
    // More than one commit can hold, so the client has to split its batches.
    source.batch_execute("CREATE TABLE many (id BIGINT PRIMARY KEY, a TEXT, b BIGINT, c BIGINT, d BIGINT, e BIGINT, f BIGINT)").await?;
    for i in 0..4 {
        source
            .batch_execute(&format!("INSERT INTO many SELECT value, 'row ' || value, value, value, value, value, value FROM range({}, {})", i * 20000, (i + 1) * 20000))
            .await?;
    }
    // Writes continue during the export and are not part of its snapshot.
    let out = a.path().join("out");
    let out_text = out.to_str().unwrap();
    let export_all = ["export", "--all", "--out", out_text];
    let (exported, _) = tokio::join!(tool(a.path(), from[2], &export_all), async {
        for i in 0..20 {
            source
                .execute("INSERT INTO empty (id) VALUES ($1)", &[&i])
                .await
                .unwrap();
        }
    });
    let text = exported?.map_err(anyhow::Error::msg)?;
    ensure!(text.contains("many: 80000 rows"), "{text}");
    source.execute("DELETE FROM empty", &[]).await?;
    let mut files = std::fs::read_dir(&out)?
        .map(|f| Ok(f?.file_name().into_string().unwrap()))
        .collect::<Result<Vec<_>>>()?;
    files.sort();
    ensure!(
        files
            == [
                "Odd _ name.parquet",
                "empty.parquet",
                "many.parquet",
                "points.parquet"
            ]
            || files
                == [
                    "Odd___name.parquet",
                    "empty.parquet",
                    "many.parquet",
                    "points.parquet"
                ],
        "{files:?}"
    );
    let again = tool(a.path(), from[2], &export_all).await?.unwrap_err();
    ensure!(again.contains("already exists"), "{again}");

    let paths = files
        .iter()
        .map(|f| out.join(f).to_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let mut import = vec!["import"];
    import.extend(paths.iter().map(String::as_str));
    let text = tool(b.path(), to[2], &import)
        .await?
        .map_err(anyhow::Error::msg)?;
    ensure!(
        text.contains("points: table created") && text.contains("many: 80000 rows written"),
        "{text}"
    );
    let checks = [
        r#"SELECT * FROM "Odd / name" ORDER BY k, n"#,
        "SELECT * FROM points ORDER BY time, site, unit",
        "SELECT count(*), sum(id), sum(f), min(a), max(a) FROM many",
        "SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name <> 'x' ORDER BY table_name, ordinal_position",
    ];
    for sql in checks {
        assert_eq!(
            rows(&source, sql).await?,
            rows(&target, sql).await?,
            "{sql}"
        );
    }

    // A repeated import stops, skips or replaces.
    let points = paths
        .iter()
        .find(|p| p.ends_with("points.parquet"))
        .unwrap();
    let odd = paths.iter().find(|p| p.contains("Odd")).unwrap();
    for file in [points, odd] {
        let e = tool(b.path(), to[2], &["import", file]).await?.unwrap_err();
        ensure!(e.contains("already exists") && e.contains("23505"), "{e}");
    }
    target.batch_execute("INSERT INTO points (time,site,value,note) VALUES ('2026-01-01T00:00:00Z','x',99,'new'); UPDATE \"Odd / name\" SET small=77 WHERE n=2").await?;
    let changed = rows(&target, checks[0]).await?;
    for file in [points, odd] {
        let text = tool(b.path(), to[2], &["import", file, "--existing", "skip"])
            .await?
            .map_err(anyhow::Error::msg)?;
        ensure!(
            text.contains("0 rows written, 3 existing rows skipped"),
            "{text}"
        );
    }
    assert_eq!(rows(&target, checks[0]).await?, changed);
    for file in [points, odd] {
        tool(b.path(), to[2], &["import", file, "--existing", "replace"])
            .await?
            .map_err(anyhow::Error::msg)?;
    }
    for sql in &checks[..2] {
        assert_eq!(
            rows(&source, sql).await?,
            rows(&target, sql).await?,
            "{sql}"
        );
    }

    // A range, and a copy under another name in the same database.
    let day = a.path().join("day");
    let text = tool(
        a.path(),
        from[2],
        &[
            "export",
            "--table",
            "points",
            "--from",
            "2026-01-02",
            "--to",
            "2026-01-03",
            "--out",
            day.to_str().unwrap(),
        ],
    )
    .await?
    .map_err(anyhow::Error::msg)?;
    ensure!(text.contains("points: 1 rows"), "{text}");
    let file = day.join("points.parquet");
    tool(
        a.path(),
        from[2],
        &["import", file.to_str().unwrap(), "--table", "copy"],
    )
    .await?
    .map_err(anyhow::Error::msg)?;
    ensure!(rows(&source, "SELECT note FROM copy").await? == [r#"Some("only")|"#]);
    for (args, message) in [
        (
            vec!["export", "--table", "many", "--from", "2026-01-01"],
            "timestamp column",
        ),
        (vec!["export", "--table", "missing"], "unknown table"),
        (vec!["export"], "--all"),
    ] {
        let e = tool(day.as_path(), from[2], &args).await?.unwrap_err();
        ensure!(e.contains(message), "{e}");
    }
    ensure!(
        std::fs::read_dir(&day)?.count() == 1,
        "a failed export left a file"
    );

    // Files from other programs need an existing table and lossless values.
    let file = b.path().join("foreign.parquet");
    let path = file.to_str().unwrap().to_owned();
    let load = [
        "import",
        path.as_str(),
        "--table",
        "many",
        "--existing",
        "skip",
    ];
    let ids = |v: i64| Arc::new(Int64Array::from(vec![v]));
    foreign(
        &file,
        vec![
            ("id", ids(-1)),
            ("b", Arc::new(Float64Array::from(vec![5.0]))),
        ],
    )?;
    tool(b.path(), to[2], &load)
        .await?
        .map_err(anyhow::Error::msg)?;
    ensure!(rows(&target, "SELECT b, a FROM many WHERE id=-1").await? == [r#"Some("5")|None|"#]);
    let list =
        ListArray::from_iter_primitive::<datafusion::arrow::datatypes::Int32Type, _, _>([Some(
            vec![Some(1)],
        )]);
    for (columns, message) in [
        (
            vec![
                ("id", ids(-2) as _),
                ("b", Arc::new(Float64Array::from(vec![5.5])) as _),
            ],
            "column b",
        ),
        (vec![("id", ids(-2) as _), ("zz", ids(1) as _)], "zz"),
        (vec![("b", ids(1) as _)], "required column id"),
        (
            vec![("id", ids(-2) as _), ("a", Arc::new(list) as _)],
            "unsupported Parquet type",
        ),
        (
            vec![("id", Arc::new(StringArray::from(vec!["x"])) as _)],
            "column id",
        ),
    ] {
        foreign(&file, columns)?;
        let e = tool(b.path(), to[2], &load).await?.unwrap_err();
        ensure!(e.contains(message), "{message}: {e}");
    }
    let e = tool(b.path(), to[2], &["import", &path, "--table", "nowhere"])
        .await?
        .unwrap_err();
    ensure!(e.contains("does not exist"), "{e}");
    foreign(&file, vec![("id", ids(-1)), ("b", ids(6))])?;
    let e = tool(
        b.path(),
        to[2],
        &["import", &path, "--table", "many", "--existing", "replace"],
    )
    .await?
    .unwrap_err();
    ensure!(e.contains("lacks a"), "{e}");
    ensure!(rows(&target, "SELECT count(*) FROM many").await? == [r#"Some("80001")|"#]);

    // Imported rows are durable.
    drop(second);
    let mut second = spawn(b.path(), false)?;
    let target = wait(&mut second, to[3].port()).await?;
    assert_eq!(
        rows(&source, checks[1]).await?,
        rows(&target, checks[1]).await?
    );
    Ok(())
}

/// The log shows what other sessions ran, how it ended and what runs now.
#[tokio::test]
async fn query_log() -> Result<()> {
    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let yaml = d.path().join("node.yaml");
    let config = std::fs::read_to_string(&yaml)?;
    std::fs::write(&yaml, format!("query_log:\n  entries: 16\n{config}"))?;
    let mut server = spawn(d.path(), true)?;
    let c = wait(&mut server, addresses[3].port()).await?;
    c.batch_execute("SET application_name = 'loader'; CREATE TABLE t (id INT PRIMARY KEY)")
        .await?;
    c.execute("INSERT INTO t VALUES ($1), ($2)", &[&1i32, &2i32])
        .await?;
    c.query("SELECT id FROM t WHERE id > $1", &[&0i32]).await?;
    // One mistake each for the parser, the planner and the execution.
    ensure!(c.simple_query("SELEC 1").await.is_err());
    ensure!(c.prepare("SELECT * FROM missing").await.is_err());
    ensure!(c.simple_query("INSERT INTO t VALUES (1)").await.is_err());
    c.batch_execute("BEGIN; SELECT 1; ROLLBACK").await?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let sent: Value = http
        .post(format!("http://{}/graphql", addresses[2]))
        .json(&json!({
            "query": "mutation($i: StartQuery!) { startQuery(input: $i) { id } }",
            "variables": {"i": {"requestId": "log-test-1", "databaseId": "db-lab",
                "language": "SQL", "statement": "SELECT count(*) FROM t"}},
        }))
        .send()
        .await?
        .json()
        .await?;
    ensure!(sent["errors"].is_null(), "{sent}");
    for (path, query, ok) in [
        ("query", [("db", "lab"), ("q", "SHOW DATABASES")], true),
        (
            "api/v1/query",
            [("db", "lab"), ("query", "absent_metric")],
            true,
        ),
        ("api/v1/query", [("db", "lab"), ("query", "broken{")], false),
        // Lookups are not queries.
        ("api/v1/labels", [("db", "lab"), ("start", "0")], true),
    ] {
        let answer = http
            .get(format!("http://{}/{path}", addresses[1]))
            .query(&query)
            .header("user-agent", "Grafana/12")
            .send()
            .await?;
        ensure!(answer.status().is_success() == ok, "{path} {answer:?}");
    }
    let log = "SELECT state, row_count, parameter_count, error_code, application_name, source, language, \
               in_transaction, sql FROM monsterdb.query_log ORDER BY id";
    let expected = [
        r#""succeeded"|"2"|"2"|None|"loader"|"postgres"|"sql"|"f"|"INSERT INTO t VALUES ($1), ($2)"|"#,
        r#""succeeded"|"2"|"1"|None|"loader"|"postgres"|"sql"|"f"|"SELECT id FROM t WHERE id > $1"|"#,
        r#""failed"|None|"0"|"42601"|"loader"|"postgres"|"sql"|"f"|"SELEC 1"|"#,
        r#""failed"|None|"0"|"42P01"|"loader"|"postgres"|"sql"|"f"|"SELECT * FROM missing"|"#,
        r#""failed"|None|"0"|"23505"|"loader"|"postgres"|"sql"|"f"|"INSERT INTO t VALUES (1)"|"#,
        r#""succeeded"|"1"|"0"|None|"loader"|"postgres"|"sql"|"t"|"SELECT 1"|"#,
        r#""succeeded"|"1"|"0"|None|None|"api"|"sql"|"f"|"SELECT count(*) FROM t"|"#,
        r#""succeeded"|"1"|"0"|None|"Grafana/12"|"http"|"influxql"|"f"|"SHOW DATABASES"|"#,
        r#""succeeded"|"0"|"0"|None|"Grafana/12"|"http"|"promql"|"f"|"absent_metric"|"#,
        r#""failed"|None|"0"|"42601"|"Grafana/12"|"http"|"promql"|"f"|"broken{"|"#,
    ];
    let other = connect(addresses[3].port()).await?;
    let mut seen = vec![];
    // The API answers before its statement has finished.
    for _ in 0..20 {
        seen = rows(&other, log).await?;
        if seen.iter().any(|r| r == &with_some(expected[6])) {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let mut rest = seen.iter();
    for line in expected {
        let line = with_some(line);
        ensure!(rest.any(|r| *r == line), "missing {line} in {seen:#?}");
    }
    let last = seen.last().context("empty log")?;
    ensure!(last.starts_with(r#"Some("running")"#), "{last}");
    let row = other
        .query_one(
            "SELECT count(*), min(duration_ms) >= 0, bool_and(client_address LIKE '127.0.0.1:%' OR source = 'api') \
             FROM monsterdb.query_log",
            &[],
        )
        .await?;
    ensure!(row.get::<_, i64>(0) == 16, "{row:?}");
    ensure!(row.get::<_, bool>(1) && row.get::<_, bool>(2), "{row:?}");
    // Nothing survives a restart.
    drop(server);
    let mut server = spawn(d.path(), false)?;
    let c = wait(&mut server, addresses[3].port()).await?;
    ensure!(rows(&c, log).await?.len() == 1);
    Ok(())
}
fn with_some(line: &str) -> String {
    line.trim_end_matches('|')
        .split('|')
        .map(|v| match v {
            "None" => "None|".to_owned(),
            v => format!("Some({v})|"),
        })
        .collect()
}

/// Time series beyond the memory limit survive killed processes, a start with a
/// lower limit and a backup.
#[tokio::test]
async fn sliced_history_survives_crashes_and_backup() -> Result<()> {
    let d = tempfile::tempdir()?;
    let addresses = configure(d.path())?;
    let path = d.path().join("node.yaml");
    let original = std::fs::read_to_string(&path)?;
    let mut server = spawn(d.path(), true)?;
    let port = addresses[3].port();
    let mut c = wait(&mut server, port).await?;
    let http = reqwest::Client::builder().no_proxy().build()?;
    let write = format!("http://{}/write?db=lab&precision=s", addresses[1]);
    let send = async |body: String| -> Result<()> {
        // A full index answers with 503. Nothing was written then.
        for _ in 0..30 {
            let r = http.post(&write).body(body.clone()).send().await?;
            if r.status().as_u16() != 503 {
                r.error_for_status()?;
                return Ok(());
            }
            sleep(Duration::from_millis(200)).await;
        }
        anyhow::bail!("index stays full")
    };
    let index = async || -> Result<u64> {
        let query = json!({"query": "{ cluster { nodes { latest { indexBytes } } } }"});
        let url = format!("http://{}/graphql", addresses[2]);
        let r = http.post(url).json(&query).send().await?;
        let v: serde_json::Value = r.json().await?;
        let bytes = v["data"]["cluster"]["nodes"][0]["latest"]["indexBytes"].as_str();
        Ok(bytes.unwrap_or("18446744073709551615").parse()?)
    };
    let batch = |round: usize| -> String {
        (0..500)
            .map(|i| format!("m,k=k{} v={}i {}\n", i % 9, 1, round * 500 + i))
            .collect()
    };
    let check = async |c: &Client, rounds: usize| -> Result<()> {
        let sql = "SELECT count(*), sum(v)::bigint, count(DISTINCT time) FROM m WHERE k <> 'late'";
        let r = c.query_one(sql, &[]).await?;
        let n = (rounds * 500) as i64;
        ensure!(
            r.try_get::<_, i64>(0)? == n,
            "{} of {n}",
            r.try_get::<_, i64>(0)?
        );
        ensure!(r.try_get::<_, i64>(1)? == n);
        ensure!(r.try_get::<_, i64>(2)? == n);
        Ok(())
    };
    let mut rounds = 0;
    while rounds < 16 {
        send(batch(rounds)).await?;
        rounds += 1;
    }
    // The next start must move existing rows out of the index.
    drop(c);
    drop(server);
    let limit = "  data_dir: data\n  index_memory_bytes: 1048576\n  checkpoint_seconds: 1\n";
    std::fs::write(&path, original.replace("  data_dir: data\n", limit))?;
    server = spawn(d.path(), false)?;
    c = wait(&mut server, port).await?;
    check(&c, rounds).await?;
    for crash in 0..5 {
        for _ in 0..8 {
            send(batch(rounds)).await?;
            rounds += 1;
        }
        // A stored point again and a new late one.
        let time = 3 + crash * 900;
        send(format!(
            "m,k=k{} v=1i {time}\nm,k=late v=5i {crash}",
            time % 500 % 9
        ))
        .await?;
        sleep(Duration::from_millis(crash as u64 * 150)).await;
        drop(c);
        drop(server);
        server = spawn(d.path(), false)?;
        c = wait(&mut server, port).await?;
        check(&c, rounds).await?;
    }
    timeout(Duration::from_secs(20), async {
        while index().await? > 1 << 20 {
            sleep(Duration::from_millis(200)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    check(&c, rounds).await?;

    let url = format!("http://{}/cluster/backup", addresses[2]);
    let pack = http
        .post(url)
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let file = d.path().join("backup.mdbpack");
    std::fs::write(&file, pack)?;
    let other = tempfile::tempdir()?;
    let addresses = configure(other.path())?;
    let yaml = other.path().join("node.yaml");
    let config = std::fs::read_to_string(&yaml)?;
    std::fs::write(yaml, config.replace("standalone-process", "restored"))?;
    let status = Command::new(env!("CARGO_BIN_EXE_monsterdb"))
        .current_dir(other.path())
        .args(["restore", "--config", "node.yaml", "--backup"])
        .arg(&file)
        .status()?;
    ensure!(status.success());
    let mut restored = spawn(other.path(), false)?;
    let c = wait(&mut restored, addresses[3].port()).await?;
    check(&c, rounds).await?;
    let late = c
        .query_one("SELECT count(*) FROM m WHERE k='late'", &[])
        .await?;
    ensure!(late.try_get::<_, i64>(0)? == 5);
    Ok(())
}
