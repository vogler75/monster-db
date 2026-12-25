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
