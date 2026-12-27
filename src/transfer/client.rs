//! The export and import commands. They only talk HTTP to a running server and
//! never open its data directory.
use super::{DEFINITION, Definition, Existing, MAX_UPLOAD, PARQUET};
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::RecordBatch;
use futures::StreamExt;
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use reqwest::{Client, RequestBuilder, Url};
use serde_json::Value as J;
use std::{
    collections::HashSet,
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(clap::Args, Debug)]
pub struct Connection {
    /// Management address of the running server, the one that serves the console.
    #[arg(
        long,
        default_value = "http://127.0.0.1:8089",
        env = "MONSTERDB_SERVER"
    )]
    server: Url,
    /// Database that holds the tables.
    #[arg(long)]
    database: String,
    /// Account name. The password comes from MONSTERDB_PASSWORD or a prompt.
    /// Set MONSTERDB_TOKEN instead to use an access token.
    #[arg(long)]
    user: Option<String>,
    /// PEM file with the authority that signed the server certificate.
    #[arg(long)]
    ca: Option<PathBuf>,
}

#[derive(clap::Args, Debug)]
#[command(group(clap::ArgGroup::new("tables").required(true).args(["table", "all"])))]
pub struct ExportArgs {
    #[command(flatten)]
    connection: Connection,
    /// Table to export. Repeat for several.
    #[arg(long)]
    table: Vec<String>,
    /// Export every table of the database, each from its own snapshot.
    #[arg(long)]
    all: bool,
    /// Directory for the files, one per table. Existing files are never replaced.
    #[arg(long, default_value = ".")]
    out: PathBuf,
    /// Inclusive start as a UTC date or timestamp.
    #[arg(long, conflicts_with = "all")]
    from: Option<String>,
    /// Exclusive end as a UTC date or timestamp.
    #[arg(long, conflicts_with = "all")]
    to: Option<String>,
    /// Timestamp column for the range of a relational table.
    #[arg(long, conflicts_with = "all")]
    time_column: Option<String>,
}

#[derive(clap::Args, Debug)]
pub struct ImportArgs {
    #[command(flatten)]
    connection: Connection,
    /// Parquet files to load, in this order.
    #[arg(required = true)]
    files: Vec<PathBuf>,
    /// Destination table. Defaults to the table name stored in an exported file.
    #[arg(long)]
    table: Option<String>,
    /// What to do with rows whose key is already stored.
    #[arg(long, value_enum, default_value_t)]
    existing: Existing,
}

/// An error reported by the server. Others are transport errors.
#[derive(Debug, thiserror::Error)]
#[error("{message} ({code})")]
struct Refused {
    status: u16,
    code: String,
    message: String,
}

enum Login {
    Local,
    Token(String),
    Password(String, String),
}
struct Api {
    client: Client,
    server: Url,
    database: String,
    login: Login,
}
impl Api {
    fn new(c: Connection) -> Result<Self> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        ensure!(
            matches!(c.server.scheme(), "http" | "https"),
            "the server address must start with http:// or https://"
        );
        let mut client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10));
        if let Some(path) = &c.ca {
            let pem =
                std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
            for cert in reqwest::Certificate::from_pem_bundle(&pem)? {
                client = client.add_root_certificate(cert);
            }
        }
        let login = match (c.user, std::env::var("MONSTERDB_TOKEN").ok()) {
            (Some(user), _) => {
                let password = match std::env::var("MONSTERDB_PASSWORD") {
                    Ok(p) => p,
                    Err(_) => rpassword::prompt_password(format!("Password for {user}: "))
                        .context("cannot ask for the password, set MONSTERDB_PASSWORD")?,
                };
                Login::Password(user, password)
            }
            (None, Some(token)) => Login::Token(token),
            (None, None) => Login::Local,
        };
        Ok(Self {
            client: client.build()?,
            server: c.server,
            database: c.database,
            login,
        })
    }
    fn authorize(&self, r: RequestBuilder) -> RequestBuilder {
        let r = r.query(&[("db", &self.database)]);
        match &self.login {
            Login::Local => r,
            Login::Token(t) => r.bearer_auth(t),
            Login::Password(user, password) => r.basic_auth(user, Some(password)),
        }
    }
    fn get(&self, path: &str) -> Result<RequestBuilder> {
        Ok(self.authorize(self.client.get(self.server.join(path)?)))
    }
    fn post(&self, path: &str) -> Result<RequestBuilder> {
        Ok(self.authorize(self.client.post(self.server.join(path)?)))
    }
    async fn send(&self, r: RequestBuilder) -> Result<reqwest::Response> {
        let r = r
            .send()
            .await
            .with_context(|| format!("no answer from the server at {}", self.server))?;
        let status = r.status();
        if status.is_success() {
            return Ok(r);
        }
        let text = r.text().await.unwrap_or_default();
        let body = serde_json::from_str::<J>(&text).unwrap_or_default();
        let message = match body["error"].as_str() {
            Some(m) => m.to_owned(),
            None if status == 404 => {
                "this address does not offer table transfers. Use the management address of a server with the same version".into()
            }
            None if text.is_empty() => status.to_string(),
            None => text.chars().take(500).collect(),
        };
        Err(Refused {
            status: status.as_u16(),
            code: body["code"].as_str().unwrap_or(status.as_str()).to_owned(),
            message,
        }
        .into())
    }
    async fn tables(&self) -> Result<Vec<String>> {
        let body: J = self.send(self.get("/tables/list")?).await?.json().await?;
        Ok(serde_json::from_value(body["tables"].clone())?)
    }
}

/// Table names are free text. Keep only characters that are safe in any file name.
fn file_name(table: &str, used: &mut HashSet<String>) -> String {
    let safe = table
        .chars()
        .take(100)
        .map(|c| match c {
            c if c.is_alphanumeric() || matches!(c, '-' | '_') => c,
            '.' => '.',
            _ => '_',
        })
        .collect::<String>();
    let safe = safe.trim_start_matches('.').to_owned();
    let mut name = safe.clone();
    // Compare without case, as some file systems do.
    for i in 2.. {
        if !name.is_empty() && used.insert(name.to_lowercase()) {
            break;
        }
        name = format!("{safe}-{i}");
    }
    name + ".parquet"
}

pub async fn export(args: ExportArgs) -> Result<()> {
    let api = Api::new(args.connection)?;
    let tables = if args.all {
        api.tables().await?
    } else {
        args.table.clone()
    };
    if tables.is_empty() {
        println!("Database {} has no tables", api.database);
        return Ok(());
    }
    std::fs::create_dir_all(&args.out)
        .with_context(|| format!("cannot create {}", args.out.display()))?;
    let mut used = HashSet::new();
    let targets = tables
        .into_iter()
        .map(|t| (args.out.join(file_name(&t, &mut used)), t))
        .collect::<Vec<_>>();
    // Check all names first instead of stopping halfway.
    for (path, _) in &targets {
        ensure!(!path.exists(), "{} already exists", path.display());
    }
    for (path, table) in targets {
        let mut request = api.get("/tables/export")?.query(&[("table", &table)]);
        for (key, value) in [
            ("from", &args.from),
            ("to", &args.to),
            ("time", &args.time_column),
        ] {
            if let Some(v) = value {
                request = request.query(&[(key, v)]);
            }
        }
        let started = Instant::now();
        let (rows, bytes) = download(&api, request, &path)
            .await
            .with_context(|| format!("exporting {table} failed"))?;
        println!(
            "{table}: {rows} rows, {:.1} MiB in {:.1} s to {}",
            bytes as f64 / f64::from(1 << 20),
            started.elapsed().as_secs_f64(),
            path.display()
        );
    }
    Ok(())
}
async fn download(api: &Api, request: RequestBuilder, path: &Path) -> Result<(i64, u64)> {
    let response = api.send(request).await?;
    let dir = path.parent().unwrap_or(Path::new("."));
    // Appears under its name only when complete. Dropped on every error.
    let mut file = tempfile::Builder::new()
        .prefix(".monsterdb-export-")
        .tempfile_in(dir)?;
    let mut bytes = 0;
    let mut progress = Progress::new();
    let mut stream = response.bytes_stream();
    while let Some(part) = stream.next().await {
        let part =
            part.context("the server stopped sending, its log contains the reason. No file kept")?;
        file.write_all(&part)?;
        bytes += part.len() as u64;
        progress.show(|| format!("{:.1} MiB received", bytes as f64 / f64::from(1 << 20)));
    }
    progress.clear();
    let rows = ParquetRecordBatchReaderBuilder::try_new(file.reopen()?)
        .context("the received file is incomplete")?
        .metadata()
        .file_metadata()
        .num_rows();
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok((rows, bytes))
}

/// A line that is updated in place, only on a terminal.
struct Progress {
    last: Instant,
    enabled: bool,
}
impl Progress {
    fn new() -> Self {
        Self {
            last: Instant::now(),
            enabled: std::io::IsTerminal::is_terminal(&std::io::stderr()),
        }
    }
    fn show(&mut self, text: impl FnOnce() -> String) {
        if self.enabled && self.last.elapsed() > Duration::from_millis(500) {
            self.last = Instant::now();
            eprint!("\r{:<70}", text());
        }
    }
    fn clear(&self) {
        if self.enabled {
            eprint!("\r{:70}\r", "");
        }
    }
}

struct Input {
    path: PathBuf,
    table: String,
    definition: Option<Definition>,
}
fn inspect(path: PathBuf, table: Option<&str>) -> Result<Input> {
    let file = File::open(&path).with_context(|| format!("cannot open {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("{} is not a readable Parquet file", path.display()))?;
    let definition = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|m| m.iter().find(|m| m.key == DEFINITION))
        .and_then(|m| m.value.as_deref())
        .map(serde_json::from_str::<Definition>)
        .transpose()
        .with_context(|| format!("unknown table definition in {}", path.display()))?;
    let table = match (table, &definition) {
        (Some(t), _) => t.to_owned(),
        (None, Some(d)) => d.table.name.clone(),
        _ => bail!("{} does not name its table, add --table", path.display()),
    };
    Ok(Input {
        path,
        table,
        definition,
    })
}

pub async fn import(args: ImportArgs) -> Result<()> {
    // Read every footer before the first change.
    let inputs = args
        .files
        .into_iter()
        .map(|f| inspect(f, args.table.as_deref()))
        .collect::<Result<Vec<_>>>()?;
    let api = Api::new(args.connection)?;
    let mut tables = api.tables().await?.into_iter().collect::<HashSet<_>>();
    if let Some(i) = inputs
        .iter()
        .find(|i| !tables.contains(&i.table) && i.definition.is_none())
    {
        bail!(
            "table {} does not exist. Create it first, {} was not exported by MonsterDB",
            i.table,
            i.path.display()
        );
    }
    for input in inputs {
        if !tables.contains(&input.table)
            && let Some(definition) = &input.definition
        {
            let request = api
                .post("/tables/create")?
                .query(&[("table", &input.table)])
                .json(definition);
            api.send(request)
                .await
                .with_context(|| format!("creating table {} failed", input.table))?;
            println!("{}: table created", input.table);
            tables.insert(input.table.clone());
        }
        upload(&api, &input, args.existing).await?;
    }
    Ok(())
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

#[derive(Default)]
struct Total {
    written: u64,
    skipped: u64,
}
async fn upload(api: &Api, input: &Input, existing: Existing) -> Result<()> {
    let started = Instant::now();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&input.path)?)?;
    let rows = reader.metadata().file_metadata().num_rows();
    let mut progress = Progress::new();
    let mut total = Total::default();
    let mut done = 0;
    // One commit holds 16 MiB of decoded rows. Learn what fits from refusals.
    let mut size = 50_000;
    for batch in reader.with_batch_size(size).build()? {
        let batch = batch
            .with_context(|| format!("{} is damaged after row {done}", input.path.display()))?;
        let mut start = 0;
        while start < batch.num_rows() {
            let len = size.min(batch.num_rows() - start);
            let sent = send_rows(api, input, existing, &batch.slice(start, len)).await;
            let answer = match sent {
                Err(e)
                    if len > 1 && e.downcast_ref::<Refused>().is_some_and(|r| r.status == 413) =>
                {
                    size = len.div_ceil(2);
                    continue;
                }
                sent => sent.with_context(|| {
                    format!(
                        "importing {} stopped at row {}. {done} rows before it were processed",
                        input.path.display(),
                        done + 1
                    )
                })?,
            };
            // A repeated request was committed before its answer got lost.
            total.skipped += answer["skipped"].as_u64().unwrap_or(0);
            total.written += answer["written"].as_u64().unwrap_or(len as u64);
            start += len;
            done += len;
            progress.show(|| format!("{}: {done} of {rows} rows", input.table));
        }
    }
    progress.clear();
    let skipped = match total.skipped {
        0 => String::new(),
        n => format!(", {n} existing rows skipped"),
    };
    println!(
        "{}: {} rows written{skipped} in {:.1} s from {}",
        input.table,
        total.written,
        started.elapsed().as_secs_f64(),
        input.path.display()
    );
    Ok(())
}
async fn send_rows(api: &Api, input: &Input, existing: Existing, batch: &RecordBatch) -> Result<J> {
    let body = bytes::Bytes::from(encode(batch)?);
    if body.len() > MAX_UPLOAD {
        return Err(Refused {
            status: 413,
            code: "54000".into(),
            message: "one row exceeds the upload limit".into(),
        }
        .into());
    }
    let existing = serde_json::to_value(existing)?;
    let mut key = uuid::Uuid::new_v4().to_string();
    let mut attempt = 0;
    loop {
        let request = api
            .post("/tables/import")?
            .query(&[
                ("table", input.table.as_str()),
                ("existing", existing.as_str().unwrap_or_default()),
            ])
            .header("content-type", PARQUET)
            .header("idempotency-key", &key)
            .timeout(Duration::from_secs(300))
            .body(body.clone());
        let error = match api.send(request).await {
            Ok(r) => return Ok(r.json().await?),
            Err(e) => e,
        };
        attempt += 1;
        match error.downcast_ref::<Refused>() {
            // The outcome of a conflict is remembered, so ask under a new key.
            Some(r) if r.code == "40001" => key = uuid::Uuid::new_v4().to_string(),
            Some(r) if r.status != 503 => return Err(error),
            // Busy, electing a leader or no answer. The key prevents a second write.
            _ => (),
        }
        if attempt == 6 {
            return Err(error);
        }
        tokio::time::sleep(Duration::from_millis(250 << attempt)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names() {
        let mut used = HashSet::new();
        let mut name = |t: &str| file_name(t, &mut used);
        assert_eq!(name("PV.Calc.FlowWatt"), "PV.Calc.FlowWatt.parquet");
        assert_eq!(name("pv.calc.flowwatt"), "pv.calc.flowwatt-2.parquet");
        assert_eq!(name("a/b"), "a_b.parquet");
        assert_eq!(name("a\\b"), "a_b-2.parquet");
        assert_eq!(name("../x"), "_x.parquet");
        assert_eq!(name(".."), "-2.parquet");
    }
}
