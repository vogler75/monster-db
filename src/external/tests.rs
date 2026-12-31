use super::Files;
use crate::{
    auth::Identity,
    config::{Access, Config},
    engine::{Applied, Command, DatabaseImage, Image, State},
    error::Result,
    sql::session::{Backend, Session},
    value::Value,
};
use datafusion::arrow::array::{Int16Array, RecordBatch};
use futures::TryStreamExt;
use parking_lot::Mutex;
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use std::{
    fs::{self, File},
    path::Path,
    sync::Arc,
};

const CREATE: &str = "CREATE EXTERNAL TABLE weather STORED AS PARQUET LOCATION 'weather.parquet'";
const SELECT: &str = "SELECT reading FROM weather";
const DROP: &str = "DROP TABLE weather";

struct Lab(Mutex<State>);

#[async_trait::async_trait]
impl Backend for Lab {
    async fn read(&self) -> Result<Arc<State>> {
        Ok(Arc::new(self.0.lock().clone()))
    }
    async fn commit(&self, command: Command) -> Result<Applied> {
        let mut state = self.0.lock();
        let index = state.index + 1;
        state.apply(&command, index)
    }
}

fn write(path: &Path, value: i16) {
    let batch =
        RecordBatch::try_from_iter([("reading", Arc::new(Int16Array::from(vec![value])) as _)])
            .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn lab(root: &Path) -> Lab {
    let path = root.join("node.yaml");
    fs::write(&path, include_str!("../../examples/standalone.yaml")).unwrap();
    let mut cfg = Config::load(&path).unwrap();
    let files = root.join("files");
    fs::create_dir(&files).unwrap();
    write(&files.join("weather.parquet"), 7);
    cfg.external_dir = Some(files);
    let mut state = State::initial("lab");
    state.attach_external(&Files::new(&cfg));
    Lab(Mutex::new(state))
}

#[tokio::test]
async fn administrators_define_and_readers_query() {
    let tmp = tempfile::tempdir().unwrap();
    let db = lab(tmp.path());
    let mut admin = Session::new("lab", "admin");
    let mut clients = [Access::Reader, Access::Writer].map(|role| {
        Session::for_identity(
            "lab",
            &Identity {
                id: "client".into(),
                role,
                databases: vec!["lab".into()],
            },
        )
    });
    for s in &mut clients {
        assert_eq!(s.simple(&db, CREATE).await.unwrap_err().code, "42501");
    }
    admin.simple(&db, CREATE).await.unwrap();
    for s in &mut clients {
        assert_eq!(s.simple(&db, SELECT).await.unwrap().rows, [[Value::Int(7)]]);
        assert_eq!(s.simple(&db, DROP).await.unwrap_err().code, "42501");
    }
    assert_eq!(
        clients[1]
            .simple(&db, "DELETE FROM weather")
            .await
            .unwrap_err()
            .code,
        "25006"
    );
    admin.simple(&db, DROP).await.unwrap();
    assert!(tmp.path().join("files/weather.parquet").is_file());
}

#[tokio::test]
async fn checkpoint_and_fingerprint_are_independent_of_mount() {
    let tmp = tempfile::tempdir().unwrap();
    let db = lab(tmp.path());
    let mut session = Session::new("lab", "admin");
    session.simple(&db, CREATE).await.unwrap();
    let state = db.read().await.unwrap();
    let hash = state.fingerprint().unwrap();
    fs::rename(tmp.path().join("files"), tmp.path().join("offline")).unwrap();
    let (_, mut image) = state.checkpoint(tmp.path(), false).unwrap();
    assert_eq!(state.files().count(), 0);
    let encoded = rmp_serde::to_vec(&image).unwrap();
    let loaded: Image = rmp_serde::from_slice(&encoded).unwrap();
    let loaded = loaded.load(tmp.path()).unwrap();
    assert_eq!(loaded.fingerprint().unwrap(), hash);
    let copy = Lab(Mutex::new(loaded));
    assert!(
        session
            .simple(&copy, SELECT)
            .await
            .unwrap_err()
            .message
            .contains("not configured")
    );
    session.simple(&copy, DROP).await.unwrap();
    assert!(copy.0.lock().database("lab").unwrap().external.is_empty());
    let t = image.databases[0].external.get_mut("weather").unwrap();
    Arc::make_mut(t).identity.footer[0] ^= 1;
    assert_ne!(image.load(tmp.path()).unwrap().fingerprint().unwrap(), hash);

    // DatabaseImage used to end with sequences. Keep that encoding when no
    // external definitions exist, including the empty graphs field before it.
    let mut d = image.databases.pop().unwrap();
    d.sequences.insert("old".into(), Default::default());
    let old = rmp_serde::to_vec(&(
        d.name,
        d.revision,
        d.tables,
        d.views,
        d.influx,
        d.sql_views,
        d.graphs,
        d.sequences,
    ))
    .unwrap();
    let d: DatabaseImage = rmp_serde::from_slice(&old).unwrap();
    assert!(d.external.is_empty());
    assert_eq!(rmp_serde::to_vec(&d).unwrap(), old);
}

#[tokio::test]
async fn rename_cannot_mix_versions_or_reuse_stale_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let db = lab(tmp.path());
    let state = db.read().await.unwrap();
    let files = &state.database("lab").unwrap().files;
    let def = files.define("weather", "weather.parquet").await.unwrap();
    let path = tmp.path().join("files/weather.parquet");
    let replacement = tmp.path().join("replacement.parquet");
    write(&replacement, 8);
    let modified = path.metadata().unwrap().modified().unwrap();
    File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    assert_eq!(
        path.metadata().unwrap().len(),
        replacement.metadata().unwrap().len()
    );
    let stream = files.read(
        def.location.clone(),
        Some(def.identity.clone()),
        move |open, send| {
            fs::rename(replacement, path).unwrap();
            let mut reader =
                ParquetRecordBatchReaderBuilder::new_with_metadata(open.file, open.metadata)
                    .build()
                    .unwrap();
            let batch = reader.next().unwrap().unwrap();
            send(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .unwrap()
                    .value(0),
            );
            Ok(())
        },
    );
    let result: Vec<i16> = stream.try_collect().await.unwrap();
    assert_eq!(result, [7]);
    assert_eq!(
        files
            .status(def.location.clone(), def.identity.clone())
            .await,
        "MISMATCH"
    );
}

#[tokio::test]
async fn refuse_lexical_and_linked_overlaps() {
    let tmp = tempfile::tempdir().unwrap();
    let db = lab(tmp.path());
    let mut s = Session::new("lab", "admin");
    for path in [
        "../secret",
        "a/../secret",
        "/rooted",
        "C:/file",
        "a\\b",
        "s3://bucket",
        "x:stream",
        "a/./b",
        "a//b",
    ] {
        let sql = CREATE.replace("weather.parquet", path);
        assert!(
            s.simple(&db, &sql)
                .await
                .unwrap_err()
                .message
                .contains("relative file path")
        );
    }
    let root = tmp.path().join("files");
    let config = tmp.path().join("node.yaml");
    let mut cfg = Config::load(&config).unwrap();
    cfg.external_dir = Some(root.clone());
    cfg.export_dir = Some(root.join("out"));
    assert!(cfg.validate().is_err());
    #[cfg(unix)]
    {
        let alias = tmp.path().join("alias");
        std::os::unix::fs::symlink(&root, &alias).unwrap();
        cfg.export_dir = Some(alias);
        let files = Files::new(&cfg);
        assert!(
            files
                .define("weather", "weather.parquet")
                .await
                .unwrap_err()
                .message
                .contains("separate")
        );
    }
}
