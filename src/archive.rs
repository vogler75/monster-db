//! Optional, immutable, operator-provisioned SQL archive. Never accept paths from SQL.
//! Only the manifest is authoritative. The native Raft state machine is unchanged.
use crate::{
    engine::Database,
    schema::{Column, Role, Schema, validate_name},
    sql::provider::CountedScan,
    table::Table,
    value::Kind,
};
use datafusion::{
    arrow::{
        array::{RecordBatch, RecordBatchOptions},
        datatypes::SchemaRef,
    },
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result, ScalarValue, stats::Precision},
    execution::TaskContext,
    logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType},
    physical_plan::{
        ExecutionPlan, SendableRecordBatchStream,
        stream::RecordBatchReceiverStream,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder as Reader};
use serde::Deserialize;
use std::{
    collections::HashSet,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mount {
    database: String,
    table: String,
}
#[derive(Debug, Deserialize)]
struct Entry {
    file: String,
    rows: usize,
    local: (u64, u64),
    min_ns: Option<i64>,
    max_ns: Option<i64>,
}
#[derive(Debug)]
struct Part {
    path: PathBuf,
    info: Entry,
    modified: std::time::SystemTime,
}
#[derive(Debug)]
pub struct Archive {
    database: String,
    pub catalog: Table,
    pub bytes: u64,
    pub files: usize,
    schema: SchemaRef,
    parts: Arc<Vec<Part>>,
}
static MOUNT: OnceLock<Arc<Archive>> = OnceLock::new();
pub fn install(root: &Path) -> anyhow::Result<()> {
    MOUNT
        .set(Arc::new(Archive::open(root)?))
        .map_err(|_| anyhow::anyhow!("duplicate archive"))
}
pub fn mounted(db: &Database) -> Option<&'static Arc<Archive>> {
    MOUNT.get().filter(|a| {
        a.database == db.name
            && !db.tables.contains_key(&a.catalog.schema.name)
            && !db.external.contains_key(&a.catalog.schema.name)
    })
}
impl Archive {
    pub(crate) fn segments(&self) -> impl Iterator<Item = crate::table::SegmentInfo> {
        self.parts.iter().map(|part| {
            let info = &part.info;
            crate::table::SegmentInfo {
                file_name: info.file.clone(),
                source: "archive",
                rows: info.rows,
                bytes: info.local.0,
                bounds: info.min_ns.zip(info.max_ns),
                pack: None,
            }
        })
    }

    /// Open a listed part. Names are matched against the manifest, never joined to a path.
    pub(crate) fn part(&self, name: &str) -> crate::error::Result<Option<File>> {
        use crate::error::Error;
        let Some(part) = self.parts.iter().find(|p| p.info.file == name) else {
            return Ok(None);
        };
        let file = File::open(&part.path).map_err(Error::internal)?;
        let meta = file.metadata().map_err(Error::internal)?;
        if meta.len() != part.info.local.0 || meta.modified().ok() != Some(part.modified) {
            return Err(Error::internal("archive file changed"));
        }
        Ok(Some(file))
    }

    fn open(root: &Path) -> anyhow::Result<Self> {
        let mount: Mount = serde_json::from_slice(&fs::read(root.join("mount.json"))?)?;
        validate_name(&mount.database)?;
        validate_name(&mount.table)?;
        let entries: Vec<Entry> = serde_json::from_slice(&fs::read(root.join("manifest.json"))?)?;
        let root = root.join("parts").canonicalize()?;
        let mut parts = Vec::new();
        let mut seen = HashSet::new();
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut schema = None;
        for info in entries {
            anyhow::ensure!(
                info.file.ends_with(".parquet")
                    && info
                        .file
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)),
                "invalid archive file"
            );
            let path = root.join(&info.file).canonicalize()?;
            anyhow::ensure!(
                path.parent() == Some(&root) && seen.insert(path.clone()),
                "invalid or duplicate path"
            );
            let f = File::open(&path)?;
            let meta = f.metadata()?;
            let reader = Reader::try_new(f)?;
            anyhow::ensure!(
                meta.len() == info.local.0
                    && reader.metadata().file_metadata().num_rows() == info.rows as i64,
                "invalid size or count for {}",
                info.file
            );
            anyhow::ensure!(
                meta.modified()?
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos()
                    == u128::from(info.local.1),
                "modified archive part {}",
                info.file
            );
            let expected = schema.get_or_insert_with(|| reader.schema().clone());
            anyhow::ensure!(
                expected == reader.schema(),
                "incompatible schema for {}",
                info.file
            );
            rows = rows
                .checked_add(info.rows as u64)
                .ok_or_else(|| anyhow::anyhow!("row total overflow"))?;
            bytes = bytes
                .checked_add(meta.len())
                .ok_or_else(|| anyhow::anyhow!("byte total overflow"))?;
            parts.push(Part {
                path,
                info,
                modified: meta.modified()?,
            });
        }
        let schema = schema.ok_or_else(|| anyhow::anyhow!("empty archive"))?;
        let mut columns = Vec::new();
        for field in schema.fields() {
            let kind = Kind::from_field(field);
            anyhow::ensure!(
                &kind.arrow() == field.data_type(),
                "unsupported archive type"
            );
            let mut column = Column::new(field.name(), kind, Role::Attribute);
            column.nullable = field.is_nullable();
            columns.push(column);
        }
        // Discovery only. An archive has no unique key and never enters a Raft snapshot.
        let mut catalog = Table::new(Schema {
            id: format!("archive-{}-{}", mount.database, mount.table),
            name: mount.table,
            series: false,
            columns,
            primary: vec![],
            revision: 1,
            extras: Default::default(),
        });
        catalog.rows = rows;
        Ok(Self {
            database: mount.database,
            catalog,
            files: parts.len(),
            bytes,
            schema,
            parts: Arc::new(parts),
        })
    }
}
#[async_trait::async_trait]
impl TableProvider for Archive {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut start = i64::MIN;
        let mut end = i64::MAX;
        for filter in filters {
            if let Expr::BinaryExpr(e) = filter
                && let (
                    Expr::Column(c),
                    Expr::Literal(ScalarValue::TimestampNanosecond(Some(t), _), _),
                ) = (e.left.as_ref(), e.right.as_ref())
                && c.name == "time"
            {
                match e.op {
                    Operator::Gt | Operator::GtEq => start = start.max(*t),
                    Operator::Lt | Operator::LtEq => end = end.min(*t),
                    Operator::Eq => {
                        start = start.max(*t);
                        end = end.min(*t);
                    }
                    _ => (),
                }
            }
        }
        let cols = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&cols)?);
        let mut groups = [vec![], vec![]];
        let mut rows = 0usize;
        for (i, p) in self.parts.iter().enumerate() {
            if p.info.rows > 0
                && p.info.max_ns.is_none_or(|x| x >= start)
                && p.info.min_ns.is_none_or(|x| x <= end)
            {
                groups[i % 2].push(i);
                rows = rows.saturating_add(p.info.rows);
            }
        }
        let streams = groups
            .into_iter()
            .map(|indices| {
                Arc::new(Scan {
                    parts: self.parts.clone(),
                    indices,
                    cols: cols.clone(),
                    schema: schema.clone(),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let scan = StreamingTableExec::try_new(
            schema,
            streams,
            None,
            [],
            false,
            if filters.is_empty() { limit } else { None },
        )?;
        Ok(Arc::new(CountedScan::new(scan, Precision::Inexact(rows))))
    }
}
#[derive(Clone, Debug)]
struct Scan {
    parts: Arc<Vec<Part>>,
    indices: Vec<usize>,
    cols: Vec<usize>,
    schema: SchemaRef,
}
impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut stream = RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = stream.tx();
        let Self {
            parts,
            indices,
            cols,
            schema,
        } = self.clone();
        stream.spawn_blocking(move || {
            for i in indices {
                if tx.is_closed() {
                    break;
                }
                let p = &parts[i];
                let file = File::open(&p.path)?;
                let meta = file.metadata()?;
                if meta.len() != p.info.local.0 || meta.modified()? != p.modified {
                    return Err(DataFusionError::Execution(
                        "archive file changed, reload the snapshot".into(),
                    ));
                }
                if cols.is_empty() {
                    // Bound projections of literals and other expressions that need no source fields.
                    for start in (0..p.info.rows).step_by(65536) {
                        let opts = RecordBatchOptions::new()
                            .with_row_count(Some((p.info.rows - start).min(65536)));
                        let batch =
                            RecordBatch::try_new_with_options(schema.clone(), vec![], &opts)?;
                        if tx.blocking_send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                    }
                    continue;
                }
                let reader =
                    Reader::try_new(file).map_err(|e| DataFusionError::External(Box::new(e)))?;
                let mask = ProjectionMask::roots(reader.parquet_schema(), cols.iter().copied());
                let reader = reader
                    .with_projection(mask)
                    .with_batch_size(8192)
                    .build()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                for batch in reader {
                    let batch = batch?;
                    let arrays = schema
                        .fields()
                        .iter()
                        .map(|field| {
                            batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                                DataFusionError::Execution("missing archive column".into())
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let out = RecordBatch::try_new(schema.clone(), arrays)?;
                    if tx.blocking_send(Ok(out)).is_err() {
                        return Ok(());
                    }
                }
            }
            Ok(())
        });
        stream.build()
    }
}
