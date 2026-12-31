//! A single opened file backs a scan. Keep DataFusion's filters above the
//! reader: footer statistics can only rule out complete row groups.
use super::{Definition, Files, files::Open};
use crate::{
    columnar::arrow_field,
    error::{Error, Result},
    schema::{Column, Role, Schema},
    sql::provider::CountedScan,
    value::Kind,
};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, RecordBatch, RecordBatchOptions},
        compute::cast,
        datatypes::{DataType as D, Field, Schema as ArrowSchema, SchemaRef},
    },
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result as DfResult, ScalarValue, stats::Precision},
    execution::TaskContext,
    logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType},
    physical_plan::{
        ExecutionPlan, SendableRecordBatchStream,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::TryStreamExt;
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{
        ArrowReaderMetadata, ParquetRecordBatchReaderBuilder as Reader,
        statistics::StatisticsConverter,
    },
};
use std::sync::Arc;

const BATCH: usize = 8192;

fn column(field: &Field) -> Result<Column> {
    let kind = match field.data_type() {
        D::Boolean
        | D::Int8
        | D::Int16
        | D::Int32
        | D::Int64
        | D::UInt8
        | D::UInt16
        | D::UInt32
        | D::UInt64
        | D::Float16
        | D::Float32
        | D::Float64
        | D::Timestamp(..)
        | D::Date32
        | D::Date64 => Kind::from_arrow(field.data_type()),
        D::Decimal32(p, s) | D::Decimal64(p, s) | D::Decimal128(p, s) | D::Decimal256(p, s)
            if (1..=38).contains(p) && (0..=*p as i8).contains(s) =>
        {
            Kind::Decimal(*p, *s as u8)
        }
        D::Utf8 | D::LargeUtf8 | D::Utf8View => match Kind::from_field(field) {
            k @ (Kind::Json | Kind::Jsonb) => k,
            _ => Kind::Text,
        },
        D::Dictionary(_, ty) if matches!(**ty, D::Utf8 | D::LargeUtf8 | D::Utf8View) => Kind::Text,
        ty => {
            return Err(Error::unsupported(format!(
                "unsupported Parquet type {ty} for column {}",
                field.name()
            )));
        }
    };
    let mut c = Column::new(field.name(), kind, Role::Attribute);
    c.nullable = field.is_nullable();
    Ok(c)
}

pub(super) fn describe(name: String, location: String, open: Open) -> Result<Definition> {
    let columns = open
        .metadata
        .schema()
        .fields()
        .iter()
        .map(|f| column(f))
        .collect::<Result<_>>()?;
    let rows = open
        .metadata
        .metadata()
        .file_metadata()
        .num_rows()
        .try_into()
        .map_err(|_| Error::invalid("invalid Parquet row count"))?;
    let definition = Definition {
        schema: Arc::new(Schema {
            id: format!("ext-{}", uuid::Uuid::new_v4().simple()),
            name,
            columns,
            revision: 1,
            series: false,
            primary: vec![],
            extras: Default::default(),
        }),
        location,
        rows,
        identity: open.identity,
    };
    definition.validate(&definition.schema.name)?;
    Ok(definition)
}

fn convert(array: &ArrayRef, field: &Field) -> Result<ArrayRef> {
    if array.data_type() == field.data_type() {
        return Ok(array.clone());
    }
    let out = cast(array, field.data_type()).map_err(|e| {
        Error::new(
            "22003",
            format!("cannot convert column {}: {e}", field.name()),
        )
    })?;
    // Arrow's safe casts turn out-of-range dates and timestamps into NULL.
    if out.logical_null_count() != array.logical_null_count() {
        return Err(Error::new(
            "22003",
            format!(
                "value outside the range of {} in column {}",
                field.data_type(),
                field.name()
            ),
        ));
    }
    Ok(out)
}

#[derive(Debug)]
pub(super) struct Source {
    def: Arc<Definition>,
    files: Arc<Files>,
    schema: SchemaRef,
}

impl Source {
    pub(super) fn new(def: Arc<Definition>, files: Arc<Files>) -> Self {
        let fields = def
            .schema
            .columns
            .iter()
            .map(|c| arrow_field(c, false))
            .collect::<Vec<_>>();
        Self {
            def,
            files,
            schema: Arc::new(ArrowSchema::new(fields)),
        }
    }
}

#[async_trait::async_trait]
impl TableProvider for Source {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let cols = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&cols)?);
        let scan = Scan {
            schema: schema.clone(),
            cols,
            filters: filters.to_vec(),
            def: self.def.clone(),
            files: self.files.clone(),
        };
        let plan = StreamingTableExec::try_new(
            schema,
            vec![Arc::new(scan)],
            None,
            [],
            false,
            if filters.is_empty() { limit } else { None },
        )?;
        // Never fold COUNT(*) into a constant: a missing file must fail the scan.
        Ok(Arc::new(CountedScan::new(
            plan,
            Precision::Inexact(self.def.rows as usize),
        )))
    }
}

#[derive(Debug, Clone)]
struct Scan {
    schema: SchemaRef,
    cols: Vec<usize>,
    filters: Vec<Expr>,
    def: Arc<Definition>,
    files: Arc<Files>,
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let scan = self.clone();
        let stream = self.files.read(
            self.def.location.clone(),
            Some(self.def.identity.clone()),
            move |open, send| scan.run(open, send),
        );
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream.map_err(|e| DataFusionError::External(Box::new(e))),
        ))
    }
}

impl Scan {
    fn run(&self, open: Open, send: &dyn Fn(RecordBatch) -> bool) -> Result<()> {
        let groups = selected(&open.metadata, &self.def.schema, &self.filters);
        #[cfg(feature = "test-controls")]
        crate::scan_stats::external(
            &self.def.schema.id,
            self.schema.fields().iter().map(|f| f.name().clone()),
            &groups,
        );
        if self.cols.is_empty() {
            let count: usize = groups
                .iter()
                .map(|&i| open.metadata.metadata().row_group(i).num_rows() as usize)
                .sum();
            for offset in (0..count).step_by(BATCH) {
                let opts =
                    RecordBatchOptions::new().with_row_count(Some((count - offset).min(BATCH)));
                if !send(
                    RecordBatch::try_new_with_options(self.schema.clone(), vec![], &opts)
                        .map_err(Error::internal)?,
                ) {
                    break;
                }
            }
            return Ok(());
        }
        let mask = ProjectionMask::roots(open.metadata.parquet_schema(), self.cols.iter().copied());
        let file = open.file;
        #[cfg(feature = "test-controls")]
        let file = crate::scan_stats::Source(file, false);
        let reader = Reader::new_with_metadata(file, open.metadata)
            .with_row_groups(groups)
            .with_projection(mask)
            .with_batch_size(BATCH)
            .build()
            .map_err(Error::storage)?;
        for batch in reader {
            let batch = batch.map_err(Error::storage)?;
            let arrays = self
                .schema
                .fields()
                .iter()
                .map(|f| {
                    let a = batch
                        .column_by_name(f.name())
                        .ok_or_else(|| Error::column(f.name()))?;
                    convert(a, f)
                })
                .collect::<Result<Vec<_>>>()?;
            if !send(RecordBatch::try_new(self.schema.clone(), arrays).map_err(Error::storage)?) {
                break;
            }
        }
        Ok(())
    }
}

fn selected(metadata: &ArrowReaderMetadata, schema: &Schema, filters: &[Expr]) -> Vec<usize> {
    let mut groups = (0..metadata.metadata().num_row_groups()).collect::<Vec<_>>();
    #[cfg(feature = "test-controls")]
    if crate::scan_stats::forced() {
        return groups;
    }
    for filter in filters {
        let Expr::BinaryExpr(e) = filter else {
            continue;
        };
        let (col, op, literal) = match (e.left.as_ref(), e.right.as_ref()) {
            (Expr::Column(c), Expr::Literal(v, _)) => (c, e.op, v),
            (Expr::Literal(v, _), Expr::Column(c)) if e.op.swap().is_some() => {
                (c, e.op.swap().unwrap(), v)
            }
            _ => continue,
        };
        if !matches!(
            op,
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            continue;
        }
        let Ok(i) = schema.idx(&col.name) else {
            continue;
        };
        let field = arrow_field(&schema.columns[i], false);
        let value = match literal {
            ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s))
                if field.data_type() == &D::Utf8 =>
            {
                ScalarValue::Utf8(Some(s.clone()))
            }
            v if v.data_type() == *field.data_type() => v.clone(),
            _ => continue,
        };
        if value.is_null() || !finite(&value) {
            continue;
        }
        // Statistics are optional. Never reject a group on conversion failure,
        // incompatible ordering or missing bounds.
        let Ok(stats) =
            StatisticsConverter::try_new(&col.name, metadata.schema(), metadata.parquet_schema())
        else {
            continue;
        };
        let data = metadata.metadata();
        let stats =
            stats.with_column_orders(data.file_metadata().column_orders().map(Vec::as_slice));
        let bounds = |array: parquet::errors::Result<ArrayRef>| convert(&array.ok()?, &field).ok();
        let Some(mins) = bounds(stats.row_group_mins(data.row_groups())) else {
            continue;
        };
        let Some(maxes) = bounds(stats.row_group_maxes(data.row_groups())) else {
            continue;
        };
        // A NaN cannot equal a finite literal, but it can satisfy an
        // inequality under Arrow's total ordering even outside min/max.
        let check_nans = op != Operator::Eq && matches!(field.data_type(), D::Float32 | D::Float64);
        let nans = check_nans
            .then(|| stats.row_group_nan_counts(data.row_groups()).ok())
            .flatten();
        groups.retain(|&g| {
            if check_nans
                && nans
                    .as_ref()
                    .is_none_or(|a| a.is_null(g) || a.value(g) != 0)
            {
                return true;
            }
            let (Ok(lo), Ok(hi)) = (
                ScalarValue::try_from_array(&mins, g),
                ScalarValue::try_from_array(&maxes, g),
            ) else {
                return true;
            };
            if lo.is_null() || hi.is_null() || !finite(&lo) || !finite(&hi) || lo > hi {
                return true;
            }
            let excluded = match op {
                Operator::Eq => lo > value || hi < value,
                Operator::Lt => lo >= value,
                Operator::LtEq => lo > value,
                Operator::Gt => hi <= value,
                Operator::GtEq => hi < value,
                _ => false,
            };
            !excluded
        });
    }
    groups
}

fn finite(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Float32(Some(x)) => x.is_finite(),
        ScalarValue::Float64(Some(x)) => x.is_finite(),
        _ => true,
    }
}
