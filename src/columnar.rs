//! Explicit conversions at the Arrow boundary. JSON types share physical UTF-8,
//! while the catalog, Arrow metadata and wire layer keep their SQL identity.
use crate::{
    error::{Error, Result},
    schema::Column,
    value::{Kind, Row, Value, decimal, decimal_text},
};
use datafusion::arrow::{
    array::*,
    compute::cast,
    datatypes::{DataType as D, Field, TimeUnit},
};
use std::sync::Arc;

impl Kind {
    pub fn arrow(self) -> D {
        match self {
            Kind::Bool => D::Boolean,
            Kind::I32 => D::Int32,
            Kind::I64 => D::Int64,
            Kind::U64 => D::UInt64,
            Kind::F32 => D::Float32,
            Kind::F64 => D::Float64,
            Kind::Text | Kind::Json | Kind::Jsonb => D::Utf8,
            Kind::Time => D::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            Kind::Decimal(p, s) => D::Decimal128(p, s as i8),
            Kind::Bytes => D::Binary,
            Kind::TextArray => D::new_list(D::Utf8, true),
            Kind::IntArray => D::new_list(D::Int64, true),
        }
    }
    pub fn from_arrow(d: &D) -> Kind {
        match d {
            D::Boolean => Kind::Bool,
            D::Int8 | D::Int16 | D::Int32 | D::UInt8 | D::UInt16 => Kind::I32,
            D::Int64 | D::UInt32 => Kind::I64,
            D::UInt64 => Kind::U64,
            D::Float16 | D::Float32 => Kind::F32,
            D::Float64 => Kind::F64,
            D::Timestamp(..) | D::Date32 | D::Date64 => Kind::Time,
            D::Decimal32(p, r) | D::Decimal64(p, r) | D::Decimal128(p, r) if *r >= 0 => {
                Kind::Decimal(*p, *r as u8)
            }
            // An average of decimals has this type. Values of more digits fail.
            D::Decimal256(_, r) if (0..=38).contains(r) => Kind::Decimal(38, *r as u8),
            D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => Kind::Bytes,
            D::List(f) | D::LargeList(f) | D::FixedSizeList(f, _) => {
                match Self::from_arrow(f.data_type()) {
                    Kind::I32 | Kind::I64 => Kind::IntArray,
                    Kind::Text if !f.data_type().is_nested() => Kind::TextArray,
                    _ => Kind::Text,
                }
            }
            _ => Kind::Text,
        }
    }
    pub fn from_field(field: &Field) -> Self {
        field
            .metadata()
            .get("monsterdb.type")
            .and_then(|s| Self::from_name(s).ok())
            .unwrap_or_else(|| Self::from_arrow(field.data_type()))
    }
}

pub fn arrow_field(c: &Column, storage: bool) -> Field {
    let mut field = Field::new(&c.name, c.kind.arrow(), storage || c.nullable);
    if c.kind.document() {
        field = field.with_extension_type(arrow_schema::extension::Json::default());
        field.metadata_mut().insert("monsterdb.type", c.kind.api());
    }
    field
}

pub fn array<'a>(kind: Kind, values: impl Iterator<Item = &'a Value>) -> Result<ArrayRef> {
    macro_rules! typed {
        ($ty:ty,$pat:pat=>$item:expr) => {{
            let mut out = Vec::with_capacity(values.size_hint().0);
            for v in values {
                out.push(match v {
                    Value::Null => None,
                    $pat => Some($item),
                    _ => {
                        return Err(Error::internal(format!(
                            "inconsistent physical value for {kind:?}"
                        )));
                    }
                })
            }
            Arc::new(<$ty>::from(out)) as ArrayRef
        }};
    }
    Ok(match kind {
        Kind::Bool => typed!(BooleanArray,Value::Bool(b)=>*b),
        Kind::I32 => typed!(Int32Array,Value::Int(i)=>i32::try_from(*i).map_err(Error::internal)?),
        Kind::I64 => typed!(Int64Array,Value::Int(i)=>*i),
        Kind::U64 => typed!(UInt64Array,Value::Uint(i)=>*i),
        Kind::F32 => typed!(Float32Array,Value::Float(f)=>*f as f32),
        Kind::F64 => typed!(Float64Array,Value::Float(f)=>*f),
        Kind::Time => {
            let a = TimestampNanosecondArray::from_iter(values.map(|v| match v {
                Value::Time(i) => Some(*i),
                _ => None,
            }));
            Arc::new(a.with_timezone("UTC"))
        }
        Kind::Decimal(p, r) => {
            let raw = values
                .map(|v| v.text().map(|s| decimal(s, p, r)).transpose())
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                Decimal128Array::from(raw)
                    .with_precision_and_scale(p, r as i8)
                    .map_err(Error::internal)?,
            )
        }
        Kind::Text | Kind::Json | Kind::Jsonb => {
            Arc::new(StringArray::from_iter(values.map(Value::text)))
        }
        Kind::Bytes => typed!(BinaryArray,Value::Bytes(b)=>b.as_slice()),
        Kind::TextArray => {
            let mut out = ListBuilder::new(StringBuilder::new());
            for v in values {
                if let Value::TextArray(items) = v {
                    out.append_value(items.iter().map(Option::as_deref));
                } else {
                    out.append_null();
                }
            }
            Arc::new(out.finish())
        }
        Kind::IntArray => {
            let mut out = ListBuilder::new(Int64Builder::new());
            for v in values {
                if let Value::IntArray(items) = v {
                    out.append_value(items.iter().copied());
                } else {
                    out.append_null();
                }
            }
            Arc::new(out.finish())
        }
    })
}

pub fn decode(kind: Kind, a: &ArrayRef) -> Result<Vec<Value>> {
    if a.data_type() == &D::Null {
        return Ok(vec![Value::Null; a.len()]);
    }
    let converted;
    let a = if *a.data_type() == kind.arrow() {
        a
    } else {
        converted = cast(a, &kind.arrow()).map_err(Error::internal)?;
        if converted.null_count() > a.null_count() {
            return Err(Error::new(
                "22003",
                "unsupported or out of range Arrow value",
            ));
        }
        &converted
    };
    macro_rules! values {
        ($ty:ty,$map:expr) => {
            a.as_any()
                .downcast_ref::<$ty>()
                .ok_or_else(|| Error::internal("unexpected Arrow array"))?
                .iter()
                .map(|v| v.map($map).unwrap_or_default())
                .collect()
        };
    }
    Ok(match kind {
        Kind::Bool => values!(BooleanArray, Value::Bool),
        Kind::I32 => values!(Int32Array, |i| Value::Int(i as i64)),
        Kind::I64 => values!(Int64Array, Value::Int),
        Kind::U64 => values!(UInt64Array, Value::Uint),
        Kind::F32 => values!(Float32Array, |v| Value::Float(v as f64)),
        Kind::F64 => values!(Float64Array, Value::Float),
        Kind::Text => values!(StringArray, |s: &str| Value::Text(s.to_owned())),
        Kind::Json => values!(StringArray, |s: &str| Value::Json(s.to_owned())),
        Kind::Jsonb => values!(StringArray, |s: &str| Value::Jsonb(s.to_owned())),
        Kind::Time => values!(TimestampNanosecondArray, Value::Time),
        Kind::Decimal(_, s) => values!(Decimal128Array, |i| Value::Decimal(decimal_text(i, s))),
        Kind::Bytes => values!(BinaryArray, |b: &[u8]| Value::Bytes(b.to_vec())),
        Kind::TextArray => values!(ListArray, |a: ArrayRef| Value::TextArray(
            a.as_string::<i32>()
                .iter()
                .map(|s| s.map(str::to_owned))
                .collect()
        )),
        Kind::IntArray => values!(ListArray, |a: ArrayRef| Value::IntArray(
            a.as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .iter()
                .collect()
        )),
    })
}
pub fn rows(batch: &RecordBatch, kinds: &[Kind]) -> Result<Vec<Row>> {
    let mut rows = vec![Vec::with_capacity(kinds.len()); batch.num_rows()];
    for (a, kind) in batch.columns().iter().zip(kinds) {
        for (row, v) in rows.iter_mut().zip(decode(*kind, a)?) {
            row.push(v)
        }
    }
    Ok(rows)
}
