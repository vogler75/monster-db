use crate::{
    document::Doc,
    error::{Error, Result},
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;

pub type Row = Vec<Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Kind {
    Bool,
    I32,
    I64,
    U64,
    F32,
    F64,
    Text,
    Time,
    Decimal(u8, u8),
    Json,
    Jsonb,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Text(String),
    Time(i64),
    Decimal(String),
    Json(String),
    Jsonb(String),
}

pub fn now() -> i64 {
    let now = Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
    #[cfg(feature = "test-controls")]
    let now = now.saturating_add(crate::faults::clock_offset());
    now
}
pub fn timestamp(ns: i64) -> String {
    DateTime::from_timestamp_nanos(ns).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}
pub fn parse_time(s: &str) -> Result<i64> {
    let s = s.trim();
    let t = DateTime::parse_from_rfc3339(s)
        .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z"))
        .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f%#z"))
        .map(|v| v.to_utc())
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").map(|v| v.and_utc()))
        .or_else(|_| {
            NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map(|v| v.and_time(chrono::NaiveTime::MIN).and_utc())
        })
        .map_err(|_| Error::new("22007", "invalid UTC timestamp"))?;
    t.timestamp_nanos_opt()
        .ok_or_else(|| Error::new("22008", "timestamp out of nanosecond range"))
}

pub fn decimal(s: &str, precision: u8, scale: u8) -> Result<i128> {
    let bad = || {
        Error::new(
            "22003",
            format!("value does not fit DECIMAL({precision},{scale}) exactly"),
        )
    };
    if precision > 38 || precision == 0 || scale > precision {
        return Err(bad());
    }
    let s = s.trim();
    let unsigned = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (a, b) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if a.is_empty() && b.is_empty() || !a.bytes().chain(b.bytes()).all(|c| c.is_ascii_digit()) {
        return Err(bad());
    }
    let a = a.trim_start_matches('0');
    let b = b.trim_end_matches('0');
    if a.len() > (precision - scale) as usize || b.len() > scale as usize {
        return Err(bad());
    }
    let n = a
        .bytes()
        .chain(b.bytes())
        .fold(0i128, |v, d| v * 10 + i128::from(d - b'0'))
        * 10i128.pow(scale as u32 - b.len() as u32);
    Ok(if s.starts_with('-') { -n } else { n })
}
pub fn decimal_text(n: i128, scale: u8) -> String {
    if scale == 0 {
        return n.to_string();
    }
    let raw = format!("{:0width$}", n.unsigned_abs(), width = scale as usize + 1);
    let (a, b) = raw.split_at(raw.len() - scale as usize);
    format!("{}{a}.{b}", if n < 0 { "-" } else { "" })
}

impl Kind {
    pub fn from_name(name: &str) -> Result<Self> {
        Ok(match name.to_ascii_uppercase().as_str() {
            "BOOL" | "BOOLEAN" => Self::Bool,
            "INT4" | "INT" | "INTEGER" | "INT32" | "SMALLINT" | "INT2" => Self::I32,
            "INT8" | "BIGINT" | "INT64" => Self::I64,
            "UINT64" | "UBIGINT" | "BIGINT UNSIGNED" => Self::U64,
            "REAL" | "FLOAT4" | "FLOAT32" => Self::F32,
            "DOUBLE PRECISION" | "DOUBLE" | "FLOAT" | "FLOAT8" | "FLOAT64" => Self::F64,
            "TEXT" | "VARCHAR" | "STRING" | "CHARACTER VARYING" | "CHAR" | "CHARACTER" => {
                Self::Text
            }
            "TIMESTAMP"
            | "TIMESTAMPTZ"
            | "TIMESTAMP_NS"
            | "TIMESTAMP WITH TIME ZONE"
            | "TIMESTAMP WITHOUT TIME ZONE" => Self::Time,
            "JSON" => Self::Json,
            "JSONB" => Self::Jsonb,
            "NUMERIC" | "DECIMAL" => Self::Decimal(38, 12),
            v if v.starts_with("VARCHAR(") || v.starts_with("CHARACTER VARYING(") => Self::Text,
            v if v.starts_with("DECIMAL(") || v.starts_with("NUMERIC(") => {
                let bad = || Error::invalid("invalid DECIMAL precision or scale");
                let s = v[8..].strip_suffix(')').ok_or_else(bad)?;
                let (p, r) = s.split_once(',').unwrap_or((s, "0"));
                let p = p.trim().parse::<u8>().map_err(|_| bad())?;
                let r = r.trim().parse::<u8>().map_err(|_| bad())?;
                if p > 38 || p == 0 || r > p {
                    return Err(bad());
                }
                Self::Decimal(p, r)
            }
            _ => return Err(Error::unsupported(format!("unsupported type {name}"))),
        })
    }
    pub fn sql(self) -> &'static str {
        match self {
            Self::Bool => "boolean",
            Self::I32 => "integer",
            Self::I64 => "bigint",
            Self::U64 => "uint64",
            Self::F32 => "real",
            Self::F64 => "double precision",
            Self::Text => "text",
            Self::Time => "timestamp with time zone",
            Self::Decimal(..) => "numeric",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
        }
    }
    pub fn api(self) -> &'static str {
        match self {
            Self::Bool => "BOOLEAN",
            Self::I32 => "INT32",
            Self::I64 => "INT64",
            Self::U64 => "UINT64",
            Self::F32 => "FLOAT32",
            Self::F64 => "FLOAT64",
            Self::Text => "TEXT",
            Self::Time => "TIMESTAMP_NS",
            Self::Decimal(..) => "DECIMAL",
            Self::Json => "JSON",
            Self::Jsonb => "JSONB",
        }
    }
    pub fn document(self) -> bool {
        matches!(self, Self::Json | Self::Jsonb)
    }
    pub fn numeric(self) -> bool {
        matches!(
            self,
            Self::I32 | Self::I64 | Self::U64 | Self::F32 | Self::F64 | Self::Decimal(..)
        )
    }
    pub fn parse(self, s: &str) -> Result<Value> {
        let bad = || Error::new("22P02", format!("invalid input for {}", self.sql()));
        let t = s.trim();
        Ok(match self {
            Self::Bool => Value::Bool(match t.to_ascii_lowercase().as_str() {
                "true" | "t" | "1" | "yes" | "on" => true,
                "false" | "f" | "0" | "no" | "off" => false,
                _ => return Err(bad()),
            }),
            Self::I32 => Value::Int(t.parse::<i32>().map_err(|_| bad())?.into()),
            Self::I64 => Value::Int(t.parse().map_err(|_| bad())?),
            Self::U64 => Value::Uint(t.parse().map_err(|_| bad())?),
            Self::F32 | Self::F64 => {
                let f = if self == Self::F32 {
                    t.parse::<f32>().map_err(|_| bad())? as f64
                } else {
                    t.parse::<f64>().map_err(|_| bad())?
                };
                if !f.is_finite() {
                    return Err(bad());
                }
                Value::Float(f)
            }
            Self::Time => Value::Time(parse_time(t)?),
            Self::Text => {
                if s.contains('\0') {
                    return Err(bad());
                }
                Value::Text(s.to_owned())
            }
            Self::Json => Value::Json(Doc::validate(s, false)?),
            Self::Jsonb => Value::Jsonb(Doc::validate(s, true)?),
            Self::Decimal(p, r) => Value::Decimal(decimal_text(decimal(s, p, r)?, r)),
        })
    }
    pub fn cast(self, v: Value) -> Result<Value> {
        if v == Value::Null {
            return Ok(v);
        }
        match (&v, self) {
            (Value::Int(_), Self::I64)
            | (Value::Time(_), Self::Time)
            | (Value::Bool(_), Self::Bool)
            | (Value::Uint(_), Self::U64)
            | (Value::Json(_), Self::Json)
            | (Value::Jsonb(_), Self::Jsonb) => Ok(v),
            (Value::Text(s), Self::Text) if !s.contains('\0') => Ok(v),
            (Value::Float(f), Self::F64) if f.is_finite() => Ok(v),
            _ => self.parse(&v.to_string()),
        }
    }
}

impl Value {
    pub fn kind(&self) -> Option<Kind> {
        Some(match self {
            Self::Null => return None,
            Self::Int(_) => Kind::I64,
            Self::Uint(_) => Kind::U64,
            Self::Float(_) => Kind::F64,
            Self::Text(_) => Kind::Text,
            Self::Time(_) => Kind::Time,
            Self::Json(_) => Kind::Json,
            Self::Jsonb(_) => Kind::Jsonb,
            Self::Bool(_) => Kind::Bool,
            Self::Decimal(_) => Kind::Decimal(38, 12),
        })
    }
    pub fn number(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Uint(i) => Some(*i as f64),
            Self::Float(f) => Some(*f),
            Self::Decimal(s) => s.parse().ok(),
            _ => None,
        }
    }
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Json(s) | Self::Jsonb(s) | Self::Decimal(s) | Self::Text(s) => Some(s),
            _ => None,
        }
    }
    pub fn bytes(&self) -> usize {
        std::mem::size_of::<Value>() + self.text().map_or(0, str::len)
    }
    pub fn cell(&self, kind: Kind) -> serde_json::Value {
        match (self, kind) {
            (Self::Null, _) => serde_json::Value::Null,
            (Self::Bool(v), _) => serde_json::json!(v),
            (Self::Int(v), Kind::I32) => serde_json::json!(v),
            (Self::Float(v), _) => serde_json::json!(v),
            _ => serde_json::Value::String(self.to_string()),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Bool(v) => write!(f, "{v}"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Uint(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Time(v) => f.write_str(&timestamp(*v)),
            Self::Text(s) | Self::Decimal(s) | Self::Json(s) | Self::Jsonb(s) => f.write_str(s),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    pub kind: Kind,
    pub nullable: bool,
}
impl Field {
    pub fn new(name: impl Into<String>, kind: Kind) -> Self {
        Self {
            name: name.into(),
            kind,
            nullable: true,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Output {
    pub fields: Vec<Field>,
    pub rows: Vec<Row>,
    pub tag: String,
    pub truncated: bool,
    pub read_index: u64,
}
impl Output {
    pub fn command(tag: impl Into<String>) -> Self {
        Self {
            tag: tag.into(),
            ..Default::default()
        }
    }
    pub fn select(fields: Vec<Field>, rows: Vec<Row>) -> Self {
        Self {
            fields,
            tag: format!("SELECT {}", rows.len()),
            rows,
            ..Default::default()
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_decimals() {
        assert_eq!(
            decimal_text(decimal("-30.3010", 5, 3).unwrap(), 3),
            "-30.301"
        );
        assert!(decimal("30.301", 4, 2).is_err());
        assert_eq!(decimal_text(decimal("0.001", 3, 3).unwrap(), 3), "0.001");
    }
    #[test]
    fn precise_time() {
        assert_eq!(parse_time("1970-01-01 00:00:00+00").unwrap(), 0);
        assert_eq!(parse_time("1969-12-31T23:59:59.999999999Z").unwrap(), -1);
        assert!(parse_time("2800-01-01T00:00:00Z").is_err())
    }
}
