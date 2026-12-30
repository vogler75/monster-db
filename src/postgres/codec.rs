//! PostgreSQL text and binary encodings. JSONB on the wire is version 1
//! followed by JSON text. A SQL NULL is encoded with a length of -1.
use crate::{
    error::{Error, Result},
    value::{Field, Kind, Output, Value},
};
use bytes::{BufMut, BytesMut};
use pgwire::{
    api::{
        Type,
        portal::Format,
        results::{FieldInfo, QueryResponse, Response, Tag},
    },
    error::{ErrorInfo, PgWireError, SEVERITY_ERROR},
    messages::data::DataRow,
};
use std::sync::Arc;

const PG_EPOCH_US: i64 = 946_684_800_000_000;
pub fn pg(e: Error) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_ERROR.into(),
        e.code,
        e.message,
    )))
}
pub fn pg_type(k: Kind) -> Type {
    match k {
        Kind::I32 => Type::INT4,
        Kind::I64 => Type::INT8,
        Kind::U64 | Kind::Decimal(..) => Type::NUMERIC,
        Kind::F32 => Type::FLOAT4,
        Kind::F64 => Type::FLOAT8,
        Kind::Bool => Type::BOOL,
        Kind::Text => Type::TEXT,
        Kind::Time => Type::TIMESTAMPTZ,
        Kind::Json => Type::JSON,
        Kind::Jsonb => Type::JSONB,
        Kind::Bytes => Type::BYTEA,
        Kind::TextArray => Type::TEXT_ARRAY,
        Kind::IntArray => Type::INT8_ARRAY,
    }
}
pub fn kind(t: &Type) -> Result<Option<Kind>> {
    Ok(Some(match *t {
        Type::UNKNOWN => return Ok(None),
        Type::BOOL => Kind::Bool,
        Type::INT2 | Type::INT4 => Kind::I32,
        Type::INT8 => Kind::I64,
        Type::TEXT | Type::VARCHAR | Type::NAME | Type::BPCHAR => Kind::Text,
        Type::FLOAT4 => Kind::F32,
        Type::FLOAT8 => Kind::F64,
        Type::TIMESTAMPTZ | Type::TIMESTAMP | Type::DATE => Kind::Time,
        Type::JSON => Kind::Json,
        Type::JSONB => Kind::Jsonb,
        Type::NUMERIC => Kind::Decimal(38, 12),
        Type::OID => Kind::I64,
        Type::BYTEA => Kind::Bytes,
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY | Type::BPCHAR_ARRAY => Kind::TextArray,
        Type::INT2_ARRAY | Type::INT4_ARRAY | Type::INT8_ARRAY => Kind::IntArray,
        _ => {
            return Err(Error::unsupported(format!(
                "unsupported parameter type {t}"
            )));
        }
    }))
}
pub fn fields(f: &[Field], format: &Format) -> Result<Vec<FieldInfo>> {
    check_count(format, f.len())?;
    Ok(f.iter()
        .enumerate()
        .map(|(i, f)| {
            FieldInfo::new(
                f.name.clone(),
                None,
                None,
                pg_type(f.kind),
                format.format_for(i),
            )
        })
        .collect())
}
pub fn check_count(format: &Format, n: usize) -> Result<()> {
    if let Format::Individual(fs) = format
        && fs.len() != n
    {
        return Err(Error::new("08P01", "format count mismatch"));
    }
    Ok(())
}
fn invalid() -> Error {
    Error::new("22P03", "invalid PostgreSQL binary parameter")
}

fn number_text(bytes: &[u8]) -> Result<String> {
    if bytes.len() < 8 || !bytes.len().is_multiple_of(2) {
        return Err(invalid());
    }
    let word = |i: usize| u16::from_be_bytes([bytes[2 * i], bytes[2 * i + 1]]);
    let n = word(0) as usize;
    let weight = word(1) as i16 as i32;
    let sign = word(2);
    let scale = word(3) as usize;
    if n + 4 != bytes.len() / 2
        || n > 32
        || !matches!(sign, 0 | 0x4000)
        || weight.abs() > 32
        || scale > 38
    {
        return Err(invalid());
    }
    let mut int = String::new();
    let mut frac = String::new();
    for pos in (-(scale as i32 + 3) / 4..=weight.max(0)).rev() {
        let idx = weight - pos;
        let digit = if idx >= 0 && (idx as usize) < n {
            word(idx as usize + 4)
        } else {
            0
        };
        if digit >= 10_000 {
            return Err(invalid());
        }
        if pos < 0 {
            frac.push_str(&format!("{digit:04}"))
        } else {
            int.push_str(&format!("{digit:04}"))
        }
    }
    let int = int.trim_start_matches('0');
    let int = if int.is_empty() { "0" } else { int };
    if frac[scale..].bytes().any(|b| b != b'0') {
        return Err(invalid());
    }
    frac.truncate(scale);
    let sign = if sign != 0 { "-" } else { "" };
    Ok(if scale == 0 {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}
fn number_binary(s: &str, buf: &mut BytesMut) -> Result<()> {
    let unsigned = s.trim_start_matches('-');
    let (a, b) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let left = a.len().div_ceil(4);
    let mut digits = "0".repeat(4 * left - a.len());
    digits.push_str(a);
    digits.push_str(b);
    digits.extend(std::iter::repeat_n('0', b.len().div_ceil(4) * 4 - b.len()));
    let parts = digits
        .as_bytes()
        .chunks(4)
        .map(|p| {
            std::str::from_utf8(p)
                .unwrap()
                .parse::<u16>()
                .map_err(|_| invalid())
        })
        .collect::<Result<Vec<_>>>()?;
    let first = parts.iter().position(|&n| n != 0).unwrap_or(0);
    let last = parts.iter().rposition(|&n| n != 0).map_or(0, |i| i + 1);
    buf.put_i16((last - first) as i16);
    buf.put_i16(if last == 0 {
        0
    } else {
        left as i16 - first as i16 - 1
    });
    buf.put_i16(if s.starts_with('-') { 0x4000 } else { 0 });
    buf.put_i16(b.len() as i16);
    for &d in &parts[first..last] {
        buf.put_u16(d)
    }
    Ok(())
}

/// The binary form of an array with at most one dimension.
fn items(mut b: &[u8]) -> Result<Vec<Option<&[u8]>>> {
    let int = |b: &mut &[u8]| {
        let (n, rest) = b.split_first_chunk::<4>().ok_or_else(invalid)?;
        *b = rest;
        Ok::<_, Error>(i32::from_be_bytes(*n))
    };
    let dims = int(&mut b)?;
    int(&mut b)?;
    int(&mut b)?;
    if dims == 0 {
        return if b.is_empty() {
            Ok(vec![])
        } else {
            Err(invalid())
        };
    }
    let count = int(&mut b)?;
    int(&mut b)?;
    // Each element has at least a length.
    if dims != 1 || count < 0 || count as usize > b.len() / 4 {
        return Err(invalid());
    }
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let len = int(&mut b)?;
        out.push(if len == -1 {
            None
        } else {
            let len = usize::try_from(len).map_err(|_| invalid())?;
            let (item, rest) = b.split_at_checked(len).ok_or_else(invalid)?;
            b = rest;
            Some(item)
        });
    }
    if b.is_empty() {
        Ok(out)
    } else {
        Err(invalid())
    }
}
fn put_items<T>(
    items: &[Option<T>],
    element: Type,
    buf: &mut BytesMut,
    put: impl Fn(&T, &mut BytesMut),
) {
    buf.put_i32(!items.is_empty() as i32);
    buf.put_i32(items.iter().any(Option::is_none) as i32);
    buf.put_u32(element.oid());
    if items.is_empty() {
        return;
    }
    buf.put_i32(items.len() as i32);
    buf.put_i32(1);
    for item in items {
        let Some(v) = item else {
            buf.put_i32(-1);
            continue;
        };
        let pos = buf.len();
        buf.put_i32(0);
        put(v, buf);
        let len = (buf.len() - pos - 4) as i32;
        buf[pos..pos + 4].copy_from_slice(&len.to_be_bytes());
    }
}

pub fn parameter(raw: Option<&[u8]>, ty: &Type, k: Kind, binary: bool) -> Result<Value> {
    let Some(b) = raw else { return Ok(Value::Null) };
    let text = |bytes: &[u8]| {
        k.parse(
            std::str::from_utf8(bytes)
                .map_err(|_| Error::new("22021", "invalid UTF-8 parameter"))?,
        )
    };
    if !binary {
        return text(b);
    }
    macro_rules! be {
        ($t:ty) => {
            <$t>::from_be_bytes(b.try_into().map_err(|_| invalid())?)
        };
    }
    Ok(match *ty {
        Type::BOOL => match b {
            [0] => Value::Bool(false),
            [1] => Value::Bool(true),
            _ => return Err(invalid()),
        },
        Type::INT2 => Value::Int(be!(i16).into()),
        Type::INT4 => Value::Int(be!(i32).into()),
        Type::INT8 => Value::Int(be!(i64)),
        Type::OID => Value::Int(be!(u32).into()),
        Type::FLOAT4 => k.cast(Value::Float(be!(f32) as f64))?,
        Type::FLOAT8 => k.cast(Value::Float(be!(f64)))?,
        Type::TIMESTAMPTZ | Type::TIMESTAMP | Type::DATE => {
            let micros = if *ty == Type::DATE {
                i64::from(be!(i32))
                    .checked_mul(86_400_000_000)
                    .ok_or_else(invalid)?
            } else {
                be!(i64)
            };
            Value::Time(
                micros
                    .checked_add(PG_EPOCH_US)
                    .and_then(|v| v.checked_mul(1000))
                    .ok_or_else(invalid)?,
            )
        }
        Type::NUMERIC => k.parse(&number_text(b)?)?,
        Type::BYTEA => Value::Bytes(b.to_vec()),
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY | Type::BPCHAR_ARRAY => Value::TextArray(
            items(b)?
                .into_iter()
                .map(|v| {
                    v.map(|v| {
                        match Kind::Text.parse(
                            std::str::from_utf8(v)
                                .map_err(|_| Error::new("22021", "invalid UTF-8 parameter"))?,
                        )? {
                            Value::Text(s) => Ok(s),
                            _ => Err(invalid()),
                        }
                    })
                    .transpose()
                })
                .collect::<Result<_>>()?,
        ),
        Type::INT2_ARRAY | Type::INT4_ARRAY | Type::INT8_ARRAY => Value::IntArray(
            items(b)?
                .into_iter()
                .map(|v| {
                    v.map(|v| {
                        Ok(match v.len() {
                            2 => i16::from_be_bytes(v.try_into().unwrap()).into(),
                            4 => i32::from_be_bytes(v.try_into().unwrap()).into(),
                            8 => i64::from_be_bytes(v.try_into().unwrap()),
                            _ => return Err(invalid()),
                        })
                    })
                    .transpose()
                })
                .collect::<Result<_>>()?,
        ),
        Type::JSONB => text(b.strip_prefix(&[1]).ok_or_else(invalid)?)?,
        _ => text(b)?,
    })
}

fn encode(v: &Value, k: Kind, binary: bool, buf: &mut BytesMut) -> Result<()> {
    if !binary {
        match v {
            Value::Bool(b) => buf.put_u8(if *b { b't' } else { b'f' }),
            Value::Time(ns) => {
                let text = chrono::DateTime::from_timestamp_nanos(*ns)
                    .format("%Y-%m-%d %H:%M:%S%.6f+00")
                    .to_string();
                buf.put_slice(text.as_bytes())
            }
            _ => buf.put_slice(v.to_string().as_bytes()),
        }
        return Ok(());
    }
    match (v, k) {
        (Value::Bool(b), _) => buf.put_u8(*b as u8),
        (Value::Int(n), Kind::I32) => buf.put_i32(i32::try_from(*n).map_err(|_| invalid())?),
        (Value::Int(n), _) => buf.put_i64(*n),
        (Value::Float(f), Kind::F32) => buf.put_f32(*f as f32),
        (Value::Float(f), _) => buf.put_f64(*f),
        (Value::Time(ns), _) => buf.put_i64(ns.div_euclid(1000) - PG_EPOCH_US),
        (Value::Text(s) | Value::Json(s) | Value::Jsonb(s), _) => {
            if k == Kind::Jsonb {
                buf.put_u8(1)
            }
            buf.put_slice(s.as_bytes());
        }
        (Value::Decimal(s), _) => number_binary(s, buf)?,
        (Value::Uint(n), _) => number_binary(&n.to_string(), buf)?,
        (Value::Bytes(b), _) => buf.put_slice(b),
        (Value::TextArray(v), _) => {
            put_items(v, Type::TEXT, buf, |s, buf| buf.put_slice(s.as_bytes()))
        }
        (Value::IntArray(v), _) => put_items(v, Type::INT8, buf, |n, buf| buf.put_i64(*n)),
        (Value::Null, _) => return Err(invalid()),
    }
    Ok(())
}
pub(super) fn encode_fields(
    v: &[Value],
    cols: &[Field],
    format: &Format,
    buf: &mut BytesMut,
) -> Result<()> {
    if v.len() != cols.len() || v.len() > i16::MAX as usize {
        return Err(Error::internal("invalid row width"));
    }
    for (i, (v, f)) in v.iter().zip(cols).enumerate() {
        if v == &Value::Null {
            buf.put_i32(-1);
            continue;
        }
        let pos = buf.len();
        buf.put_i32(0);
        encode(v, f.kind, format.is_binary(i), buf)?;
        let len = buf.len() - pos - 4;
        buf[pos..pos + 4].copy_from_slice(&(len as i32).to_be_bytes());
    }
    Ok(())
}
pub(super) fn row(v: &[Value], cols: &[Field], format: &Format) -> Result<DataRow> {
    let mut buf = BytesMut::new();
    encode_fields(v, cols, format, &mut buf)?;
    Ok(DataRow::new(buf, v.len() as i16))
}
pub fn response(out: Output, format: Format) -> Result<Response> {
    if out.fields.is_empty() {
        let tag = Tag::new(&out.tag);
        return Ok(match out.tag.as_str() {
            "BEGIN" => Response::TransactionStart(tag),
            "COMMIT" | "ROLLBACK" => Response::TransactionEnd(tag),
            _ => Response::Execution(tag),
        });
    }
    let header = Arc::new(fields(&out.fields, &format)?);
    let columns = out.fields;
    let stream = futures::stream::iter(
        out.rows
            .into_iter()
            .map(move |v| row(&v, &columns, &format).map_err(pg)),
    );
    let mut response = QueryResponse::new(header, stream);
    if out.tag.starts_with("INSERT") {
        response.set_command_tag("INSERT 0")
    } else if let Some((tag, _)) = out.tag.split_once(' ') {
        response.set_command_tag(tag)
    }
    Ok(Response::Query(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numeric_roundtrip() {
        for n in [
            "0",
            "0.0000",
            "9007199254740993",
            "-21.000001",
            "0.000000000001",
            "18446744073709551615",
            "123400000000.0000",
        ] {
            let mut out = BytesMut::new();
            number_binary(n, &mut out).unwrap();
            assert_eq!(number_text(&out).unwrap(), n);
        }
    }
    #[test]
    fn binary_and_arrays() {
        let arrays = [
            Value::TextArray(vec![Some("a b".into()), None, Some(String::new())]),
            Value::TextArray(vec![]),
            Value::IntArray(vec![Some(-1), None, Some(i64::MAX)]),
            Value::Bytes(vec![0, 1, 255]),
        ];
        for v in arrays {
            let k = v.kind().unwrap();
            for binary in [true, false] {
                let mut buf = BytesMut::new();
                encode(&v, k, binary, &mut buf).unwrap();
                assert_eq!(parameter(Some(&buf), &pg_type(k), k, binary).unwrap(), v);
            }
        }
        let int4 = [1, 0, 23, 1, 1, 4, 7i32].map(i32::to_be_bytes).concat();
        let read = |b: &[u8]| parameter(Some(b), &Type::INT4_ARRAY, Kind::IntArray, true);
        assert_eq!(read(&int4).unwrap(), Value::IntArray(vec![Some(7)]));
        for end in 0..int4.len() {
            assert!(read(&int4[..end]).is_err(), "{end}");
        }
    }
    #[test]
    fn jsonb_version_and_pg_epoch() {
        let value = Value::Jsonb(r#"{"n":9007199254740993}"#.into());
        let mut buf = BytesMut::new();
        encode(&value, Kind::Jsonb, true, &mut buf).unwrap();
        assert_eq!(
            parameter(Some(&buf), &Type::JSONB, Kind::Jsonb, true).unwrap(),
            value
        );
        assert!(parameter(Some(b"\x02null"), &Type::JSONB, Kind::Jsonb, true).is_err());
        assert_eq!(
            parameter(
                Some(&0i64.to_be_bytes()),
                &Type::TIMESTAMPTZ,
                Kind::Time,
                true
            )
            .unwrap(),
            Value::Time(PG_EPOCH_US * 1000)
        );
    }
}
