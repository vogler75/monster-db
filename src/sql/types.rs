//! Casts and functions for binary data, arrays and clocks as in PostgreSQL.
use super::json::call;
use crate::{
    columnar::{array, decode},
    error::Result,
    value::{self, Kind, Value},
};
use arrow_schema::{DataType as D, IntervalUnit, TimeUnit};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, PrimitiveArray, StringArray},
        datatypes::IntervalMonthDayNanoType,
    },
    common::{DataFusionError, Result as DfResult, ScalarValue, exec_err, plan_err},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};
use sqlparser::ast::{self, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments};
use std::sync::Arc;

tokio::task_local! {
    /// The start of the transaction, the value of `now()` in all its statements.
    pub(super) static STARTED: i64;
}
/// `now()` as PostgreSQL defines it.
pub(super) fn now() -> i64 {
    STARTED.try_with(|t| *t).unwrap_or_else(|_| value::now())
}

/// The function that converts to a type without an Arrow cast of its own.
pub(super) fn cast(kind: Kind) -> Option<&'static str> {
    Some(match kind {
        Kind::Bytes => "mdb_bytes",
        Kind::TextArray => "mdb_text_array",
        Kind::IntArray => "mdb_int_array",
        _ => return None,
    })
}

const UNITS: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];

/// Replace calls whose PostgreSQL form the planner does not know.
pub(super) fn rewrite(f: &Function) -> Result<Option<Expr>> {
    let FunctionArguments::List(list) = &f.args else {
        return Ok(None);
    };
    let plain = || {
        list.args
            .iter()
            .map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
    };
    Ok(match f.name.to_string().to_lowercase().as_str() {
        "make_interval" => {
            let unit = |name: &str| UNITS.iter().position(|u| name.eq_ignore_ascii_case(u));
            let zero = || Expr::Value(ast::Value::Number("0".into(), false).into());
            let mut parts = std::array::from_fn::<_, 7, _>(|_| zero());
            for (i, arg) in list.args.iter().enumerate() {
                let (i, e) = match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if i < UNITS.len() => (i, e),
                    FunctionArg::Named {
                        name,
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } if let Some(i) = unit(&name.value) => (i, e),
                    FunctionArg::ExprNamed {
                        name: Expr::Identifier(name),
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } if let Some(i) = unit(&name.value) => (i, e),
                    _ => {
                        return Err(crate::error::Error::new(
                            "42883",
                            "unknown argument of make_interval",
                        ));
                    }
                };
                parts[i] = e.clone();
            }
            Some(call("mdb_interval", parts.to_vec()))
        }
        "array_length" => plain()
            .filter(|a| a.len() == 2)
            .map(|a| call("mdb_array_length", a)),
        "cardinality" => plain()
            .filter(|a| a.len() == 1)
            .map(|a| call("mdb_cardinality", a)),
        "encode" => plain()
            .filter(|a| {
                matches!(a.as_slice(), [_, Expr::Value(v)]
                    if v.value.clone().into_string().is_some_and(|s| s.eq_ignore_ascii_case("escape")))
            })
            .map(|mut a| call("mdb_escape", vec![a.swap_remove(0)])),
        "convert_from" => plain()
            .filter(|a| {
                matches!(a.as_slice(), [_, Expr::Value(v)]
                    if v.value.clone().into_string().is_some_and(|s| {
                        s.eq_ignore_ascii_case("utf8") || s.eq_ignore_ascii_case("utf-8")
                    }))
            })
            .map(|mut a| call("mdb_decode", vec![a.swap_remove(0)])),
        "to_char" => match plain().as_deref() {
            // The planner's own function has the patterns of strftime.
            Some([value, Expr::Value(v)])
                if let Some(pattern) = v.value.clone().into_string()
                    && !pattern.contains('%') =>
            {
                let pattern = ast::Value::SingleQuotedString(time_pattern(&pattern)?);
                Some(call(
                    "to_char",
                    vec![value.clone(), Expr::Value(pattern.into())],
                ))
            }
            _ => None,
        },
        _ => None,
    })
}

/// Translate a pattern of PostgreSQL's to_char for times to strftime. A pattern
/// without a translation is an error, because it would end up in the result.
fn time_pattern(pattern: &str) -> Result<String> {
    // A longer name comes before its own beginning.
    const PARTS: [(&str, &str); 19] = [
        ("YYYY", "%Y"),
        ("IYYY", "%G"),
        ("YY", "%y"),
        ("HH24", "%H"),
        ("HH12", "%I"),
        ("HH", "%I"),
        ("MM", "%m"),
        ("MI", "%M"),
        ("MS", "%3f"),
        ("DDD", "%j"),
        ("DD", "%d"),
        ("SSSS", ""),
        ("SS", "%S"),
        ("US", "%6f"),
        ("IW", "%V"),
        ("ID", "%u"),
        ("AM", "%p"),
        ("PM", "%p"),
        ("TZ", "UTC"),
    ];
    let mut out = String::new();
    let mut rest = pattern;
    while let Some(c) = rest.chars().next() {
        if c == '"' {
            let (text, after) = rest[1..].split_once('"').unwrap_or((&rest[1..], ""));
            out.push_str(text);
            rest = after;
            continue;
        }
        if !c.is_ascii_alphabetic() {
            out.push(c);
            rest = &rest[c.len_utf8()..];
            continue;
        }
        let part = PARTS.iter().find(|(name, to)| {
            let found = rest.get(..name.len());
            // The case of these decides about the case of the result.
            let exact = matches!(*to, "%p" | "UTC");
            found.is_some_and(|f| f == *name || !exact && f.eq_ignore_ascii_case(name))
        });
        match part {
            Some((name, to)) if !to.is_empty() => {
                out.push_str(to);
                rest = &rest[name.len()..];
            }
            _ => {
                let text = format!("pattern {rest} in to_char");
                return Err(crate::error::Error::unsupported(text));
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum F {
    Cast(Kind),
    /// Give binary data and arrays their PostgreSQL text before a cast to text.
    Plain,
    Escape,
    /// Binary data as UTF-8 text.
    Decode,
    Length,
    Cardinality,
    Interval,
    /// Multiply an interval by a number.
    Scale,
    /// The time of the transaction, or of the statement.
    Clock(i64),
}
#[derive(Debug, PartialEq, Eq, Hash)]
struct Local {
    name: &'static str,
    f: F,
    aliases: Vec<String>,
    signature: Signature,
}
fn external(e: crate::error::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
fn special(t: &D) -> Option<Kind> {
    let kind = Kind::from_arrow(t);
    (kind == Kind::Bytes || kind.array()).then_some(kind)
}
fn convert(a: &ArrayRef, to: Kind) -> Result<ArrayRef> {
    let from = Kind::from_arrow(a.data_type());
    let values = decode(from, a)?;
    let values = values
        .into_iter()
        .map(|v| to.cast(v))
        .collect::<Result<Vec<_>>>()?;
    array(to, values.iter())
}
fn escape(b: &[u8]) -> String {
    let mut out = String::with_capacity(b.len());
    for &b in b {
        match b {
            b'\\' => out.push_str("\\\\"),
            0 | 128.. => out.push_str(&format!("\\{b:03o}")),
            _ => out.push(b as char),
        }
    }
    out
}
fn interval(args: &[ArrayRef]) -> DfResult<ArrayRef> {
    let whole = |i: usize| args[i].as_any().downcast_ref::<Int64Array>();
    let (Some(parts), Some(secs)) = (
        (0..6).map(whole).collect::<Option<Vec<_>>>(),
        args[6].as_any().downcast_ref::<Float64Array>(),
    ) else {
        return exec_err!("invalid argument of make_interval");
    };
    let row = |i: usize| -> Option<Option<_>> {
        if args.iter().any(|a| a.is_null(i)) {
            return Some(None);
        }
        let [years, months, weeks, days, hours, mins] = std::array::from_fn(|n| parts[n].value(i));
        let nanos = (secs.value(i) * 1e6).round();
        if !nanos.is_finite() || nanos.abs() > i64::MAX as f64 / 1e3 {
            return None;
        }
        let time = hours
            .checked_mul(60)?
            .checked_add(mins)?
            .checked_mul(60_000_000_000)?
            .checked_add((nanos as i64).checked_mul(1000)?)?;
        let months = years.checked_mul(12)?.checked_add(months)?;
        let days = weeks.checked_mul(7)?.checked_add(days)?;
        Some(Some(IntervalMonthDayNanoType::make_value(
            months.try_into().ok()?,
            days.try_into().ok()?,
            time,
        )))
    };
    let values = (0..secs.len()).map(row).collect::<Option<Vec<_>>>();
    let Some(values) = values else {
        return exec_err!("interval out of range");
    };
    Ok(Arc::new(
        PrimitiveArray::<IntervalMonthDayNanoType>::from_iter(values),
    ))
}
/// Parts of months and days move to the next smaller unit.
fn scale(args: &[ArrayRef]) -> DfResult<ArrayRef> {
    let (Some(intervals), Some(factors)) = (
        args[0].as_primitive_opt::<IntervalMonthDayNanoType>(),
        args[1].as_any().downcast_ref::<Float64Array>(),
    ) else {
        return exec_err!("invalid interval arithmetic");
    };
    let row = |i: usize| -> Option<Option<_>> {
        if intervals.is_null(i) || factors.is_null(i) {
            return Some(None);
        }
        let (v, f) = (intervals.value(i), factors.value(i));
        let months = f64::from(v.months) * f;
        let days = f64::from(v.days) * f + months.fract() * 30.;
        let nanos = ((v.nanoseconds as f64 * f + days.fract() * 86_400e9) / 1e3).round() * 1e3;
        let whole = |v: f64| (v.abs() <= f64::from(i32::MAX)).then_some(v.trunc() as i32);
        if nanos.is_nan() || nanos.abs() >= i64::MAX as f64 {
            return None;
        }
        Some(Some(IntervalMonthDayNanoType::make_value(
            whole(months)?,
            whole(days)?,
            nanos as i64,
        )))
    };
    match (0..intervals.len()).map(row).collect::<Option<Vec<_>>>() {
        Some(values) => Ok(Arc::new(
            PrimitiveArray::<IntervalMonthDayNanoType>::from_iter(values),
        )),
        None => exec_err!("interval out of range"),
    }
}
/// `number * interval` in either order, and `interval / number`.
pub(super) fn arithmetic(left: &Expr, op: &ast::BinaryOperator, right: &Expr) -> Option<Expr> {
    fn interval(e: &Expr) -> bool {
        match e {
            Expr::Interval(_) => true,
            Expr::Nested(e) => interval(e),
            Expr::Cast { data_type, .. } => matches!(data_type, ast::DataType::Interval { .. }),
            Expr::Function(f) => {
                matches!(f.name.to_string().as_str(), "mdb_interval" | "mdb_scale")
            }
            _ => false,
        }
    }
    let (value, factor) = match op {
        ast::BinaryOperator::Multiply if interval(right) => (right, left.clone()),
        ast::BinaryOperator::Multiply if interval(left) => (left, right.clone()),
        ast::BinaryOperator::Divide if interval(left) => (
            left,
            Expr::BinaryOp {
                left: Box::new(Expr::Value(ast::Value::Number("1.0".into(), false).into())),
                op: ast::BinaryOperator::Divide,
                right: Box::new(Expr::Nested(Box::new(right.clone()))),
            },
        ),
        _ => return None,
    };
    Some(call("mdb_scale", vec![value.clone(), factor]))
}
impl ScalarUDFImpl for Local {
    fn name(&self) -> &str {
        self.name
    }
    fn aliases(&self) -> &[String] {
        &self.aliases
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[D]) -> DfResult<Vec<D>> {
        let count = match self.f {
            F::Clock(_) => 0,
            F::Interval => 7,
            F::Length | F::Scale => 2,
            _ => 1,
        };
        if types.len() != count {
            return plan_err!("{} expects {count} arguments", self.name);
        }
        let one = |t: &D| match special(t) {
            Some(kind) => Some(kind.arrow()),
            None if matches!(t, D::Utf8 | D::LargeUtf8 | D::Utf8View | D::Null) => Some(D::Utf8),
            None => None,
        };
        let wrong = || plan_err!("{} does not accept {}", self.name, types[0]);
        match self.f {
            F::Clock(_) => Ok(vec![]),
            F::Interval => Ok([vec![D::Int64; 6], vec![D::Float64]].concat()),
            F::Scale => Ok(vec![D::Interval(IntervalUnit::MonthDayNano), D::Float64]),
            F::Plain => Ok(vec![
                special(&types[0]).map_or(types[0].clone(), Kind::arrow),
            ]),
            F::Cast(kind) => match one(&types[0]) {
                Some(t) if t == D::Utf8 || t == kind.arrow() => Ok(vec![t]),
                Some(t) if kind.array() && special(&t).is_some_and(Kind::array) => Ok(vec![t]),
                // An empty ARRAY[] has no element type.
                _ if kind.array() && matches!(&types[0], D::List(f) if f.data_type().is_null()) => {
                    Ok(vec![kind.arrow()])
                }
                _ => wrong(),
            },
            F::Escape | F::Decode => match one(&types[0]) {
                Some(D::Binary | D::Utf8) => Ok(vec![D::Binary]),
                _ => wrong(),
            },
            F::Length | F::Cardinality => match &types[0] {
                t @ D::List(_) => Ok([vec![t.clone()], vec![D::Int64; count - 1]].concat()),
                D::Null => Ok([vec![Kind::TextArray.arrow()], vec![D::Int64; count - 1]].concat()),
                _ => wrong(),
            },
        }
    }
    fn return_type(&self, types: &[D]) -> DfResult<D> {
        Ok(match self.f {
            F::Cast(kind) => kind.arrow(),
            F::Plain if special(&types[0]).is_none() => types[0].clone(),
            F::Plain | F::Escape | F::Decode => D::Utf8,
            F::Length | F::Cardinality => D::Int32,
            F::Interval | F::Scale => D::Interval(IntervalUnit::MonthDayNano),
            F::Clock(_) => D::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if let F::Clock(at) = self.f {
            return Ok(ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(
                Some(at),
                Some("+00:00".into()),
            )));
        }
        let scalar = args
            .args
            .iter()
            .all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let args = ColumnarValue::values_to_arrays(&args.args)?;
        let first = &args[0];
        let result = match self.f {
            F::Cast(kind) if *first.data_type() == kind.arrow() => first.clone(),
            F::Cast(kind) => convert(first, kind).map_err(external)?,
            F::Plain if special(first.data_type()).is_none() => first.clone(),
            F::Plain => convert(first, Kind::Text).map_err(external)?,
            F::Escape => {
                let text = first
                    .as_binary::<i32>()
                    .iter()
                    .map(|b| b.map_or(Value::Null, |b| Value::Text(escape(b))))
                    .collect::<Vec<_>>();
                array(Kind::Text, text.iter()).map_err(external)?
            }
            F::Decode => {
                let text = first
                    .as_binary::<i32>()
                    .iter()
                    .map(|b| b.map(std::str::from_utf8).transpose())
                    .collect::<std::result::Result<StringArray, _>>()
                    .map_err(|_| {
                        let message = "invalid byte sequence for encoding \"UTF8\"";
                        external(crate::error::Error::new("22021", message))
                    })?;
                Arc::new(text)
            }
            F::Length | F::Cardinality => {
                let lists = first.as_list::<i32>();
                let dims = args.get(1).map(|a| {
                    a.as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                        .iter()
                        .collect::<Vec<_>>()
                });
                let sizes = (0..lists.len())
                    .map(|i| {
                        let n = lists.is_valid(i).then(|| lists.value_length(i))?;
                        // PostgreSQL has no dimensions for an empty array.
                        dims.as_ref()
                            .is_none_or(|d| n > 0 && d[i] == Some(1))
                            .then_some(n)
                    })
                    .collect::<datafusion::arrow::array::Int32Array>();
                Arc::new(sizes)
            }
            F::Interval => interval(&args)?,
            F::Scale => scale(&args)?,
            F::Clock(_) => unreachable!(),
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

pub(super) fn register(ctx: &SessionContext) {
    let clock = |name, at, aliases: &[&str]| {
        (
            name,
            F::Clock(at),
            aliases.iter().map(|s| s.to_string()).collect(),
        )
    };
    let all = [
        ("mdb_bytes", F::Cast(Kind::Bytes), vec![]),
        ("mdb_text_array", F::Cast(Kind::TextArray), vec![]),
        ("mdb_int_array", F::Cast(Kind::IntArray), vec![]),
        ("mdb_plain", F::Plain, vec![]),
        ("mdb_escape", F::Escape, vec![]),
        ("mdb_decode", F::Decode, vec![]),
        ("mdb_array_length", F::Length, vec![]),
        ("mdb_cardinality", F::Cardinality, vec![]),
        ("mdb_interval", F::Interval, vec![]),
        ("mdb_scale", F::Scale, vec![]),
        clock(
            "now",
            now(),
            &["current_timestamp", "transaction_timestamp"],
        ),
        clock("clock_timestamp", value::now(), &["statement_timestamp"]),
    ];
    for (name, f, aliases) in all {
        // The clocks are fixed for one statement, so filters with them are constant.
        let volatility = match f {
            F::Clock(_) => Volatility::Stable,
            _ => Volatility::Immutable,
        };
        let signature = match f {
            F::Clock(_) => Signature::nullary(volatility),
            _ => Signature::user_defined(volatility),
        };
        ctx.register_udf(ScalarUDF::from(Local {
            name,
            f,
            aliases,
            signature,
        }));
    }
}

#[cfg(test)]
mod tests {
    use crate::{engine::State, sql::query::select, value::Value};

    /// Results as in PostgreSQL 17.
    #[tokio::test]
    async fn functions_and_casts() {
        let state = State::initial("lab");
        let db = state.database("lab").unwrap();
        let text = |s: &str| Value::Text(s.into());
        for (sql, expected) in [
            (r"'\x4142'::bytea", Value::Bytes(b"AB".into())),
            (r"'\x4142'::bytea::text", text(r"\x4142")),
            (
                r"encode('\x41005cff'::bytea, 'escape')",
                text(r"A\000\\\377"),
            ),
            (r"encode('\x4142'::bytea, 'hex')", text("4142")),
            (r"convert_from('\xc3bc'::bytea, 'UTF8')", text("ü")),
            ("convert_from(NULL::bytea, 'UTF8')", Value::Null),
            (
                r#"convert_from('{"v":7}'::bytea, 'UTF8')::jsonb->>'v'"#,
                text("7"),
            ),
            (
                r#"to_char('2026-03-04 15:06:07Z'::timestamptz, 'YYYY-MM-DD"T"HH24:MI:00"Z"')"#,
                text("2026-03-04T15:06:00Z"),
            ),
            (
                "to_char('2026-03-04 15:06:07.089Z'::timestamptz, 'dd.mm.yy HH12:MI:SS.MS PM')",
                text("04.03.26 03:06:07.089 PM"),
            ),
            ("'{a,NULL}'::text[]::text", text("{a,NULL}")),
            ("array_length('{a,b}'::text[], 1)", Value::Int(2)),
            ("array_length('{}'::text[], 1)", Value::Null),
            ("array_length('{a}'::text[], 2)", Value::Null),
            ("array_length(NULL::text[], 1)", Value::Null),
            ("cardinality('{}'::text[])", Value::Int(0)),
            (
                "COALESCE(array_length('{}'::text[], 1), 0) = 0",
                Value::Bool(true),
            ),
            ("5 = ANY ('{1,5}'::bigint[])", Value::Bool(true)),
            ("5 = ANY ('{1,2}'::bigint[])", Value::Bool(false)),
            ("5 = ANY ('{}'::bigint[])", Value::Bool(false)),
            ("'b' = ANY ('{a,b}'::text[])", Value::Bool(true)),
            ("ARRAY['a','b'] = '{a,b}'::text[]", Value::Bool(true)),
            ("('{a,b}'::text[])[2]", text("b")),
            (
                "TIMESTAMPTZ '2025-01-01' + make_interval(secs => 90) = TIMESTAMPTZ '2025-01-01T00:01:30Z'",
                Value::Bool(true),
            ),
            (
                "TIMESTAMPTZ '2025-01-31' + make_interval(0, 1, 0, 1) = TIMESTAMPTZ '2025-03-01'",
                Value::Bool(true),
            ),
            (
                "TIMESTAMPTZ '2025-01-01' + interval '1 month 1 day' * 1.5 = TIMESTAMPTZ '2025-02-17T12:00:00Z'",
                Value::Bool(true),
            ),
            (
                "TIMESTAMPTZ '2025-01-01' + interval '1 hour' / 4 = TIMESTAMPTZ '2025-01-01T00:15:00Z'",
                Value::Bool(true),
            ),
            ("now() <= clock_timestamp()", Value::Bool(true)),
            ("CURRENT_TIMESTAMP = now()", Value::Bool(true)),
            ("EXTRACT(EPOCH FROM now()) > 1000", Value::Bool(true)),
            (
                "(date_trunc('hour', TIMESTAMPTZ '2025-01-01T10:47:03Z') + (EXTRACT(minute FROM TIMESTAMPTZ '2025-01-01T10:47:03Z')::int / 15 * 15) * interval '1 minute') = TIMESTAMPTZ '2025-01-01T10:45:00Z'",
                Value::Bool(true),
            ),
        ] {
            let out = select(db, &format!("SELECT {sql}"), 1).await;
            assert_eq!(
                out.map(|o| o.rows)
                    .unwrap_or_else(|e| panic!("{sql}: {e:?}")),
                [[expected]],
                "{sql}"
            );
        }
        for bad in [
            "make_interval(seconds => 1)",
            "'{a'::text[]",
            r"'\x4'::bytea",
            "'{a}'::bigint[]",
        ] {
            assert!(
                select(db, &format!("SELECT {bad}"), 1).await.is_err(),
                "{bad}"
            );
        }
    }
}
