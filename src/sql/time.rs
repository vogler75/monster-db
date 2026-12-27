//! `time_bucket(width, time [, origin])` as in TimescaleDB.
//!
//! It is `date_bin` with other default origins: weeks start on Monday, and
//! months and years start in January. The width may also be a plain string.
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use datafusion::{
    common::{Result, ScalarValue, plan_err},
    functions::datetime::date_bin,
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
        sort_properties::{ExprProperties, SortProperties},
    },
    prelude::SessionContext,
};

const SECOND: i64 = 1_000_000_000;
/// Monday, 2000-01-03.
const MONDAY: i64 = 946_857_600 * SECOND;
/// 2000-01-01, for widths in months or years.
const JANUARY: i64 = 946_684_800 * SECOND;

fn utc() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeBucket {
    signature: Signature,
}
impl ScalarUDFImpl for TimeBucket {
    fn name(&self) -> &str {
        "time_bucket"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let text = |t: &DataType| matches!(t, Utf8 | LargeUtf8 | Utf8View | Null);
        if !(2..=3).contains(&types.len()) {
            return plan_err!("time_bucket expects a width, a time and optionally an origin");
        }
        if !matches!(types[0], Interval(_)) && !text(&types[0]) {
            return plan_err!("the width of time_bucket must be an interval such as '1 minute'");
        }
        let time = match &types[1] {
            t @ Timestamp(..) => t.clone(),
            Date32 | Date64 => Timestamp(TimeUnit::Nanosecond, None),
            t if text(t) => utc(),
            t => return plan_err!("time_bucket needs a timestamp, not {t}"),
        };
        let mut all = vec![Interval(IntervalUnit::MonthDayNano), time];
        match types.get(2) {
            None => {}
            Some(Timestamp(..) | Date32 | Date64) => all.push(utc()),
            Some(t) if text(t) => all.push(utc()),
            Some(t) => {
                return plan_err!("the origin of time_bucket must be a timestamp, not {t}");
            }
        }
        Ok(all)
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        date_bin().inner().return_type(types)
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 2 {
            let origin = match &args.args[0] {
                ColumnarValue::Scalar(ScalarValue::IntervalMonthDayNano(Some(w)))
                    if w.months != 0 =>
                {
                    JANUARY
                }
                _ => MONDAY,
            };
            let origin = ScalarValue::TimestampNanosecond(Some(origin), Some("+00:00".into()));
            args.args.push(ColumnarValue::Scalar(origin));
        }
        date_bin().inner().invoke_with_args(args)
    }
    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        date_bin().inner().output_ordering(input)
    }
}

pub(super) fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(TimeBucket {
        signature: Signature::user_defined(Volatility::Immutable),
    }));
}

#[cfg(test)]
mod tests {
    use crate::{engine::State, ingest, sql::query::select, value::Value};

    #[tokio::test]
    async fn time_bucket() {
        let mut state = State::initial("lab");
        let points = "power,tag=a value=1 1735689605\npower,tag=a value=3 1735689655\npower,tag=b value=8 1735689660";
        let cmd = ingest::prepare(&state, "lab", points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let db = state.database("lab").unwrap();
        let start = 1_735_689_600_000_000_000;
        let expected = [
            [
                Value::Time(start),
                Value::Text("a".into()),
                Value::Float(2.),
            ],
            [
                Value::Time(start + 60_000_000_000),
                Value::Text("b".into()),
                Value::Float(8.),
            ],
        ];
        for width in ["'1 minute'", "INTERVAL '1 minute'", "'60 seconds'"] {
            let sql = format!(
                "SELECT time_bucket({width}, time) AS time, tag, AVG(value) FROM power \
                 WHERE time >= '2025-01-01T00:00:00Z' GROUP BY 1, 2 ORDER BY time ASC"
            );
            assert_eq!(select(db, &sql, 10).await.unwrap().rows, expected, "{sql}");
        }
        // Grafana panels group a joined view over saved files the same way.
        let dir = tempfile::tempdir().unwrap();
        let (saved, _) = state.checkpoint(dir.path(), true).unwrap();
        let sql = "SELECT time_bucket('1 minute', p.time) AS time, p.tag, AVG(p.value) \
                   FROM (SELECT * FROM power) p JOIN (SELECT DISTINCT tag FROM power) t \
                   ON p.tag = t.tag WHERE p.tag LIKE '%' GROUP BY 1, 2 ORDER BY time";
        let out = select(saved.database("lab").unwrap(), sql, 10)
            .await
            .unwrap();
        assert_eq!(out.rows, expected);
        // Expected values are those of TimescaleDB.
        for (args, expected) in [
            (
                "'1 week', TIMESTAMPTZ '2025-01-01T12:00:00Z'",
                "2024-12-30T00:00:00Z",
            ),
            (
                "'1 day', TIMESTAMPTZ '2025-01-01T12:00:00Z'",
                "2025-01-01T00:00:00Z",
            ),
            (
                "'1 month', TIMESTAMPTZ '2025-02-17T12:00:00Z'",
                "2025-02-01T00:00:00Z",
            ),
            (
                "'1 year', TIMESTAMPTZ '2025-02-17T12:00:00Z'",
                "2025-01-01T00:00:00Z",
            ),
            (
                "'15 minutes', TIMESTAMPTZ '1999-12-31T23:59:00Z'",
                "1999-12-31T23:45:00Z",
            ),
            (
                "'1 hour', TIMESTAMPTZ '2025-01-01T12:10:00Z', TIMESTAMPTZ '2025-01-01T00:15:00Z'",
                "2025-01-01T11:15:00Z",
            ),
            ("'1 day', DATE '2025-01-01'", "2025-01-01T00:00:00Z"),
        ] {
            let sql = format!("SELECT time_bucket({args})::timestamptz = TIMESTAMPTZ '{expected}'");
            let out = select(db, &sql, 1).await.unwrap();
            assert_eq!(out.rows[0], [Value::Bool(true)], "{sql}");
        }
        for args in [
            "5, time",
            "'1 minute'",
            "'1 minute', value",
            "'1 day', time, 'Europe/Vienna'",
        ] {
            let sql = format!("SELECT time_bucket({args}) FROM power");
            assert!(select(db, &sql, 10).await.is_err(), "{sql}");
        }
    }
}
