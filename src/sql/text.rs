//! `SUBSTRING(text FROM 'pattern')` with a regular expression.
//!
//! The parser accepts it, but the plan knows only positions. The rewriter
//! replaces it with this function if the second part is a string.
use arrow_schema::DataType;
use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::{
    common::{Result, ScalarValue, exec_err},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};
use regex::Regex;
use std::sync::Arc;

pub(super) const SUBSTRING: &str = "mdb_substring";

/// The first group of the pattern, or the whole match without a group.
fn find<'a>(re: &Regex, text: &'a str) -> Option<&'a str> {
    let found = re.captures(text)?;
    found
        .get(usize::from(re.captures_len() > 1))
        .map(|m| m.as_str())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Substring {
    signature: Signature,
}
impl ScalarUDFImpl for Substring {
    fn name(&self) -> &str {
        SUBSTRING
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(pattern))) = &args.args[1] else {
            return exec_err!("the pattern of SUBSTRING must be a string");
        };
        let re = match Regex::new(pattern) {
            Ok(re) => re,
            Err(e) => return exec_err!("invalid regular expression in SUBSTRING: {e}"),
        };
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => {
                let found: StringArray = a
                    .as_string::<i32>()
                    .iter()
                    .map(|s| s.and_then(|s| find(&re, s)))
                    .collect();
                ColumnarValue::Array(Arc::new(found) as ArrayRef)
            }
            ColumnarValue::Scalar(s) => {
                let text = s.try_as_str().flatten();
                let found = text.and_then(|s| find(&re, s)).map(str::to_owned);
                ColumnarValue::Scalar(ScalarValue::Utf8(found))
            }
        })
    }
}

pub(super) fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(Substring {
        signature: Signature::exact(vec![DataType::Utf8; 2], Volatility::Immutable),
    }));
}

#[cfg(test)]
mod tests {
    use crate::{engine::State, ingest, sql::query::select, value::Value};

    #[tokio::test]
    async fn substring_with_a_pattern() {
        let mut state = State::initial("lab");
        let points = "power,tag=PV.H1.PV0.Power value=1 60\npower,tag=PV.H1.PV0.Power value=3 90\n\
                      power,tag=PV.H1.PV12.Power value=8 60\npower,tag=Other value=5 60";
        let cmd = ingest::prepare(&state, "lab", points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let db = state.database("lab").unwrap();
        let text = |s: &str| Value::Text(s.into());
        let sql = r"SELECT CONCAT('day1-', SUBSTRING(tag FROM 'PV(\d+)\.Power$')) AS metric, AVG(value)
                    FROM power WHERE tag LIKE 'PV.H1.PV%.Power' GROUP BY 1 ORDER BY 1";
        assert_eq!(
            select(db, sql, 10).await.unwrap().rows,
            [
                [text("day1-0"), Value::Float(2.)],
                [text("day1-12"), Value::Float(8.)]
            ]
        );
        let out = select(
            db,
            r"SELECT SUBSTRING(tag FROM '\d+') FROM power WHERE value = 5",
            1,
        )
        .await
        .unwrap();
        assert_eq!(out.rows[0], [Value::Null]);
        // Results as in PostgreSQL. Positions keep their meaning.
        for (call, expected) in [
            ("'foobar' FROM 'o.b'", text("oob")),
            ("'foobar', 'o(.)b'", text("o")),
            ("'foobar' FROM '(x)|foo'", Value::Null),
            ("NULL FROM 'a'", Value::Null),
            ("'foobar' FROM 4", text("bar")),
            ("'foobar', 4", text("bar")),
            ("'foobar' FROM 2 FOR 3", text("oob")),
        ] {
            let out = select(db, &format!("SELECT SUBSTRING({call})"), 1)
                .await
                .unwrap();
            assert_eq!(out.rows[0], [expected], "{call}");
        }
        let sql = "SELECT 'foobar' ~ '^foo'";
        assert_eq!(
            select(db, sql, 1).await.unwrap().rows[0],
            [Value::Bool(true)]
        );
        let bad = select(db, "SELECT SUBSTRING('a' FROM '(')", 1).await;
        assert!(bad.unwrap_err().message.contains("regular expression"));
    }

    /// GROUP BY prefers the source column to an output column of the same name.
    #[tokio::test]
    async fn group_by_a_shadowed_name() {
        let mut state = State::initial("lab");
        let points = "power,tag=a value=1 60\npower,tag=a value=3 90";
        let cmd = ingest::prepare(&state, "lab", points, "s", 0).unwrap();
        state.apply(&cmd, 1).unwrap();
        let db = state.database("lab").unwrap();
        for (group, rows) in [("time", 2), ("1", 1)] {
            let sql = format!(
                "SELECT time_bucket('1 minute', time) + INTERVAL '1 day' AS time, AVG(value) \
                 FROM power GROUP BY {group}, tag ORDER BY 1"
            );
            assert_eq!(
                select(db, &sql, 10).await.unwrap().rows.len(),
                rows,
                "{sql}"
            );
        }
    }
}
