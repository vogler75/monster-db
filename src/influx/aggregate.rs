use super::parser::{Fill, Function as F, Item, Name};
use crate::{
    error::{Error, Result},
    sql::Measurement,
    value::{Field, Kind, Row, Value},
};
use std::collections::BTreeSet;

pub struct Select {
    pub col: usize,
    pub func: F,
    pub field: Field,
}
pub fn columns(source: &Measurement, items: &[Item]) -> Result<Vec<Select>> {
    let view = &source.view;
    let mut list = vec![];
    let mut names = BTreeSet::new();
    for item in items {
        let func = item.func;
        let explicit = matches!(item.column, Name::Literal(_));
        let iter = view.fields.iter().chain(
            view.tags
                .iter()
                .filter(|_| func == F::Raw && (explicit || matches!(item.column, Name::All))),
        );
        let mut matched = false;
        for m in iter.filter(|m| item.column.matches(&m.alias)) {
            matched = true;
            let source = source.schema.columns[m.idx].kind;
            if !source.numeric() && !matches!(func, F::Raw | F::First | F::Last | F::Count) {
                if explicit {
                    return Err(Error::invalid(format!(
                        "expected numeric field {}",
                        m.alias
                    )));
                }
                continue;
            }
            let kind = match func {
                F::Mean | F::Spread | F::Stddev => Kind::F64,
                F::Sum if matches!(source, Kind::I32 | Kind::I64) => Kind::I64,
                F::Sum if source != Kind::U64 => Kind::F64,
                F::Count => Kind::I64,
                _ => source,
            };
            let mut name = if let Some(alias) = &item.alias {
                alias.clone()
            } else if func == F::Raw {
                m.alias.clone()
            } else if explicit {
                format!("{func:?}").to_lowercase()
            } else {
                format!("{}_{}", format!("{func:?}").to_lowercase(), m.alias)
            };
            if !names.insert(name.clone()) {
                let prefix = name.clone();
                for i in 1.. {
                    name = format!("{prefix}_{i}");
                    if names.insert(name.clone()) {
                        break;
                    }
                }
            }
            list.push(Select {
                col: m.idx,
                field: Field::new(name, kind),
                func,
            });
            if list.len() > 1024 {
                return Err(Error::limit("too many result columns"));
            }
        }
        if !matched
            && let Name::Literal(n) = &item.column
            && n != "time"
        {
            return Err(Error::column(n));
        }
    }
    if list.is_empty() {
        return Err(Error::invalid("no fields selected"));
    }
    if list.iter().any(|e| e.func == F::Raw) && list.iter().any(|e| e.func != F::Raw) {
        return Err(Error::unsupported(
            "group by tags instead of mixing columns and aggregates",
        ));
    }
    Ok(list)
}

pub fn bucket(time: i64, (width, offset): (i64, i64)) -> Result<i64> {
    let t = i128::from(time);
    let w = i128::from(width);
    let o = i128::from(offset);
    ((t - o).div_euclid(w) * w + o)
        .try_into()
        .map_err(|_| Error::invalid("time window out of range"))
}
pub fn fill(rows: &mut [Row], policy: &Fill, cols: &[Select]) {
    for (col, s) in cols.iter().enumerate() {
        let j = col + 1;
        let mut prev: Option<usize> = None;
        for i in 0..rows.len() {
            if rows[i][j] == Value::Null {
                rows[i][j] = match policy {
                    Fill::Previous if prev.is_some() => rows[prev.unwrap()][j].clone(),
                    Fill::Constant(v) if s.field.kind.numeric() => Value::Float(*v),
                    Fill::Null if s.func == F::Count => Value::Int(0),
                    _ => Value::Null,
                };
                continue;
            }
            if matches!(policy, Fill::Linear)
                && let Some(p) = prev
                && i > p + 1
                && let (Some(a), Some(b)) = (rows[p][j].number(), rows[i][j].number())
            {
                let delta = (b - a) / (i - p) as f64;
                for (offset, row) in rows[p + 1..i].iter_mut().enumerate() {
                    row[j] = Value::Float(a + delta * (offset + 1) as f64)
                }
            }
            prev = Some(i)
        }
    }
}
