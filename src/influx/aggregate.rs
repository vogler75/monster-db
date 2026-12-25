use super::{
    parser::{Fill, Function as F, Item, Name},
    scan::{Scan, compare},
};
use crate::{
    error::{Error, Result},
    table::Table,
    value::{Field, Kind, Row, Value},
};
use std::collections::BTreeSet;

pub struct Select {
    pub col: usize,
    pub func: F,
    pub field: Field,
}
pub fn columns(s: &mut Scan<'_>, t: &Table, items: &[Item]) -> Result<Vec<Select>> {
    let mut list = vec![];
    let mut names = BTreeSet::new();
    for item in items {
        let func = item.func;
        let explicit = matches!(item.column, Name::Literal(_));
        let iter = s.view.fields.iter().chain(
            s.view
                .tags
                .iter()
                .filter(|_| func == F::Raw && (explicit || matches!(item.column, Name::All))),
        );
        let mut matched = false;
        for m in iter.filter(|m| item.column.matches(&m.alias)) {
            matched = true;
            let source = t.schema.columns[m.idx].kind;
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
                col: s.add(m.idx),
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

#[derive(Default, Clone)]
pub struct Accumulator {
    n: i64,
    sum: f64,
    m2: f64,
    integer: i128,
    min: f64,
    max: f64,
    pub time: i64,
    picked: Value,
}
impl Accumulator {
    pub fn push(&mut self, func: F, v: &Value, t: i64) {
        if v == &Value::Null {
            return;
        }
        self.n += 1;
        let replace = match func {
            F::First => t < self.time,
            F::Last => t > self.time,
            F::Min | F::Max => compare(v, &self.picked).is_some_and(|o| {
                if o.is_eq() {
                    t < self.time
                } else if func == F::Min {
                    o.is_lt()
                } else {
                    o.is_gt()
                }
            }),
            F::Count => return,
            _ => {
                let x = v.number().unwrap_or_default();
                if func == F::Stddev {
                    let delta = x - self.sum;
                    self.sum += delta / self.n as f64;
                    self.m2 += delta * (x - self.sum);
                } else if func == F::Spread {
                    if self.n == 1 {
                        self.min = x;
                        self.max = x
                    }
                    self.min = self.min.min(x);
                    self.max = self.max.max(x);
                } else {
                    self.sum += x;
                    if let Value::Int(i) = v {
                        self.integer += i128::from(*i)
                    }
                    if let Value::Uint(i) = v {
                        self.integer += i128::from(*i)
                    }
                }
                return;
            }
        };
        if self.n == 1 || replace {
            self.picked = v.clone();
            self.time = t
        }
    }
    pub fn finish(self, c: &Select) -> Result<Value> {
        if self.n == 0 && c.func != F::Count {
            return Ok(Value::Null);
        }
        let overflow = || Error::new("22003", "aggregate result outside supported range");
        let v = match c.func {
            F::Count => Value::Int(self.n),
            F::Mean => Value::Float(self.sum / self.n as f64),
            F::Sum if c.field.kind == Kind::I64 => {
                Value::Int(self.integer.try_into().map_err(|_| overflow())?)
            }
            F::Sum if c.field.kind == Kind::U64 => {
                Value::Uint(self.integer.try_into().map_err(|_| overflow())?)
            }
            F::Sum => Value::Float(self.sum),
            F::Stddev if self.n < 2 => Value::Null,
            F::Stddev => Value::Float((self.m2 / (self.n - 1) as f64).sqrt()),
            F::Spread => Value::Float(self.max - self.min),
            _ => self.picked,
        };
        if matches!(v,Value::Float(x) if !x.is_finite()) {
            return Err(overflow());
        }
        Ok(v)
    }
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
