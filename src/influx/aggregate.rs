use super::names::Class;
use super::parser::{Expr, Fill, Function as F, Item, Name, Operator};
use crate::{
    error::{Error, Result},
    schema::Mapping,
    sql::Measurement,
    value::{Field, Kind, Row, Value},
};
use std::collections::BTreeSet;

pub struct Select {
    pub col: usize,
    pub func: F,
    pub field: Field,
}
/// A result column, calculated from the inputs read by DataFusion.
pub struct Output {
    pub field: Field,
    pub calc: Calc,
}
pub enum Calc {
    Input(usize),
    Literal(Value),
    Neg(Box<Calc>),
    Binary(Box<Calc>, Operator, Box<Calc>),
}

fn input_kind(func: F, source: Kind) -> Kind {
    match func {
        F::Mean | F::Spread | F::Stddev => Kind::F64,
        F::Sum if matches!(source, Kind::I32 | Kind::I64) => Kind::I64,
        F::Sum if source != Kind::U64 => Kind::F64,
        F::Count => Kind::I64,
        _ => source,
    }
}
pub(super) fn needs_number(func: F) -> bool {
    !matches!(func, F::Raw | F::First | F::Last | F::Count)
}
fn not_numeric(name: &str) -> Error {
    Error::invalid(format!("expected numeric field {name}"))
}

/// The columns behind a name. A field with several kinds of value contributes
/// one of them: the requested kind, a number where needed, or else the first.
fn fields<'a>(
    source: &'a Measurement,
    name: &Name,
    class: Option<Class>,
    number: bool,
) -> Vec<&'a Mapping> {
    let mut found = Vec::<&Mapping>::new();
    let kind = |m: &Mapping| Class::of(source.schema.columns[m.idx].kind);
    for m in source.view.fields.iter().filter(|m| name.matches(&m.alias)) {
        if class.is_some() && kind(m) != class {
            continue;
        }
        match found.iter_mut().find(|f| f.alias == m.alias) {
            Some(f) if number && kind(m) == Some(Class::Number) => *f = m,
            Some(_) => (),
            None => found.push(m),
        }
    }
    found
}

/// Resolve math over single columns. Every reference gets its own input,
/// because the timestamp of a selector depends on the number of calls.
fn calculate(
    source: &Measurement,
    expr: &Expr,
    inputs: &mut Vec<Select>,
    names: &mut Vec<String>,
) -> Result<(Calc, Kind)> {
    Ok(match expr {
        Expr::Literal(v) => (
            Calc::Literal(v.clone()),
            if matches!(v, Value::Float(_)) {
                Kind::F64
            } else {
                Kind::I64
            },
        ),
        Expr::Column(func, column @ Name::Literal(name), class) => {
            let view = &source.view;
            let m = fields(source, column, *class, true)
                .into_iter()
                .chain(view.tags.iter().filter(|_| *func == F::Raw))
                .find(|m| m.alias == *name)
                .ok_or_else(|| Error::column(name))?;
            let kind = source.schema.columns[m.idx].kind;
            if !kind.numeric() && *func != F::Count {
                return Err(not_numeric(name));
            }
            let kind = input_kind(*func, kind);
            names.push(if *func == F::Raw {
                name.clone()
            } else {
                format!("{func:?}").to_lowercase()
            });
            inputs.push(Select {
                col: m.idx,
                func: *func,
                field: Field::new(name.clone(), kind),
            });
            (
                Calc::Input(inputs.len() - 1),
                if matches!(kind, Kind::I32 | Kind::I64 | Kind::U64) {
                    Kind::I64
                } else {
                    Kind::F64
                },
            )
        }
        Expr::Column(..) => return Err(Error::invalid("InfluxQL math needs single columns")),
        Expr::Neg(x) => {
            let (x, kind) = calculate(source, x, inputs, names)?;
            (Calc::Neg(Box::new(x)), kind)
        }
        Expr::Binary(a, op, b) => {
            let (a, left) = calculate(source, a, inputs, names)?;
            let (b, right) = calculate(source, b, inputs, names)?;
            let kind = if *op == Operator::Div || left == Kind::F64 || right == Kind::F64 {
                Kind::F64
            } else {
                Kind::I64
            };
            (Calc::Binary(Box::new(a), *op, Box::new(b)), kind)
        }
    })
}

fn integer(v: &Value) -> Option<i128> {
    match v {
        Value::Int(i) => Some((*i).into()),
        Value::Uint(i) => Some((*i).into()),
        _ => None,
    }
}
impl Calc {
    /// Evaluate over a row that starts with its timestamp.
    pub fn eval(&self, row: &Row) -> Result<Value> {
        match self {
            Self::Input(i) => Ok(row[i + 1].clone()),
            Self::Literal(v) => Ok(v.clone()),
            Self::Neg(x) => arithmetic(&x.eval(row)?, Operator::Mul, &Value::Int(-1)),
            Self::Binary(a, op, b) => arithmetic(&a.eval(row)?, *op, &b.eval(row)?),
        }
    }
}
/// InfluxDB 1.8 semantics: integers divide as floats and a zero divisor
/// yields zero. Overflow is an error here instead of wrapping around.
fn arithmetic(a: &Value, op: Operator, b: &Value) -> Result<Value> {
    let range = || Error::new("22003", "InfluxQL math result outside supported range");
    if op != Operator::Div
        && let (Some(a), Some(b)) = (integer(a), integer(b))
    {
        // Two 64-bit operands cannot overflow 128 bits.
        let v = match op {
            Operator::Add => a + b,
            Operator::Sub => a - b,
            Operator::Mul => a * b,
            _ if b == 0 => 0,
            _ => a % b,
        };
        return v.try_into().map(Value::Int).map_err(|_| range());
    }
    let (Some(a), Some(b)) = (a.number(), b.number()) else {
        return Ok(Value::Null);
    };
    if !a.is_finite() || !b.is_finite() || op == Operator::Rem && b == 0.0 {
        return Ok(Value::Null);
    }
    let v = match op {
        Operator::Add => a + b,
        Operator::Sub => a - b,
        Operator::Mul => a * b,
        Operator::Div if b == 0.0 => 0.0,
        Operator::Div => a / b,
        Operator::Rem => a % b,
    };
    if v.is_finite() {
        Ok(Value::Float(v))
    } else {
        Err(range())
    }
}

pub fn columns(source: &Measurement, items: &[Item]) -> Result<(Vec<Select>, Vec<Output>)> {
    let view = &source.view;
    let mut inputs = vec![];
    let mut outputs = vec![];
    let mut names = BTreeSet::new();
    let mut unique = |mut name: String| {
        if !names.insert(name.clone()) {
            let prefix = name.clone();
            for i in 1.. {
                name = format!("{prefix}_{i}");
                if names.insert(name.clone()) {
                    break;
                }
            }
        }
        name
    };
    for item in items {
        let Expr::Column(func, column, class) = &item.expr else {
            let mut parts = vec![];
            let (calc, kind) = calculate(source, &item.expr, &mut inputs, &mut parts)?;
            if parts.is_empty() {
                return Err(Error::invalid("a SELECT expression needs a field"));
            }
            let name = item.alias.clone().unwrap_or_else(|| parts.join("_"));
            outputs.push(Output {
                field: Field::new(unique(name), kind),
                calc,
            });
            if inputs.len() > 1024 {
                return Err(Error::limit("too many result columns"));
            }
            continue;
        };
        let func = *func;
        let explicit = matches!(column, Name::Literal(_));
        let iter = fields(source, column, *class, needs_number(func))
            .into_iter()
            .chain(
                view.tags
                    .iter()
                    .filter(|_| func == F::Raw && (explicit || matches!(column, Name::All))),
            );
        let mut matched = false;
        for m in iter.filter(|m| column.matches(&m.alias)) {
            matched = true;
            let source = source.schema.columns[m.idx].kind;
            if !source.numeric() && needs_number(func) {
                if explicit {
                    return Err(not_numeric(&m.alias));
                }
                continue;
            }
            let name = if let Some(alias) = &item.alias {
                alias.clone()
            } else if func == F::Raw {
                m.alias.clone()
            } else if explicit {
                format!("{func:?}").to_lowercase()
            } else {
                format!("{}_{}", format!("{func:?}").to_lowercase(), m.alias)
            };
            let field = Field::new(unique(name), input_kind(func, source));
            outputs.push(Output {
                field: field.clone(),
                calc: Calc::Input(inputs.len()),
            });
            inputs.push(Select {
                col: m.idx,
                field,
                func,
            });
            if inputs.len() > 1024 {
                return Err(Error::limit("too many result columns"));
            }
        }
        if !matched
            && let Name::Literal(n) = column
            && n != "time"
        {
            return Err(Error::column(n));
        }
    }
    if inputs.is_empty() {
        return Err(Error::invalid("no fields selected"));
    }
    if inputs.iter().any(|e| e.func == F::Raw) && inputs.iter().any(|e| e.func != F::Raw) {
        return Err(Error::unsupported(
            "group by tags instead of mixing columns and aggregates",
        ));
    }
    Ok((inputs, outputs))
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
