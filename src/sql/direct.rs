//! A short path for statements that find rows of one ordinary table by its key
//! or an index. Planning takes longer than reading a few rows. Everything that
//! is not evaluated here with the same result goes to the query planner.
use super::{dml, syntax, types};
use crate::{
    access::{Access, Bounds},
    engine::Database,
    error::{Error, Result},
    schema::{Schema, sortable},
    table::Table,
    value::{Field, Kind, Output, Row, Value},
};
use sqlparser::ast::{
    self, BinaryOperator as Op, Expr, SelectItem, SetExpr, Statement, TableFactor,
};
use std::{cmp::Ordering, collections::BTreeSet};

/// Rows that this path reads at most. The planner reads more in parallel and
/// can be cancelled.
const MAX_ROWS: usize = 5_000;
const MAX_BYTES: usize = 8 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum T {
    Int,
    Float,
    Text,
    Bool,
    Time,
    Interval,
    Other(Kind),
}
fn class(kind: Kind) -> T {
    match kind {
        Kind::I32 | Kind::I64 => T::Int,
        Kind::F64 => T::Float,
        Kind::Text => T::Text,
        Kind::Bool => T::Bool,
        Kind::Time => T::Time,
        other => T::Other(other),
    }
}
#[derive(Debug, Clone)]
enum E {
    Column(usize),
    /// An interval is a number of nanoseconds.
    Value(Value),
    /// A string whose type follows from the other operand.
    Unknown(String),
    Math(Op, Box<E>, Box<E>),
    Compare(Op, Box<E>, Box<E>),
    And(Box<E>, Box<E>),
    Or(Box<E>, Box<E>),
    Not(Box<E>),
    Null(Box<E>, bool),
    In(Box<E>, Vec<Value>),
}
impl E {
    fn columns(&self, out: &mut BTreeSet<usize>) {
        match self {
            Self::Column(i) => {
                out.insert(*i);
            }
            Self::Value(_) | Self::Unknown(_) => (),
            Self::Math(_, a, b) | Self::Compare(_, a, b) | Self::And(a, b) | Self::Or(a, b) => {
                a.columns(out);
                b.columns(out)
            }
            Self::Not(a) | Self::Null(a, _) | Self::In(a, _) => a.columns(out),
        }
    }
    fn eval(&self, row: &[Value]) -> Result<Value> {
        Ok(match self {
            Self::Column(i) => row[*i].clone(),
            Self::Value(v) => v.clone(),
            Self::Unknown(s) => Value::Text(s.clone()),
            Self::Math(op, a, b) => math(op, a.eval(row)?, b.eval(row)?)?,
            Self::Compare(op, a, b) => {
                let order = compare(&a.eval(row)?, &b.eval(row)?);
                order.map_or(Value::Null, |o| {
                    Value::Bool(match op {
                        Op::Eq => o == Ordering::Equal,
                        Op::NotEq => o != Ordering::Equal,
                        Op::Lt => o == Ordering::Less,
                        Op::LtEq => o != Ordering::Greater,
                        Op::Gt => o == Ordering::Greater,
                        _ => o != Ordering::Less,
                    })
                })
            }
            Self::And(a, b) => match a.eval(row)? {
                Value::Bool(false) => Value::Bool(false),
                a => match (a, b.eval(row)?) {
                    (_, Value::Bool(false)) => Value::Bool(false),
                    (Value::Null, _) | (_, Value::Null) => Value::Null,
                    _ => Value::Bool(true),
                },
            },
            Self::Or(a, b) => match a.eval(row)? {
                Value::Bool(true) => Value::Bool(true),
                a => match (a, b.eval(row)?) {
                    (_, Value::Bool(true)) => Value::Bool(true),
                    (Value::Null, _) | (_, Value::Null) => Value::Null,
                    _ => Value::Bool(false),
                },
            },
            Self::Not(a) => match a.eval(row)? {
                Value::Bool(b) => Value::Bool(!b),
                _ => Value::Null,
            },
            Self::Null(a, wanted) => Value::Bool((a.eval(row)? == Value::Null) == *wanted),
            Self::In(_, values) if values.is_empty() => Value::Bool(false),
            Self::In(a, values) => match a.eval(row)? {
                Value::Null => Value::Null,
                v if values.contains(&v) => Value::Bool(true),
                _ if values.contains(&Value::Null) => Value::Null,
                _ => Value::Bool(false),
            },
        })
    }
    fn holds(&self, row: &[Value]) -> Result<bool> {
        Ok(self.eval(row)? == Value::Bool(true))
    }
}
fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => None,
        (Value::Int(a), Value::Float(b)) => Some((*a as f64).total_cmp(b)),
        (Value::Float(a), Value::Int(b)) => Some(a.total_cmp(&(*b as f64))),
        (Value::Float(a), Value::Float(b)) => Some(a.total_cmp(b)),
        (Value::Int(a), Value::Int(b)) | (Value::Time(a), Value::Time(b)) => Some(a.cmp(b)),
        (Value::Text(a), Value::Text(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
        // Only compiled for equality.
        (a, b) => Some(if a == b {
            Ordering::Equal
        } else {
            Ordering::Less
        }),
    }
}
fn math(op: &Op, a: Value, b: Value) -> Result<Value> {
    let range = || Error::new("22003", "value out of range");
    Ok(match (a, b) {
        (Value::Null, _) | (_, Value::Null) => Value::Null,
        (Value::Int(a), Value::Int(b)) => Value::Int(
            match op {
                Op::Plus => a.checked_add(b),
                Op::Minus => a.checked_sub(b),
                Op::Multiply => a.checked_mul(b),
                _ if b == 0 => return Err(Error::new("22012", "division by zero")),
                _ => a.checked_div(b),
            }
            .ok_or_else(range)?,
        ),
        (Value::Time(a), Value::Int(b)) => Value::Time(
            match op {
                Op::Plus => a.checked_add(b),
                _ => a.checked_sub(b),
            }
            .ok_or_else(range)?,
        ),
        (a, b) => {
            let number = |v| match v {
                Value::Int(n) => Ok(n as f64),
                Value::Float(n) => Ok(n),
                _ => Err(Error::internal("unexpected operand")),
            };
            let (a, b) = (number(a)?, number(b)?);
            Value::Float(match op {
                Op::Plus => a + b,
                Op::Minus => a - b,
                Op::Multiply => a * b,
                _ => a / b,
            })
        }
    })
}
struct Scope<'a> {
    s: &'a Schema,
    /// The name of the table in this statement.
    name: String,
}
impl Scope<'_> {
    fn column(&self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Identifier(i) => self.s.idx(&syntax::ident(i)).ok(),
            Expr::CompoundIdentifier(p) if p.len() == 2 && syntax::ident(&p[0]) == self.name => {
                self.s.idx(&syntax::ident(&p[1])).ok()
            }
            _ => None,
        }
    }
    /// Give a string without a type the one of the other operand.
    fn agree(&self, a: &mut (E, T), b: &T) -> Option<()> {
        if let E::Unknown(text) = &a.0 {
            let kind = match b {
                T::Int => Kind::I64,
                T::Float => Kind::F64,
                T::Text => Kind::Text,
                T::Bool => Kind::Bool,
                T::Time => Kind::Time,
                T::Interval => return None,
                T::Other(kind) => *kind,
            };
            *a = (E::Value(kind.parse(text).ok()?), *b);
        }
        Some(())
    }
    fn pair(&self, left: &Expr, right: &Expr) -> Option<((E, T), (E, T))> {
        let (mut a, mut b) = (self.compile(left)?, self.compile(right)?);
        let (ta, tb) = (a.1, b.1);
        self.agree(&mut a, &tb)?;
        self.agree(&mut b, &ta)?;
        Some((a, b))
    }
    fn number(&self, e: &Expr) -> Option<f64> {
        let (e, t) = self.compile(e)?;
        match (e, t) {
            (E::Value(Value::Int(n)), T::Int) => Some(n as f64),
            (E::Value(Value::Float(n)), T::Float) => Some(n),
            _ => None,
        }
    }
    /// None if this path cannot evaluate the expression like the planner.
    fn compile(&self, e: &Expr) -> Option<(E, T)> {
        if let Some(i) = self.column(e) {
            return Some((E::Column(i), class(self.s.columns[i].kind)));
        }
        Some(match e {
            Expr::Nested(e) => self.compile(e)?,
            Expr::Value(v) => match &v.value {
                ast::Value::Boolean(b) => (E::Value(Value::Bool(*b)), T::Bool),
                ast::Value::Number(n, _) => match n.to_string().parse::<i64>() {
                    Ok(n) => (E::Value(Value::Int(n)), T::Int),
                    Err(_) => (
                        E::Value(Value::Float(n.to_string().parse().ok()?)),
                        T::Float,
                    ),
                },
                _ => {
                    let text = v.value.clone().into_string()?;
                    (E::Unknown(text), T::Text)
                }
            },
            Expr::TypedString(_) | Expr::Cast { .. } => {
                let kind = match e {
                    Expr::TypedString(t) => t.data_type.to_string(),
                    Expr::Cast { data_type, .. } => data_type.to_string(),
                    _ => return None,
                };
                let kind = Kind::from_name(&kind).ok()?;
                match dml::expr_literal(e, kind).ok()? {
                    Value::Null => return None,
                    v => (E::Value(v), class(kind)),
                }
            }
            Expr::UnaryOp {
                op: ast::UnaryOperator::Not,
                expr,
            } => {
                let (e, T::Bool) = self.compile(expr)? else {
                    return None;
                };
                (E::Not(Box::new(e)), T::Bool)
            }
            Expr::UnaryOp {
                op: ast::UnaryOperator::Minus,
                expr,
            } => match self.compile(expr)? {
                (E::Value(Value::Int(n)), t) => (E::Value(Value::Int(n.checked_neg()?)), t),
                (E::Value(Value::Float(n)), t) => (E::Value(Value::Float(-n)), t),
                _ => return None,
            },
            Expr::IsNull(e) => (E::Null(Box::new(self.compile(e)?.0), true), T::Bool),
            Expr::IsNotNull(e) => (E::Null(Box::new(self.compile(e)?.0), false), T::Bool),
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let item = self.compile(expr)?;
                let mut values = vec![];
                for e in list {
                    let mut value = self.compile(e)?;
                    self.agree(&mut value, &item.1)?;
                    match value {
                        (E::Value(v), t) if t == item.1 => values.push(v),
                        _ => return None,
                    }
                }
                let e = E::In(Box::new(item.0), values);
                let e = if *negated { E::Not(Box::new(e)) } else { e };
                (e, T::Bool)
            }
            Expr::AnyOp {
                left,
                compare_op: Op::Eq,
                right,
                ..
            } => {
                let (item, t) = self.compile(left)?;
                let values = match (self.compile(right)?.0, t) {
                    (E::Value(Value::IntArray(v)), T::Int) => {
                        let value = |n: Option<i64>| n.map_or(Value::Null, Value::Int);
                        v.into_iter().map(value).collect()
                    }
                    (E::Value(Value::TextArray(v)), T::Text) => {
                        let value = |s: Option<String>| s.map_or(Value::Null, Value::Text);
                        v.into_iter().map(value).collect()
                    }
                    _ => return None,
                };
                (E::In(Box::new(item), values), T::Bool)
            }
            Expr::Extract {
                field: ast::DateTimeField::Epoch,
                expr,
                ..
            } => match self.compile(expr)? {
                (E::Value(Value::Time(t)), _) => (E::Value(Value::Float(t as f64 / 1e9)), T::Float),
                _ => return None,
            },
            Expr::Function(f) => {
                if let Ok(v @ Value::Time(_)) = dml::expr_literal(e, Kind::Time) {
                    return Some((E::Value(v), T::Time));
                }
                if !f.name.to_string().eq_ignore_ascii_case("make_interval") {
                    return None;
                }
                let call = types::rewrite(f).ok()??;
                let (_, parts) = syntax::function(&call)?;
                let parts = parts
                    .into_iter()
                    .map(|e| self.number(e))
                    .collect::<Option<Vec<_>>>()?;
                let [years, months, weeks, days, hours, mins, secs] = parts[..] else {
                    return None;
                };
                if parts[..6].iter().any(|n| n.fract() != 0.) {
                    return None;
                }
                let micros =
                    ((((weeks * 7. + days) * 24. + hours) * 60. + mins) * 60. + secs) * 1e6;
                if years != 0. || months != 0. || micros.is_nan() || micros.abs() > 9e15 {
                    return None;
                }
                let nanos = micros.round() as i64 * 1000;
                (E::Value(Value::Int(nanos)), T::Interval)
            }
            Expr::BinaryOp {
                left,
                op: op @ (Op::And | Op::Or),
                right,
            } => {
                let ((a, T::Bool), (b, T::Bool)) = (self.compile(left)?, self.compile(right)?)
                else {
                    return None;
                };
                let (a, b) = (Box::new(a), Box::new(b));
                let e = if *op == Op::And {
                    E::And(a, b)
                } else {
                    E::Or(a, b)
                };
                (e, T::Bool)
            }
            Expr::BinaryOp { left, op, right } => {
                let ((a, ta), (b, tb)) = self.pair(left, right)?;
                let t = match (op, ta, tb) {
                    (Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq, a, b) => {
                        let numbers = |t| matches!(t, T::Int | T::Float);
                        let equality = matches!(op, Op::Eq | Op::NotEq);
                        let comparable = match a {
                            T::Int | T::Float => numbers(b),
                            T::Other(Kind::Bytes) => a == b,
                            T::Other(k) => a == b && equality && k.array(),
                            _ => a == b,
                        };
                        if !comparable {
                            return None;
                        }
                        T::Bool
                    }
                    (Op::Plus | Op::Minus, T::Time, T::Interval) => T::Time,
                    (Op::Plus | Op::Minus, T::Interval, T::Interval) => T::Interval,
                    (Op::Plus | Op::Minus | Op::Multiply | Op::Divide, T::Int, T::Int) => T::Int,
                    (
                        Op::Plus | Op::Minus | Op::Multiply | Op::Divide,
                        T::Int | T::Float,
                        T::Int | T::Float,
                    ) => T::Float,
                    _ => return None,
                };
                let (a, b) = (Box::new(a), Box::new(b));
                if t == T::Bool {
                    return Some((E::Compare(op.clone(), a, b), t));
                }
                let e = E::Math(op.clone(), a, b);
                let mut columns = BTreeSet::new();
                e.columns(&mut columns);
                if columns.is_empty() {
                    (E::Value(e.eval(&[]).ok()?), t)
                } else {
                    (e, t)
                }
            }
            _ => return None,
        })
    }
}

/// Collect the conditions that every row must meet.
fn bounds(e: &E, s: &Schema, out: &mut Bounds) {
    // Another number type in the condition has no exact place in the index.
    let fits = |i: usize, v: &Value| {
        matches!(
            (class(s.columns[i].kind), v),
            (T::Int, Value::Int(_))
                | (T::Text, Value::Text(_))
                | (T::Time, Value::Time(_))
                | (T::Bool, Value::Bool(_))
                | (T::Other(Kind::Bytes), Value::Bytes(_))
                | (T::Other(Kind::TextArray), Value::TextArray(_))
                | (T::Other(Kind::IntArray), Value::IntArray(_))
        )
    };
    match e {
        E::And(a, b) => {
            bounds(a, s, out);
            bounds(b, s, out)
        }
        E::Column(i) => out.equal(*i, Value::Bool(true)),
        E::Compare(op, a, b) => {
            let (i, v, op) = match (&**a, &**b) {
                (E::Column(i), E::Value(v)) => (*i, v, op.clone()),
                (E::Value(v), E::Column(i)) => {
                    let op = match op {
                        Op::Lt => Op::Gt,
                        Op::LtEq => Op::GtEq,
                        Op::Gt => Op::Lt,
                        Op::GtEq => Op::LtEq,
                        op => op.clone(),
                    };
                    (*i, v, op)
                }
                _ => return,
            };
            if !fits(i, v) {
                return;
            }
            match op {
                Op::Eq => out.equal(i, v.clone()),
                Op::Gt => out.above(i, v.clone(), false),
                Op::GtEq => out.above(i, v.clone(), true),
                Op::Lt => out.below(i, v.clone(), false),
                Op::LtEq => out.below(i, v.clone(), true),
                _ => (),
            }
        }
        E::In(a, values) => {
            if let E::Column(i) = &**a {
                let values = values
                    .iter()
                    .filter(|v| **v != Value::Null)
                    .cloned()
                    .collect::<Vec<_>>();
                if values.iter().all(|v| fits(*i, v)) {
                    out.one_of(*i, values)
                }
            }
        }
        _ => (),
    }
}
fn relation(from: &ast::TableWithJoins) -> Option<(String, String)> {
    let TableFactor::Table { name, alias, .. } = &from.relation else {
        return None;
    };
    // Any other option of the table reference belongs to the planner.
    let mut plain = from.clone();
    if let TableFactor::Table { alias, .. } = &mut plain.relation {
        *alias = None;
    }
    if plain.to_string() != name.to_string() {
        return None;
    }
    let table = syntax::name(name).ok()?;
    let name = match alias {
        Some(a) if a.columns.is_empty() => syntax::ident(&a.name),
        Some(_) => return None,
        None => table.clone(),
    };
    Some((table, name))
}

/// The order and number of rows that a SELECT asks for.
#[derive(Default)]
struct Shape {
    /// Columns and whether they are descending.
    order: Vec<(usize, bool)>,
    limit: Option<usize>,
}
struct Lookup<'a> {
    t: &'a Table,
    filter: Option<E>,
    access: Access,
}
impl<'a> Lookup<'a> {
    fn new(t: &'a Table, name: &str, selection: Option<&Expr>) -> Option<Self> {
        #[cfg(feature = "test-controls")]
        if crate::scan_stats::forced() {
            return None;
        }
        let s = &t.schema;
        #[cfg(test)]
        if crate::access::LEVEL.get() < 2 {
            return None;
        }
        if s.series {
            return None;
        }
        let scope = Scope {
            s,
            name: name.to_owned(),
        };
        let filter = match selection {
            Some(e) => match scope.compile(e)? {
                (e, T::Bool) => Some(e),
                _ => return None,
            },
            None => None,
        };
        let mut found = Bounds::default();
        if let Some(e) = &filter {
            bounds(e, s, &mut found)
        }
        let access = found.choose(s, &t.orders()).or_else(|| {
            (t.rows <= 1_000).then(|| Access {
                index: None,
                spans: vec![crate::secondary::Span::all()],
                fixed: 0,
            })
        })?;
        Some(Self { t, filter, access })
    }
    /// Read matching rows. Only these columns have their value.
    fn rows(&self, cols: &BTreeSet<usize>, shape: &Shape) -> Result<Option<Vec<Row>>> {
        let s = &self.t.schema;
        if shape.limit == Some(0) {
            return Ok(Some(vec![]));
        }
        let natural = shape.order.iter().all(|(_, desc)| !desc)
            && shape.order.len() <= s.primary.len()
            && shape.order.iter().zip(&s.primary).all(|(o, p)| o.0 == *p)
            && ordered_key(s, shape.order.len());
        let along = self.along(shape);
        let limit = shape.limit.filter(|_| natural || along);
        // The number of index entries decides between two plans. A few are
        // sorted by key. With many and a limit, go through the rows in the
        // order of their key and test the index entry in memory.
        let few = limit.map_or(MAX_ROWS, |n| n.saturating_mul(4).clamp(1_000, MAX_ROWS));
        let mut out = vec![];
        if self.access.index.is_none() || along {
            let mut keys = self.t.keys_in(&self.access);
            if limit.is_none() {
                let keys = keys.by_ref().take(MAX_ROWS + 1).collect::<Vec<_>>();
                if keys.len() > MAX_ROWS {
                    return Ok(None);
                }
                if !self.read(keys.into_iter(), cols, None, &mut out)? {
                    return Ok(None);
                }
            } else if !self.read(keys.take(MAX_ROWS), cols, limit, &mut out)? {
                return Ok(None);
            }
        } else {
            let mut keys = self
                .t
                .keys_in(&self.access)
                .take(few + 1)
                .collect::<Vec<_>>();
            if keys.len() <= few {
                keys.sort_unstable();
                if !self.read(keys.into_iter(), cols, limit, &mut out)? {
                    return Ok(None);
                }
            } else if limit.is_some() {
                let keys = self.t.keys_by_primary(&self.access);
                if !self.read(keys.take(MAX_ROWS), cols, limit, &mut out)? {
                    return Ok(None);
                }
            } else {
                return Ok(None);
            }
        }
        if !natural && !along {
            out = match sort(s, out, &shape.order) {
                // The planner can also sort by long values.
                Err(e) if e.code == "54000" => return Ok(None),
                sorted => sorted?,
            };
            out.truncate(shape.limit.unwrap_or(usize::MAX));
        }
        Ok(Some(out))
    }
    /// Whether the index already has the requested order.
    fn along(&self, shape: &Shape) -> bool {
        let Some(columns) = self
            .access
            .index
            .and_then(|i| self.t.orders()[i].columns().map(<[usize]>::to_vec))
        else {
            return false;
        };
        let rest = &columns[self.access.fixed.min(columns.len())..];
        !shape.order.is_empty()
            && self.access.spans.len() == 1
            && shape.order.len() <= rest.len()
            && shape
                .order
                .iter()
                .zip(rest)
                .all(|((i, desc), c)| i == c && !desc)
    }
    /// Returns false if the planner must read the rows, because there are too
    /// many keys or bytes for one step.
    fn read<'k>(
        &self,
        mut keys: impl Iterator<Item = &'k [u8]>,
        cols: &BTreeSet<usize>,
        limit: Option<usize>,
        out: &mut Vec<Row>,
    ) -> Result<bool> {
        let mut cols = cols.clone();
        if let Some(e) = &self.filter {
            e.columns(&mut cols)
        }
        let cols = cols.into_iter().collect::<Vec<_>>();
        let width = self.t.schema.columns.len();
        let most = self.t.batch_size(&cols).max(1);
        let mut seen = 0;
        let mut bytes = 0;
        let mut size = limit
            .map_or(most, |n| n.saturating_add(n / 4 + 8))
            .clamp(1, most);
        loop {
            let chunk = keys.by_ref().take(size).collect::<Vec<_>>();
            if chunk.is_empty() {
                return Ok(seen < MAX_ROWS || limit.is_none());
            }
            seen += chunk.len();
            for cells in self.t.read_keys(&chunk, &cols)? {
                let mut row = vec![Value::Null; width];
                for (&i, v) in cols.iter().zip(cells) {
                    row[i] = v;
                }
                if match &self.filter {
                    Some(e) => e.holds(&row)?,
                    None => true,
                } {
                    bytes += row.iter().map(Value::bytes).sum::<usize>();
                    if bytes > MAX_BYTES {
                        return Ok(false);
                    }
                    out.push(row);
                    if limit == Some(out.len()) {
                        return Ok(true);
                    }
                }
            }
            size = (size * 2).min(most);
        }
    }
}
/// Whether the encoded key sorts its first columns like SQL.
fn ordered_key(s: &Schema, columns: usize) -> bool {
    s.primary[..columns]
        .iter()
        .all(|&i| !matches!(s.columns[i].kind, Kind::Decimal(..)) && !s.columns[i].kind.array())
}
fn sort(s: &Schema, rows: Vec<Row>, order: &[(usize, bool)]) -> Result<Vec<Row>> {
    let mut keyed = rows
        .into_iter()
        .map(|row| {
            let mut key = vec![];
            for &(i, desc) in order {
                let start = key.len();
                sortable(s.columns[i].kind, &row[i], &mut key)?;
                if desc {
                    key[start..].iter_mut().for_each(|b| *b = !*b);
                }
            }
            Ok((key, row))
        })
        .collect::<Result<Vec<_>>>()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(keyed.into_iter().map(|(_, row)| row).collect())
}

/// Rows of an UPDATE or DELETE. None if the planner has to find them. With
/// `all`, each row is complete. Otherwise it has at least its key.
pub(super) fn find(
    t: &Table,
    from: &ast::TableWithJoins,
    selection: Option<&Expr>,
    all: bool,
) -> Result<Option<Vec<Row>>> {
    let Some((_, name)) = relation(from) else {
        return Ok(None);
    };
    let Some(lookup) = Lookup::new(t, &name, selection) else {
        return Ok(None);
    };
    let cols = if all {
        (0..t.schema.columns.len()).collect()
    } else {
        t.schema.primary.iter().copied().collect()
    };
    lookup.rows(&cols, &Shape::default())
}
/// The exclusive end of a condition such as `time < x`.
pub(super) fn before(
    s: &Schema,
    from: &ast::TableWithJoins,
    selection: Option<&Expr>,
) -> Option<i64> {
    let (_, name) = relation(from)?;
    let (e, _) = Scope { s, name }.compile(selection?)?;
    let E::Compare(op, a, b) = e else { return None };
    let time = |e: &E| matches!(e, E::Column(i) if Some(*i) == s.time());
    match (&*a, op, &*b) {
        (c, Op::Lt, E::Value(Value::Time(t))) | (E::Value(Value::Time(t)), Op::Gt, c)
            if time(c) =>
        {
            Some(*t)
        }
        (c, Op::LtEq, E::Value(Value::Time(t))) | (E::Value(Value::Time(t)), Op::GtEq, c)
            if time(c) =>
        {
            Some(t.saturating_add(1))
        }
        _ => None,
    }
}
/// Compute assignments from the values of each row.
pub(super) struct Assign(Vec<E>);
impl Assign {
    pub fn new(t: &Table, from: &ast::TableWithJoins, values: &[(usize, &Expr)]) -> Option<Self> {
        let (_, name) = relation(from)?;
        let scope = Scope { s: &t.schema, name };
        values
            .iter()
            .map(|(i, e)| {
                let kind = t.schema.columns[*i].kind;
                if let Some(e) = scope
                    .compile(e)
                    .filter(|(e, t)| !matches!(e, E::Unknown(_)) && *t == class(kind))
                {
                    return Some(e.0);
                }
                dml::expr_literal(e, kind).ok().map(E::Value)
            })
            .collect::<Option<_>>()
            .map(Self)
    }
    pub fn apply(&self, row: &[Value]) -> Result<Vec<Value>> {
        self.0.iter().map(|e| e.eval(row)).collect()
    }
}

/// Answer a SELECT of plain columns, or of one MIN or MAX.
pub(super) fn select(db: &Database, statement: &Statement, limit: usize) -> Result<Option<Output>> {
    let Statement::Query(q) = statement else {
        return Ok(None);
    };
    match plan(db, q) {
        Some((lookup, items, shape)) => {
            let bounded = Shape {
                limit: Some(
                    shape
                        .limit
                        .map_or(limit.saturating_add(1), |n| n.min(limit.saturating_add(1))),
                ),
                ..shape
            };
            let cols = items.iter().map(|(i, _)| *i);
            let cols = cols.chain(bounded.order.iter().map(|o| o.0)).collect();
            let Some(mut rows) = lookup.rows(&cols, &bounded)? else {
                return Ok(None);
            };
            let truncated = rows.len() > limit;
            rows.truncate(limit);
            let fields = items.iter().map(|(i, name)| {
                let c = &lookup.t.schema.columns[*i];
                Field {
                    name: name.clone(),
                    kind: c.kind,
                    nullable: c.nullable,
                }
            });
            let rows = rows
                .into_iter()
                .map(|row| items.iter().map(|(i, _)| row[*i].clone()).collect())
                .collect();
            let mut out = Output::select(fields.collect(), rows);
            out.truncated = truncated;
            Ok(Some(out))
        }
        None => Ok(None),
    }
}
type Items = Vec<(usize, String)>;
fn plan<'a>(db: &'a Database, q: &ast::Query) -> Option<(Lookup<'a>, Items, Shape)> {
    let SetExpr::Select(select) = q.body.as_ref() else {
        return None;
    };
    let [from] = &select.from[..] else {
        return None;
    };
    // Whatever remains without the parts below must be the simplest query.
    let mut plain = q.clone();
    plain.order_by = None;
    plain.limit_clause = None;
    plain.locks.clear();
    if let SetExpr::Select(s) = plain.body.as_mut() {
        s.projection = vec![SelectItem::UnnamedExpr(Expr::Identifier("x".into()))];
        s.from.clear();
        s.selection = None;
    }
    if plain.to_string() != "SELECT x" {
        return None;
    }
    let (table, name) = relation(from)?;
    let t = db.tables.get(&table)?;
    let scope = Scope {
        s: &t.schema,
        name: name.clone(),
    };
    let mut items = vec![];
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(o) if o.to_string().is_empty() => {
                let all = t.schema.columns.iter().enumerate();
                items.extend(all.map(|(i, c)| (i, c.name.clone())));
            }
            SelectItem::UnnamedExpr(e) => {
                let i = scope.column(e)?;
                items.push((i, t.schema.columns[i].name.clone()))
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                items.push((scope.column(expr)?, syntax::ident(alias)))
            }
            _ => return None,
        }
    }
    let mut shape = Shape::default();
    if let Some(order) = &q.order_by {
        let ast::OrderByKind::Expressions(list) = &order.kind else {
            return None;
        };
        if order.interpolate.is_some() {
            return None;
        }
        for o in list {
            let desc = match &o.options.sort {
                None | Some(ast::OrderBySort::Asc) => false,
                Some(ast::OrderBySort::Desc) => true,
                _ => return None,
            };
            if o.options.nulls_first.is_some() || o.with_fill.is_some() {
                return None;
            }
            let i = scope.column(&o.expr)?;
            // A plain name refers to a result column first.
            if let Expr::Identifier(name) = &o.expr {
                let name = syntax::ident(name);
                if items.iter().any(|(k, n)| *n == name && *k != i) {
                    return None;
                }
            }
            let c = &t.schema.columns[i];
            if c.nullable || matches!(class(c.kind), T::Other(_)) {
                return None;
            }
            shape.order.push((i, desc));
        }
    }
    match &q.limit_clause {
        None => (),
        Some(ast::LimitClause::LimitOffset {
            limit,
            offset: None,
            limit_by,
        }) if limit_by.is_empty() => {
            if let Some(e) = limit {
                match dml::expr_literal(e, Kind::I64).ok()? {
                    Value::Int(n) => shape.limit = Some(usize::try_from(n).ok()?),
                    _ => return None,
                }
            }
        }
        _ => return None,
    }
    let lookup = Lookup::new(t, &name, select.selection.as_ref())?;
    Some((lookup, items, shape))
}
