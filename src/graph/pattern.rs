//! Parse GRAPH_TABLE at the token boundary, before sqlparser parses the
//! surrounding statement. Keep parameters as real expression children, so
//! bind/describe, view validation and prepared statements still see them.
use super::{
    ddl::Cursor,
    topology::{Direction, Index, Link, Node, Topology, step},
    *,
};
use sqlparser::{
    ast::{Expr, FunctionArg, FunctionArgExpr, TableFactor},
    dialect::PostgreSqlDialect,
    tokenizer::{Span, Token, Tokenizer},
};
use std::cmp::Ordering;

mod fixed;
pub const MARKER: &str = "__mdb_pgq";
pub(crate) fn error_at(e: Error, kind: &str, span: Span) -> Error {
    if span == Span::empty() {
        return e;
    }
    e.context(&format!(
        "{kind} at line {}, column {} through line {}, column {}",
        span.start.line, span.start.column, span.end.line, span.end.column
    ))
}
pub fn normalize(tokens: &[Token], locations: &[Span]) -> Result<(Vec<Token>, Vec<Span>)> {
    let mut spans = Vec::with_capacity(tokens.len());
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        if matches!(&tokens[i],Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("GRAPH_TABLE"))
            && tokens.get(i + 1) == Some(&Token::LParen)
        {
            let from = i + 2;
            let mut end = from;
            let mut depth = 1;
            while end < tokens.len() {
                match tokens[end] {
                    Token::LParen => depth += 1,
                    Token::RParen => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => (),
                }
                end += 1;
            }
            if depth != 0 {
                return Err(error_at(
                    Error::syntax("unclosed GRAPH_TABLE"),
                    "GRAPH_TABLE",
                    locations[i],
                ));
            }
            let span = Span::new(locations[i].start, locations[end].end);
            let body = &tokens[from..end];
            Pattern::parse(body).map_err(|e| error_at(e, "GRAPH_TABLE", span))?;
            let inner = body
                .iter()
                .map(|t| match t {
                    Token::SingleQuotedString(s) => literal(s),
                    Token::Word(w) if w.quote_style == Some('"') => ident(&w.value),
                    _ => t.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ");
            out.extend([
                Token::make_word(MARKER, None),
                Token::LParen,
                Token::SingleQuotedString(inner),
            ]);
            spans.extend([span, locations[i + 1], span]);
            for (j, t) in body
                .iter()
                .enumerate()
                .filter(|(_, v)| matches!(v, Token::Placeholder(_)))
            {
                spans.extend([locations[from + j]; 2]);
                out.extend([Token::Comma, t.clone()]);
            }
            out.push(Token::RParen);
            spans.push(locations[end]);
            i = end + 1;
        } else {
            out.push(tokens[i].clone());
            spans.push(locations[i]);
            i += 1;
        }
    }
    Ok((out, spans))
}

/// Persistent views and catalog clients must see valid, portable SQL/PGQ,
/// never a private parser placeholder. Only a parsed, validated marker can
/// reach this display path. It is not executed as a user table function.
pub(crate) fn render<T: sqlparser::ast::VisitMut + std::fmt::Display>(
    mut sql: T,
) -> Result<String> {
    use sqlparser::ast::{Ident, ObjectName, VisitorMut};
    use std::ops::ControlFlow;
    struct Restore;
    impl VisitorMut for Restore {
        type Break = Error;
        fn post_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<Error> {
            match Pattern::from_factor(f) {
                Ok(None) => return ControlFlow::Continue(()),
                Err(e) => return ControlFlow::Break(e),
                Ok(Some(_)) => {}
            }
            if let TableFactor::Table { name, args, .. } = f
                && let Some(a) = args.as_ref()
                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))) =
                    a.args.first()
                && let sqlparser::ast::Value::SingleQuotedString(raw) = &v.value
            {
                *name = ObjectName::from(Ident::new(format!("GRAPH_TABLE ({raw})")));
                *args = None;
            }
            ControlFlow::Continue(())
        }
    }
    if let ControlFlow::Break(e) = sql.visit(&mut Restore) {
        return Err(e);
    }
    Ok(sql.to_string())
}

#[derive(Clone, Debug)]
struct Property {
    var: String,
    name: String,
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum Agg {
    Count,
    Min,
    Max,
}
#[derive(Debug)]
struct Output {
    prop: Property,
    agg: Option<Agg>,
    name: String,
}
#[derive(Debug)]
enum Operand {
    Prop(Property),
    Literal(Value),
    Param(usize),
    In(Vec<String>),
}
#[derive(Debug)]
struct Test {
    left: Property,
    op: Token,
    right: Operand,
}
#[derive(Debug)]
struct ElementVar {
    var: String,
    label: Option<String>,
    tests: Vec<Test>,
}
#[derive(Debug)]
struct Hop {
    edge: ElementVar,
    dir: Direction,
    lo: usize,
    hi: usize,
    repeated: bool,
    to: ElementVar,
}
#[derive(Debug)]
pub struct Pattern {
    pub graph: String,
    span: Span,
    pub(super) snapshot: Option<String>,
    first: ElementVar,
    hops: Vec<Hop>,
    tests: Vec<Test>,
    outputs: Vec<Output>,
    slots: usize,
}
struct Parser<'a> {
    c: Cursor<'a>,
    slots: usize,
}
impl Parser<'_> {
    fn prop(&mut self) -> Result<Property> {
        let var = self.c.id()?;
        self.c.need(Token::Period)?;
        Ok(Property {
            var,
            name: self.c.id()?,
        })
    }
    fn tests(&mut self) -> Result<Vec<Test>> {
        let mut v = vec![];
        if !self.c.eat("WHERE") {
            return Ok(v);
        }
        loop {
            let left = self.prop()?;
            if self.c.eat("IN") {
                self.c.need(Token::LParen)?;
                let mut values = vec![];
                loop {
                    let [Token::SingleQuotedString(s), tail @ ..] = self.c.0 else {
                        return Err(Error::invalid("expected string in PGQ IN list"));
                    };
                    self.c.0 = tail;
                    values.push(s.clone());
                    if !self.c.take(Token::Comma) {
                        break;
                    }
                }
                self.c.need(Token::RParen)?;
                v.push(Test {
                    left,
                    op: Token::Eq,
                    right: Operand::In(values),
                });
                if self.c.eat("AND") {
                    continue;
                }
                break;
            }
            let [
                op @ (Token::Eq | Token::Neq | Token::Lt | Token::Gt | Token::LtEq | Token::GtEq),
                rest @ ..,
            ] = self.c.0
            else {
                return Err(Error::unsupported(
                    "PGQ predicates require a comparison joined by AND",
                ));
            };
            self.c.0 = rest;
            let right = match self.c.0 {
                [Token::SingleQuotedString(s), tail @ ..] => {
                    self.c.0 = tail;
                    Operand::Literal(Value::Text(s.clone()))
                }
                [Token::Number(n, _), tail @ ..] => {
                    self.c.0 = tail;
                    Operand::Literal(Value::Int(
                        n.parse()
                            .map_err(|_| Error::invalid("expected integer property filter"))?,
                    ))
                }
                [Token::Placeholder(s), tail @ ..] if s.starts_with('$') => {
                    self.c.0 = tail;
                    self.slots += 1;
                    Operand::Param(self.slots - 1)
                }
                _ => Operand::Prop(self.prop()?),
            };
            v.push(Test {
                left,
                op: op.clone(),
                right,
            });
            if !self.c.eat("AND") {
                break;
            }
        }
        Ok(v)
    }
    fn element(&mut self, vertex: bool) -> Result<ElementVar> {
        self.c.need(if vertex {
            Token::LParen
        } else {
            Token::LBracket
        })?;
        let var = self.c.id()?;
        let label = self.c.eat("IS").then(|| self.c.id()).transpose()?;
        let tests = self.tests()?;
        self.c.need(if vertex {
            Token::RParen
        } else {
            Token::RBracket
        })?;
        Ok(ElementVar { var, label, tests })
    }
    fn bound(&mut self) -> Result<usize> {
        let [Token::Number(n, _), tail @ ..] = self.c.0 else {
            return Err(Error::unsupported(
                "PGQ requires finite {min,max} repetition",
            ));
        };
        self.c.0 = tail;
        n.parse().map_err(|_| Error::invalid("invalid PGQ depth"))
    }
    fn hop(&mut self) -> Result<Hop> {
        let incoming =
            self.c.take(Token::CustomBinaryOperator("<-".into())) || self.c.take(Token::Lt);
        if !incoming || self.c.0.first() == Some(&Token::Minus) {
            self.c.need(Token::Minus)?;
        }
        let edge = self.element(false)?;
        let dir = if incoming {
            self.c.need(Token::Minus)?;
            Direction::In
        } else if self.c.take(Token::Arrow) {
            Direction::Out
        } else {
            self.c.need(Token::Minus)?;
            Direction::Both
        };
        let repeated = self.c.take(Token::LBrace);
        let (lo, hi) = if repeated {
            let lo = self.bound()?;
            let hi = if self.c.take(Token::Comma) {
                self.bound()?
            } else {
                lo
            };
            self.c.need(Token::RBrace)?;
            if lo == 0 || hi < lo || hi > MAX_DEPTH {
                return Err(Error::invalid("PGQ depth requires 1 <= min <= max <= 32"));
            }
            (lo, hi)
        } else {
            (1, 1)
        };
        if matches!(self.c.0.first(), Some(Token::Plus | Token::Mul)) {
            return Err(Error::unsupported("unbounded graph repetition is disabled"));
        }
        let to = self.element(true)?;
        Ok(Hop {
            edge,
            dir,
            lo,
            hi,
            repeated,
            to,
        })
    }
    fn output(&mut self) -> Result<Output> {
        let agg = if self.c.0.get(1) == Some(&Token::LParen) {
            let op = self.c.id()?;
            self.c.need(Token::LParen)?;
            Some(match op.as_str() {
                "count" => Agg::Count,
                "min" => Agg::Min,
                "max" => Agg::Max,
                _ => {
                    return Err(Error::unsupported(
                        "expected COUNT, MIN or MAX of an edge property",
                    ));
                }
            })
        } else {
            None
        };
        let prop = self.prop()?;
        if agg.is_some() {
            self.c.need(Token::RParen)?
        }
        let name = if self.c.eat("AS") {
            self.c.id()?
        } else {
            prop.name.clone()
        };
        Ok(Output { prop, agg, name })
    }
}
impl Pattern {
    fn parse(tokens: &[Token]) -> Result<Self> {
        if tokens.len() > 2048 {
            return Err(Error::limit("graph pattern too large"));
        }
        let mut p = Parser {
            c: Cursor(tokens),
            slots: 0,
        };
        let graph = p.c.id()?;
        p.c.word("MATCH")?;
        let first = p.element(true)?;
        let mut hops = vec![];
        let mut max = 0;
        while matches!(
            p.c.0.first(),
            Some(Token::Minus | Token::Lt | Token::CustomBinaryOperator(_))
        ) {
            let hop = p.hop()?;
            max += hop.hi;
            if max > MAX_DEPTH {
                return Err(Error::limit("graph pattern exceeds 32 hops"));
            }
            hops.push(hop);
        }
        let tests = p.tests()?;
        p.c.word("COLUMNS")?;
        p.c.need(Token::LParen)?;
        let mut outputs = vec![p.output()?];
        while p.c.take(Token::Comma) {
            outputs.push(p.output()?);
        }
        p.c.need(Token::RParen)?;
        if !p.c.0.is_empty() {
            return Err(Error::syntax("unexpected tokens in GRAPH_TABLE"));
        }
        Ok(Self {
            graph,
            span: Span::empty(),
            snapshot: None,
            first,
            hops,
            tests,
            outputs,
            slots: p.slots,
        })
    }
    pub fn from_factor(f: &TableFactor) -> Result<Option<(Self, Vec<Expr>)>> {
        let TableFactor::Table {
            name,
            alias,
            args: Some(args),
            ..
        } = f
        else {
            return Ok(None);
        };
        if name.to_string() != MARKER {
            return Ok(None);
        }
        let mut iter = args.args.iter().map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(v)) => Ok(v.clone()),
            _ => Err(Error::syntax("invalid PGQ parameter")),
        });
        let Some(Expr::Value(s)) = iter.next().transpose()? else {
            return Err(Error::syntax("invalid graph pattern"));
        };
        let sqlparser::ast::Value::SingleQuotedString(raw) = s.value else {
            return Err(Error::syntax("invalid graph pattern"));
        };
        let mut tokens = Tokenizer::new(&PostgreSqlDialect {}, &raw)
            .tokenize()
            .map_err(|e| Error::syntax(e.to_string()))?;
        tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
        let mut pat = Self::parse(&tokens)?;
        if let Some(id) = name.0[0].as_ident() {
            pat.span = id.span;
        }
        pat.snapshot = alias
            .as_ref()
            .map(|a| crate::sql::syntax::ident(&a.name))
            .filter(|n| n.starts_with("__mdb_at_"));
        let params = iter.collect::<Result<Vec<_>>>()?;
        if params.len() != pat.slots {
            return Err(Error::syntax("missing graph binding"));
        }
        Ok(Some((pat, params)))
    }
    pub fn definition<'a>(&self, db: &'a Database) -> Result<&'a Definition> {
        db.graph(&self.graph)
            .map_err(|e| error_at(e, "GRAPH_TABLE", self.span))
    }
    pub fn schema(&self, db: &Database, g: &Definition) -> Result<Vec<Column>> {
        Ok(self.layout(db, g)?.0)
    }
    pub fn layout(&self, db: &Database, g: &Definition) -> Result<(Vec<Column>, Vec<Kind>)> {
        self.validate(db, g)
            .map_err(|e| error_at(e, "GRAPH_TABLE", self.span))
    }
    fn validate(&self, db: &Database, g: &Definition) -> Result<(Vec<Column>, Vec<Kind>)> {
        let mut vars = BTreeMap::new();
        let mut outputs = BTreeSet::new();
        let mut insert = |v: &ElementVar, edge: bool, repeated: bool| -> Result<()> {
            let label = if edge {
                &g.projection.edge.label
            } else {
                &g.projection.vertex.label
            };
            if v.label.as_ref().is_some_and(|l| l != label) {
                return Err(Error::invalid(format!("unknown label on {}", v.var)));
            }
            if vars.insert(v.var.clone(), (edge, repeated)).is_some() {
                return Err(Error::invalid("use unique graph variables"));
            }
            Ok(())
        };
        insert(&self.first, false, false)?;
        for hop in &self.hops {
            insert(&hop.edge, true, hop.repeated)?;
            insert(&hop.to, false, false)?;
        }
        let kind = |p: &Property, group: bool, inside: Option<&str>| -> Result<Kind> {
            let &(edge, repeated) = vars
                .get(&p.var)
                .ok_or_else(|| Error::invalid(format!("unknown graph variable {}", p.var)))?;
            if inside.is_some_and(|v| v != p.var) {
                return Err(Error::unsupported(
                    "an element filter can only reference that element",
                ));
            }
            if inside.is_none() && group != repeated {
                return Err(Error::invalid("aggregate only repeated edge properties"));
            }
            let elem = if edge {
                &g.projection.edge
            } else {
                &g.projection.vertex
            };
            if !elem.properties.contains(&p.name) {
                return Err(Error::column(&p.name));
            }
            if g.managed() {
                return Ok(match p.name.as_str() {
                    "valid_from" | "valid_to" => Kind::Time,
                    "properties" => Kind::Jsonb,
                    _ => Kind::Text,
                });
            }
            let s = &db.table(&elem.table)?.schema;
            Ok(s.columns[s.idx(&p.name)?].kind)
        };
        let mut slots = vec![Kind::Text; self.slots];
        let mut check = |tests: &[Test], inside: Option<&str>| -> Result<()> {
            for t in tests {
                let ty = kind(&t.left, false, inside)?;
                let rhs = match &t.right {
                    Operand::Literal(v) => v.kind().unwrap_or(ty),
                    Operand::Prop(p) => kind(p, false, inside)?,
                    Operand::Param(i) => {
                        slots[*i] = ty;
                        ty
                    }
                    Operand::In(_) => Kind::Text,
                };
                if rhs != ty && !(rhs.numeric() && ty.numeric()) {
                    return Err(Error::new("42804", "graph comparison type mismatch"));
                }
            }
            Ok(())
        };
        for v in std::iter::once(&self.first).chain(self.hops.iter().flat_map(|h| [&h.edge, &h.to]))
        {
            check(&v.tests, Some(&v.var))?;
        }
        check(&self.tests, None)?;
        let columns = self
            .outputs
            .iter()
            .map(|o| {
                if !outputs.insert(o.name.clone()) {
                    return Err(Error::new("42701", "duplicate GRAPH_TABLE column alias"));
                }
                let k = kind(&o.prop, o.agg.is_some(), None)?;
                Ok(Column::new(
                    &o.name,
                    if o.agg == Some(Agg::Count) {
                        Kind::I64
                    } else {
                        k
                    },
                    Role::Attribute,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((columns, slots))
    }
}

/// Derive bind types from projected properties even if the topology is empty.
/// No adjacency index or sample scan is needed for wire protocol Describe.
#[derive(Default)]
pub(crate) struct Hints {
    pub output: BTreeMap<String, Option<Kind>>,
    pub params: Vec<(Expr, Kind)>,
}
pub(crate) fn hints(statement: &sqlparser::ast::Statement, db: &Database) -> Result<Hints> {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;
    struct Inspect<'a> {
        db: &'a Database,
        hints: Hints,
    }
    impl Inspect<'_> {
        fn inspect(&mut self, f: &TableFactor) -> Result<()> {
            let Some((pattern, params)) = Pattern::from_factor(f)? else {
                return Ok(());
            };
            let (columns, types) = pattern.layout(self.db, pattern.definition(self.db)?)?;
            for c in columns {
                self.hints
                    .output
                    .entry(c.name)
                    .and_modify(|k| {
                        if *k != Some(c.kind) {
                            *k = None
                        }
                    })
                    .or_insert(Some(c.kind));
            }
            self.hints.params.extend(params.into_iter().zip(types));
            Ok(())
        }
    }
    impl Visitor for Inspect<'_> {
        type Break = Error;
        fn pre_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<Error> {
            match self.inspect(f) {
                Ok(()) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
    }
    let mut inspect = Inspect {
        db,
        hints: Hints::default(),
    };
    if let ControlFlow::Break(e) = statement.visit(&mut inspect) {
        return Err(e);
    }
    Ok(inspect.hints)
}

fn param(e: &Expr) -> Result<Value> {
    use sqlparser::ast::Value as V;
    match e {
        Expr::Value(v) => match &v.value {
            V::SingleQuotedString(s) => Ok(Value::Text(s.clone())),
            V::Null => Ok(Value::Null),
            V::Number(n, _) => Kind::I64.parse(n),
            V::Boolean(b) => Ok(Value::Bool(*b)),
            _ => Err(Error::invalid("expected a bound graph parameter")),
        },
        Expr::Cast {
            expr, data_type, ..
        } => {
            let value = param(expr)?;
            if value == Value::Null {
                return Ok(value);
            }
            Kind::from_name(&data_type.to_string())?.parse(&value.to_string())
        }
        _ => Err(Error::invalid(
            "only bound scalar values are accepted in patterns",
        )),
    }
}
fn compare(a: &Value, b: &Value) -> Result<Option<Ordering>> {
    if a == &Value::Null || b == &Value::Null {
        return Ok(None);
    }
    Ok(match (a, b) {
        (Value::Int(l), Value::Int(r)) | (Value::Time(l), Value::Time(r)) => Some(l.cmp(r)),
        (Value::Uint(l), Value::Uint(r)) => Some(l.cmp(r)),
        (Value::Text(l), Value::Text(r)) => Some(l.cmp(r)),
        (Value::Bool(l), Value::Bool(r)) => Some(l.cmp(r)),
        (Value::Float(l), Value::Float(r)) => l.partial_cmp(r),
        (Value::Uint(l), Value::Int(r)) => Some(i128::from(*l).cmp(&i128::from(*r))),
        (Value::Int(l), Value::Uint(r)) => Some(i128::from(*l).cmp(&i128::from(*r))),
        (Value::Uint(l), Value::Float(r)) => (*l as f64).partial_cmp(r),
        (Value::Float(l), Value::Uint(r)) => l.partial_cmp(&(*r as f64)),
        (Value::Int(l), Value::Float(r)) => (*l as f64).partial_cmp(r),
        (Value::Float(l), Value::Int(r)) => l.partial_cmp(&(*r as f64)),
        _ => {
            return Err(Error::new(
                "42804",
                "unsupported or incompatible graph property comparison",
            ));
        }
    })
}

fn passes(tests: &[Test], params: &[Value], get: impl Fn(&Property) -> Value) -> Result<bool> {
    for t in tests {
        let a = get(&t.left);
        let b = match &t.right {
            Operand::Prop(p) => get(p),
            Operand::Literal(v) => v.clone(),
            Operand::In(values) => {
                if a.text().is_some_and(|s| values.iter().any(|k| k == s)) {
                    continue;
                }
                return Ok(false);
            }
            Operand::Param(i) => params[*i].clone(),
        };
        let Some(ord) = compare(&a, &b)? else {
            return Ok(false);
        };
        if !match t.op {
            Token::Eq => ord.is_eq(),
            Token::Neq => !ord.is_eq(),
            Token::Lt => ord.is_lt(),
            Token::LtEq => ord.is_le(),
            Token::Gt => ord.is_gt(),
            Token::GtEq => ord.is_ge(),
            _ => false,
        } {
            return Ok(false);
        }
    }
    Ok(true)
}
struct Walk<'a> {
    nodes: Vec<&'a Node>,
    edges: Vec<Vec<&'a Link>>,
    params: Vec<Value>,
    out: Vec<Row>,
    bytes: usize,
    work: usize,
}
impl Pattern {
    fn property(&self, w: &Walk<'_>, prop: &Property) -> Value {
        if prop.var == self.first.var {
            return w.nodes[0].get(&prop.name);
        }
        for (i, h) in self.hops.iter().enumerate() {
            if prop.var == h.to.var {
                return w.nodes[i + 1].get(&prop.name);
            }
            if prop.var == h.edge.var {
                return w.edges[i][0].get(&prop.name);
            }
        }
        Value::Null
    }
    fn emit(&self, w: &mut Walk<'_>) -> Result<()> {
        if !passes(&self.tests, &w.params, |p| self.property(w, p))? {
            return Ok(());
        }
        let mut row = vec![];
        for o in &self.outputs {
            if let Some(agg) = o.agg {
                let Some(i) = self.hops.iter().position(|h| h.edge.var == o.prop.var) else {
                    return Err(Error::invalid("invalid aggregate variable"));
                };
                let mut v = Value::Null;
                let mut n = 0;
                for link in &w.edges[i] {
                    let item = link.get(&o.prop.name);
                    if item == Value::Null {
                        continue;
                    }
                    n += 1;
                    if agg != Agg::Count
                        && (v == Value::Null
                            || compare(&item, &v)?.is_some_and(|c| {
                                if agg == Agg::Min {
                                    c.is_lt()
                                } else {
                                    c.is_gt()
                                }
                            }))
                    {
                        v = item
                    }
                }
                row.push(if agg == Agg::Count { Value::Int(n) } else { v });
            } else {
                row.push(self.property(w, &o.prop))
            }
        }
        w.bytes += row.iter().map(|v| v.bytes() + 32).sum::<usize>();
        if w.out.len() >= MAX_MATCHES || w.bytes > MAX_BYTES {
            return Err(Error::limit("GRAPH_TABLE result limit exceeded"));
        }
        w.out.push(row);
        Ok(())
    }
    fn walk<'a>(&self, index: &Index<'a>, w: &mut Walk<'a>, n: &'a Node, k: usize) -> Result<()> {
        if k == self.hops.len() {
            return self.emit(w);
        }
        let hop = &self.hops[k];
        for (link, key) in index.neighbors(&n.id, hop.dir) {
            step(&mut w.work)?;
            if !passes(&hop.edge.tests, &w.params, |p| link.get(&p.name))? {
                continue;
            }
            let dst = &index.graph.nodes[key];
            w.edges[k].push(link);
            let len = w.edges[k].len();
            if len >= hop.lo && passes(&hop.to.tests, &w.params, |p| dst.get(&p.name))? {
                w.nodes.push(dst);
                self.walk(index, w, dst, k + 1)?;
                w.nodes.pop();
            }
            if len < hop.hi {
                self.walk(index, w, dst, k)?
            }
            w.edges[k].pop();
        }
        Ok(())
    }
    pub fn execute(
        &self,
        graph: &Topology,
        params: &[Expr],
        metrics: &mut Vec<String>,
    ) -> Result<Vec<Row>> {
        let start = std::time::Instant::now();
        let index = Index::new(graph);
        let built = start.elapsed();
        let mut w = Walk {
            nodes: vec![],
            edges: vec![vec![]; self.hops.len()],
            params: params.iter().map(param).collect::<Result<_>>()?,
            out: vec![],
            bytes: 0,
            work: 0,
        };
        // Check a start-variable predicate before expanding any paths.
        for n in graph.nodes.values() {
            step(&mut w.work)?;
            if !passes(&self.first.tests, &w.params, |p| n.get(&p.name))? {
                continue;
            }
            let mut ok = true;
            for t in &self.tests {
                if t.left.var == self.first.var
                    && !matches!(&t.right,Operand::Prop(p) if p.var!=t.left.var)
                    && !passes(std::slice::from_ref(t), &w.params, |p| n.get(&p.name))?
                {
                    ok = false;
                    break;
                }
            }
            if ok {
                w.nodes.push(n);
                self.walk(&index, &mut w, n, 0)?;
                w.nodes.pop();
            }
        }
        let direction = self
            .hops
            .iter()
            .map(|h| format!("{:?}", h.dir))
            .collect::<Vec<_>>()
            .join("/");
        let depth = self.hops.iter().map(|h| h.hi).sum::<usize>();
        metrics.push(format!("GraphWalk: direction={direction}, max_depth={depth}, vertices={}, edges={}, index_us={}, output_rows={}, traverse_us={}, work={}",graph.nodes.len(),graph.links.len(),built.as_micros(),w.out.len(),start.elapsed().saturating_sub(built).as_micros(),w.work));
        Ok(w.out)
    }
}

impl Pattern {
    /// Extract a possible selector. The optimizer must still compare the
    /// entire canonical SQL AST before it may use set semantics for a walk.
    pub(super) fn candidate(&self, root: &str) -> (resolve::Selector, bool) {
        let first = self.hops.first();
        let kinds = first
            .and_then(|h| h.edge.tests.first())
            .and_then(|t| match &t.right {
                Operand::In(items) => Some(items.clone()),
                _ => None,
            })
            .unwrap_or_default();
        (
            resolve::Selector {
                graph_id: self.graph.clone(),
                node_id: root.into(),
                direction: first.map(|h| h.dir).unwrap_or_default(),
                max_depth: first.map(|h| h.hi),
                edge_kinds: kinds,
            },
            first.is_none(),
        )
    }
}
