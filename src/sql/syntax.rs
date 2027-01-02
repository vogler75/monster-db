//! Parse PostgreSQL tokens once. SQL/JSON options and the two MonsterDB
//! measurement and Influx statements are recognized on tokens, never on string contents.
use crate::{
    error::{Error, Result},
    value::Kind,
};
use sqlparser::{
    ast::{
        self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, ObjectType,
        SetExpr, SetOperator, SetQuantifier, Statement, VisitMut, VisitorMut,
    },
    dialect::{Dialect, PostgreSqlDialect},
    parser::Parser,
    tokenizer::{Span, Token, TokenWithSpan, Tokenizer},
};
use std::ops::ControlFlow;

#[derive(Debug, Clone)]
pub struct Series {
    pub time: String,
    pub tags: Vec<String>,
    pub merge: MergeOptions,
}
/// Table options for the files of finished days. None leaves them as they are.
#[derive(Debug, Clone, Default)]
pub struct MergeOptions {
    pub monthly: Option<bool>,
    pub after_days: Option<u32>,
}
impl MergeOptions {
    pub fn apply(&self, extras: &mut crate::schema::Extras) {
        extras.monthly = self.monthly.unwrap_or(extras.monthly);
        extras.merge_after_days = self.after_days.unwrap_or(extras.merge_after_days);
    }
}
/// A column with an optional table name.
#[derive(Debug, Clone)]
pub struct Name {
    pub table: Option<String>,
    pub column: String,
}
impl std::fmt::Display for Name {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(t) = &self.table {
            write!(f, "{t}.")?;
        }
        f.write_str(&self.column)
    }
}
#[derive(Debug, Clone)]
pub struct Lookup {
    pub table: String,
    pub on: Vec<(Name, Name)>,
    pub inner: bool,
}
#[derive(Debug, Clone)]
pub struct Measurement {
    pub name: String,
    pub table: String,
    pub join: Option<Lookup>,
    pub time: Option<Name>,
    pub tags: Vec<(Name, String)>,
    pub fields: Vec<(Name, String)>,
}
#[derive(Debug, Clone)]
pub enum Sql {
    CreateGraph(Box<crate::graph::Projection>),
    DropGraph(String),
    Standard(Box<Statement>),
    Series(Box<ast::CreateTable>, Series),
    CreateView(Measurement),
    DropView(String),
    CreateInflux(String, Influx),
    DropInflux(String),
    /// Table and name of a new optional tag.
    AddTag(String, String),
    CreateSqlView(NewView),
    CreateExternal {
        name: String,
        location: String,
    },
    DropSqlView {
        name: String,
        if_exists: bool,
    },
}
/// CREATE VIEW. Column names can replace the first names of the query.
#[derive(Debug, Clone)]
pub struct NewView {
    pub name: String,
    pub columns: Vec<String>,
    pub sql: String,
    pub replace: bool,
}
/// What an Influx database name should point to.
#[derive(Debug, Clone)]
pub enum Influx {
    Database(String),
    /// Created with these additional tags if it does not exist.
    Table(String, Vec<String>),
    Query(String),
}
impl Sql {
    pub fn statement(&self) -> Option<&Statement> {
        if let Self::Standard(s) = self {
            Some(s)
        } else {
            None
        }
    }
    pub fn read_only(&self) -> bool {
        matches!(self.statement(), Some(Statement::Query(_)))
            || matches!(self.statement(),Some(Statement::Explain{statement,..}) if matches!(statement.as_ref(),Statement::Query(_)))
    }
}
pub fn ident(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}
pub fn name(n: &ObjectName) -> Result<String> {
    let name = match n.0.as_slice() {
        [v] => v.as_ident().map(ident),
        [p, v] if p.as_ident().map(ident).as_deref() == Some("public") => v.as_ident().map(ident),
        _ => None,
    }
    .ok_or_else(|| Error::unsupported("expected an unqualified or public table or column name"))?;
    if name == crate::graph::REGISTRY {
        return Err(Error::forbidden());
    }
    Ok(name)
}
pub fn column(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(ident(i)),
        Expr::CompoundIdentifier(v) => v.last().map(ident),
        Expr::Nested(v) => column(v),
        _ => None,
    }
}
pub fn string(e: &Expr) -> Option<String> {
    if let Expr::Value(v) = e {
        v.value.clone().into_string()
    } else {
        None
    }
}
pub fn function(e: &Expr) -> Option<(String, Vec<&Expr>)> {
    let Expr::Function(f) = e else { return None };
    let FunctionArguments::List(args) = &f.args else {
        return None;
    };
    let mut values = vec![];
    for a in &args.args {
        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = a {
            values.push(expr)
        } else {
            return None;
        }
    }
    Some((f.name.to_string().to_lowercase(), values))
}

// sqlparser's PostgreSQL dialect accepts every non-ASCII character in
// unquoted identifiers. Let its tokenizer classify NBSP as whitespace
// instead, so quoted text and source positions stay intact.
#[derive(Debug)]
struct TokenDialect(PostgreSqlDialect);

impl Dialect for TokenDialect {
    fn is_identifier_start(&self, ch: char) -> bool {
        ch != '\u{00a0}' && self.0.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch != '\u{00a0}' && self.0.is_identifier_part(ch)
    }

    // Keep the remaining PostgreSQL lexer rules. The parser itself uses
    // PostgreSqlDialect directly.
    fn dialect(&self) -> std::any::TypeId {
        self.0.dialect()
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_delimited_identifier_start(ch)
    }
    fn is_custom_operator_part(&self, ch: char) -> bool {
        self.0.is_custom_operator_part(ch)
    }
    fn supports_nested_comments(&self) -> bool {
        self.0.supports_nested_comments()
    }
    fn supports_string_escape_constant(&self) -> bool {
        self.0.supports_string_escape_constant()
    }
    fn supports_unicode_string_literal(&self) -> bool {
        self.0.supports_unicode_string_literal()
    }
    fn supports_numeric_literal_underscores(&self) -> bool {
        self.0.supports_numeric_literal_underscores()
    }
    fn supports_geometric_types(&self) -> bool {
        self.0.supports_geometric_types()
    }
}

pub fn parse(sql: &str) -> Result<Vec<Sql>> {
    if sql.len() > 8 << 20 {
        return Err(Error::limit("statement too large"));
    }
    let raw = Tokenizer::new(&TokenDialect(PostgreSqlDialect {}), sql)
        .tokenize_with_location()
        .map_err(|e| Error::syntax(e.to_string()))?;
    let mut statements = vec![];
    let mut tokens = Vec::new();
    let mut spans = Vec::new();
    let mut total = 0;
    for TokenWithSpan { token, span } in raw
        .into_iter()
        .chain([TokenWithSpan::wrap(Token::SemiColon)])
    {
        match token {
            Token::Whitespace(_) => continue,
            Token::SemiColon => {
                if !tokens.is_empty() {
                    if statements.len() >= 256 {
                        return Err(Error::limit("too many statements"));
                    }
                    statements.push(parse_tokens(&tokens, &spans)?);
                    tokens.clear();
                    spans.clear();
                }
                continue;
            }
            Token::CustomBinaryOperator(v) if matches!(v.as_str(), "->>-" | "->-") => {
                tokens.push(if v == "->>-" {
                    Token::LongArrow
                } else {
                    Token::Arrow
                });
                tokens.push(Token::Minus);
                spans.extend([span; 2]);
                total += 1;
            }
            t => {
                tokens.push(t);
                spans.push(span);
            }
        }
        total += 1;
        if total > 200_000 {
            return Err(Error::limit("too many SQL tokens"));
        }
    }
    Ok(statements)
}
pub fn one(sql: &str) -> Result<Sql> {
    let mut statements = parse(sql)?;
    if statements.len() != 1 {
        return Err(Error::syntax("expected exactly one statement"));
    }
    Ok(statements.remove(0))
}

fn eq(t: Option<&Token>, s: &str) -> bool {
    matches!(t,Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(s))
}
fn close(t: &[Token], i: usize) -> Result<usize> {
    let mut depth = 0;
    for (j, token) in t.iter().enumerate().skip(i) {
        match token {
            Token::LParen => {
                depth += 1;
                if depth > 64 {
                    return Err(Error::limit("SQL nesting limit"));
                }
            }
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Ok(j);
                }
            }
            _ => (),
        }
    }
    Err(Error::syntax("unclosed parenthesis"))
}
fn parse_tokens(tokens: &[Token], spans: &[Span]) -> Result<Sql> {
    if eq(tokens.get(1), "PROPERTY") && eq(tokens.get(2), "GRAPH") {
        if eq(tokens.first(), "CREATE") {
            return Ok(Sql::CreateGraph(Box::new(
                crate::graph::ddl::parse(&tokens[3..]).map_err(|e| {
                    crate::graph::pattern::error_at(e, "CREATE PROPERTY GRAPH", spans[0])
                })?,
            )));
        }
        if eq(tokens.first(), "DROP") {
            let mut cursor = Cursor(&tokens[3..]);
            let name = cursor.id()?;
            cursor.end()?;
            return Ok(Sql::DropGraph(name));
        }
    }
    let mut t = Cursor(tokens);
    if t.accept("CREATE") {
        if t.accept("EXTERNAL") {
            t.require("TABLE")?;
            let name = t.name()?;
            if name.table.as_deref().is_some_and(|s| s != "public") {
                return Err(Error::unsupported("expected a table in the public schema"));
            }
            if matches!(t.0.first(), Some(Token::LParen)) {
                return Err(Error::unsupported(
                    "external table columns come from the Parquet file",
                ));
            }
            t.require("STORED")?;
            t.require("AS")?;
            t.require("PARQUET")?;
            t.require("LOCATION")?;
            let [Token::SingleQuotedString(location)] = t.0 else {
                return Err(Error::syntax(
                    "expected one quoted relative Parquet path after LOCATION",
                ));
            };
            return Ok(Sql::CreateExternal {
                name: name.column,
                location: location.clone(),
            });
        }
        if t.influx_database() {
            let name = t.id()?;
            let target = if t.accept("AS") {
                let query = standard(t.0, &spans[spans.len() - t.0.len()..])?;
                if !matches!(query, Statement::Query(_)) {
                    return Err(Error::syntax("expected a SELECT statement"));
                }
                return Ok(Sql::CreateInflux(
                    name,
                    Influx::Query(crate::graph::pattern::render(query)?),
                ));
            } else {
                t.require("ON")?;
                if t.accept("DATABASE") {
                    Influx::Database(t.id()?)
                } else {
                    t.require("TABLE")?;
                    let table = t.id()?;
                    let tags = if t.accept("TAGS") {
                        t.mappings(false)?.into_iter().map(|m| m.1).collect()
                    } else {
                        vec![]
                    };
                    Influx::Table(table, tags)
                }
            };
            t.end()?;
            return Ok(Sql::CreateInflux(name, target));
        }
        if t.measurement()? {
            let name = t.id()?;
            t.require("ON")?;
            let table = t.id()?;
            let join = t.lookup()?;
            // A time series already has its time column.
            let time = if join.is_some() && !eq(t.0.first(), "TIME") {
                None
            } else {
                t.require("TIME")?;
                Some(t.name()?)
            };
            let tags = if t.accept("TAGS") {
                t.mappings(true)?
            } else {
                vec![]
            };
            t.require("FIELDS")?;
            let fields = t.mappings(true)?;
            t.end()?;
            return Ok(Sql::CreateView(Measurement {
                name,
                table,
                join,
                time,
                tags,
                fields,
            }));
        }
        if t.accept("TIMESERIES") || (t.accept("TIME") && t.accept("SERIES")) {
            t.require("TABLE")?;
            let i =
                t.0.iter()
                    .position(|v| *v == Token::LParen)
                    .ok_or_else(|| Error::syntax("expected table definition"))?;
            let end = close(t.0, i)?;
            let mut def = vec![
                Token::make_word("CREATE", None),
                Token::make_word("TABLE", None),
            ];
            def.extend_from_slice(&t.0[..=end]);
            t.0 = &t.0[end + 1..];
            t.require("TIME")?;
            let time = t.id()?;
            let tags = if t.accept("TAGS") {
                t.mappings(false)?
                    .into_iter()
                    .map(|(k, _)| k.column)
                    .collect()
            } else {
                vec![]
            };
            let merge = if t.accept("WITH") {
                let end = close(t.0, 0)?;
                let options = t.0[..=end].to_vec();
                t.0 = &t.0[end + 1..];
                let words = ["ALTER", "TABLE", "t", "SET"].map(|w| Token::make_word(w, None));
                let all = [&words[..], &options].concat();
                let Statement::AlterTable(set) = standard(&all, &vec![Span::empty(); all.len()])?
                else {
                    return Err(Error::syntax("expected table options"));
                };
                match &set.operations[..] {
                    [ast::AlterTableOperation::SetOptionsParens { options }] => {
                        merge_options(options)?
                    }
                    _ => return Err(Error::syntax("expected table options")),
                }
            } else {
                MergeOptions::default()
            };
            t.end()?;
            let Statement::CreateTable(create) = standard(&def, &vec![Span::empty(); def.len()])?
            else {
                return Err(Error::syntax("expected CREATE TABLE"));
            };
            return Ok(Sql::Series(Box::new(create), Series { time, tags, merge }));
        }
    } else if t.tag_column() {
        t.0 = &t.0[2..];
        let table = t.id()?;
        t.0 = &t.0[3..];
        let tag = t.id()?;
        t.end()?;
        return Ok(Sql::AddTag(table, tag));
    } else if t.accept("DROP") {
        if t.influx_database() {
            let name = t.id()?;
            t.end()?;
            return Ok(Sql::DropInflux(name));
        }
        if t.measurement()? {
            let name = t.id()?;
            t.end()?;
            return Ok(Sql::DropView(name));
        }
    }
    match standard(tokens, spans)? {
        Statement::CreateView(v) => new_view(v),
        Statement::Drop {
            object_type: ObjectType::View,
            if_exists,
            names,
            cascade,
            ..
        } => {
            if cascade {
                return Err(Error::unsupported(
                    "DROP VIEW CASCADE, drop the dependent views first",
                ));
            }
            let [view] = names.as_slice() else {
                return Err(Error::unsupported("drop one view at a time"));
            };
            Ok(Sql::DropSqlView {
                name: name(view)?,
                if_exists,
            })
        }
        s => Ok(Sql::Standard(Box::new(s))),
    }
}
fn new_view(v: ast::CreateView) -> Result<Sql> {
    if v.materialized || v.temporary {
        return Err(Error::unsupported(
            "materialized and temporary views are not supported",
        ));
    }
    if v.or_alter
        || v.secure
        || v.if_not_exists
        || v.with_no_schema_binding
        || v.copy_grants
        || v.to.is_some()
        || v.params.is_some()
        || v.comment.is_some()
        || !v.cluster_by.is_empty()
        || !matches!(v.options, ast::CreateTableOptions::None)
        || v.columns
            .iter()
            .any(|c| c.data_type.is_some() || c.options.is_some())
    {
        return Err(Error::unsupported(
            "expected CREATE [OR REPLACE] VIEW name [(columns)] AS SELECT",
        ));
    }
    Ok(Sql::CreateSqlView(NewView {
        name: name(&v.name)?,
        columns: v.columns.iter().map(|c| ident(&c.name)).collect(),
        sql: crate::graph::pattern::render(v.query)?,
        replace: v.or_replace,
    }))
}
fn standard(tokens: &[Token], locations: &[Span]) -> Result<Statement> {
    let (mut tokens, mut spans) = crate::graph::pattern::normalize(tokens, locations)?;
    // Work from right to left so a nested JSON_VALUE is already normalized.
    for i in (0..tokens.len()).rev() {
        if !eq(tokens.get(i), "JSON_VALUE") || tokens.get(i + 1) != Some(&Token::LParen) {
            continue;
        }
        let end = close(&tokens, i + 1)?;
        let mut depth = 0;
        let mut split = None;
        for (j, t) in tokens.iter().enumerate().take(end).skip(i + 2) {
            match t {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Comma if depth == 0 => {
                    split = Some(j);
                    break;
                }
                _ => (),
            }
        }
        let j = split.ok_or_else(|| Error::syntax("JSON_VALUE requires a path"))?;
        if !matches!(tokens.get(j + 1), Some(Token::SingleQuotedString(_))) {
            return Err(Error::syntax("expected a constant JSON path"));
        }
        let mut cursor = Cursor(&tokens[j + 2..end]);
        let kind = if cursor.accept("RETURNING") {
            let n = cursor
                .0
                .iter()
                .position(|t| eq(Some(t), "NULL") || eq(Some(t), "ERROR"))
                .unwrap_or(cursor.0.len());
            let type_name = cursor.0[..n]
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
                .replace(" (", "(");
            cursor.0 = &cursor.0[n..];
            Kind::from_name(&type_name)?
        } else {
            Kind::Text
        };
        if !kind.scalar() {
            return Err(Error::invalid("JSON_VALUE target must be scalar"));
        }
        let mut flags = [None, None];
        while !cursor.0.is_empty() {
            let error = if cursor.accept("ERROR") {
                true
            } else {
                cursor.require("NULL")?;
                false
            };
            cursor.require("ON")?;
            let pos = if cursor.accept("EMPTY") {
                0
            } else {
                cursor.require("ERROR")?;
                1
            };
            if flags[pos].replace(error).is_some() {
                return Err(Error::syntax("duplicate JSON_VALUE policy"));
            }
        }
        let extra = flags.into_iter().flat_map(|f| {
            [
                Token::Comma,
                Token::make_word(if f.unwrap_or(false) { "TRUE" } else { "FALSE" }, None),
            ]
        });
        spans.splice(j + 2..end, [spans[j]; 4]);
        tokens.splice(j + 2..end, extra);
        let suffix = match kind {
            Kind::Decimal(p, s) => format!("decimal_{p}_{s}"),
            _ => kind.api().to_lowercase(),
        };
        tokens[i] = Token::make_word(&format!("mdb_value_{suffix}"), None);
    }
    let mut parsed = Parser::new(&PostgreSqlDialect {})
        .with_recursion_limit(64)
        .with_tokens_with_locations(
            tokens
                .into_iter()
                .zip(spans)
                .map(|(token, span)| TokenWithSpan::new(token, span))
                .collect(),
        )
        .parse_statements()
        .map_err(|e| Error::syntax(e.to_string()))?;
    if parsed.len() != 1 {
        return Err(Error::syntax("expected one SQL statement"));
    }
    let mut statement = parsed.remove(0);
    match statement.visit(&mut Balance) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(statement),
    }
}
/// The parser nests each further operand of a UNION one level deeper, and every
/// later step recurses. Balance long chains of UNION ALL, which keeps the order
/// of the branches and the text of the query.
struct Balance;
/// Set operations of one query that may nest.
const MAX_SET_DEPTH: usize = 64;
impl VisitorMut for Balance {
    type Break = Error;
    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<Error> {
        fn all(op: &SetOperator, quantifier: &SetQuantifier) -> bool {
            *op == SetOperator::Union && *quantifier == SetQuantifier::All
        }
        // Follow the left side without recursion.
        let (mut depth, mut others, mut node) = (0, 0, &*query.body);
        while let SetExpr::SetOperation {
            left,
            op,
            set_quantifier,
            ..
        } = node
        {
            depth += 1;
            others += usize::from(!all(op, set_quantifier));
            node = left;
        }
        if depth <= MAX_SET_DEPTH {
            return ControlFlow::Continue(());
        }
        if others != 0 {
            return ControlFlow::Break(Error::limit(
                "too many set operations, only UNION ALL can combine this many queries",
            ));
        }
        let mut branches = Vec::with_capacity(depth + 1);
        let empty = || {
            Box::new(SetExpr::Values(ast::Values {
                explicit_row: false,
                value_keyword: false,
                rows: vec![],
            }))
        };
        let mut body = std::mem::replace(&mut query.body, empty());
        loop {
            match *body {
                SetExpr::SetOperation { left, right, .. } => {
                    branches.push(right);
                    body = left;
                }
                first => {
                    branches.push(Box::new(first));
                    break;
                }
            }
        }
        branches.reverse();
        while branches.len() > 1 {
            let mut pairs = Vec::with_capacity(branches.len().div_ceil(2));
            let mut rest = branches.into_iter();
            while let Some(left) = rest.next() {
                pairs.push(match rest.next() {
                    Some(right) => Box::new(SetExpr::SetOperation {
                        op: SetOperator::Union,
                        set_quantifier: SetQuantifier::All,
                        left,
                        right,
                    }),
                    None => left,
                });
            }
            branches = pairs;
        }
        query.body = branches.remove(0);
        ControlFlow::Continue(())
    }
}
pub fn value_kind(f: &str) -> Result<Kind> {
    let t = f
        .strip_prefix("mdb_value_")
        .ok_or_else(|| Error::invalid("expected JSON_VALUE"))?;
    if let Some(params) = t.strip_prefix("decimal_") {
        Kind::from_name(&format!("DECIMAL({})", params.replace('_', ",")))
    } else {
        Kind::from_name(t)
    }
}
/// The options merge_period and merge_after of a time series.
pub(super) fn merge_options(options: &[ast::SqlOption]) -> Result<MergeOptions> {
    const MOST_DAYS: u32 = 3650;
    let known = || Error::unsupported("the table options are merge_period and merge_after");
    let mut out = MergeOptions::default();
    for option in options {
        let ast::SqlOption::KeyValue { key, value } = option else {
            return Err(known());
        };
        let value = value.to_string().trim_matches('\'').trim().to_lowercase();
        match ident(key).as_str() {
            "merge_period" => {
                out.monthly = Some(match value.as_str() {
                    "day" => false,
                    "month" => true,
                    _ => return Err(Error::invalid("merge_period is 'day' or 'month'")),
                });
            }
            "merge_after" => {
                let days = value.strip_suffix("days").or(value.strip_suffix("day"));
                let days = days.and_then(|n| n.trim().parse::<u32>().ok());
                let days = days.filter(|n| *n <= MOST_DAYS).ok_or_else(|| {
                    Error::invalid("merge_after is a number of days from '0 days' to '3650 days'")
                })?;
                out.after_days = Some(days);
            }
            _ => return Err(known()),
        }
    }
    Ok(out)
}
struct Cursor<'a>(&'a [Token]);
impl Cursor<'_> {
    /// ALTER TABLE t ADD TAG COLUMN, which no other statement starts with.
    fn tag_column(&self) -> bool {
        let words = [
            (0, "ALTER"),
            (1, "TABLE"),
            (3, "ADD"),
            (4, "TAG"),
            (5, "COLUMN"),
        ];
        words.iter().all(|(i, w)| eq(self.0.get(*i), w))
    }
    fn influx_database(&mut self) -> bool {
        let found = eq(self.0.first(), "INFLUX") && eq(self.0.get(1), "DATABASE");
        if found {
            self.0 = &self.0[2..];
        }
        found
    }
    /// MEASUREMENT, or INFLUX VIEW from earlier versions.
    fn measurement(&mut self) -> Result<bool> {
        if self.accept("INFLUX") {
            self.require("VIEW")?;
            return Ok(true);
        }
        Ok(self.accept("MEASUREMENT"))
    }
    fn accept(&mut self, s: &str) -> bool {
        if eq(self.0.first(), s) {
            self.0 = &self.0[1..];
            true
        } else {
            false
        }
    }
    fn require(&mut self, s: &str) -> Result<()> {
        if !self.accept(s) {
            return Err(Error::syntax(format!("expected {s}")));
        }
        Ok(())
    }
    fn end(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::syntax("unexpected trailing tokens"))
        }
    }
    fn id(&mut self) -> Result<String> {
        let Some(Token::Word(w)) = self.0.first() else {
            return Err(Error::syntax("expected identifier"));
        };
        self.0 = &self.0[1..];
        Ok(if w.quote_style.is_some() {
            w.value.clone()
        } else {
            w.value.to_lowercase()
        })
    }
    fn name(&mut self) -> Result<Name> {
        let first = self.id()?;
        if self.0.first() != Some(&Token::Period) {
            return Ok(Name {
                table: None,
                column: first,
            });
        }
        self.0 = &self.0[1..];
        Ok(Name {
            table: Some(first),
            column: self.id()?,
        })
    }
    fn lookup(&mut self) -> Result<Option<Lookup>> {
        let inner = if self.accept("LEFT") {
            self.accept("OUTER");
            self.require("JOIN")?;
            false
        } else if self.accept("INNER") {
            self.require("JOIN")?;
            true
        } else if self.accept("JOIN") {
            true
        } else {
            return Ok(None);
        };
        let table = self.id()?;
        self.require("ON")?;
        let mut on = vec![];
        loop {
            let left = self.name()?;
            if self.0.first() != Some(&Token::Eq) {
                return Err(Error::syntax("expected = between the joined columns"));
            }
            self.0 = &self.0[1..];
            on.push((left, self.name()?));
            if !self.accept("AND") {
                break;
            }
        }
        Ok(Some(Lookup { table, on, inner }))
    }
    fn mappings(&mut self, aliases: bool) -> Result<Vec<(Name, String)>> {
        if self.0.first() != Some(&Token::LParen) {
            return Err(Error::syntax("expected ("));
        }
        self.0 = &self.0[1..];
        let mut v = vec![];
        while self.0.first() != Some(&Token::RParen) {
            let id = if aliases {
                self.name()?
            } else {
                Name {
                    table: None,
                    column: self.id()?,
                }
            };
            let alias = if aliases && self.accept("AS") {
                self.id()?
            } else {
                id.column.clone()
            };
            v.push((id, alias));
            if self.0.first() != Some(&Token::Comma) {
                break;
            }
            self.0 = &self.0[1..];
        }
        if self.0.first() != Some(&Token::RParen) {
            return Err(Error::syntax("expected )"));
        }
        self.0 = &self.0[1..];
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nonbreaking_spaces_preserve_postgres_tokens() {
        let parts = [
            "SELECT",
            "/* outer /* nested */ comment */",
            "1_000,",
            "E'it\\'s\u{00a0}here',",
            "$tag$a\u{00a0}b$tag$",
            "AS",
            "\"x\"\"\u{00a0}y\"",
            "FROM",
            "café",
            "WHERE",
            "doc->>'key'",
            "=",
            "$1",
        ];
        let pg = PostgreSqlDialect {};
        let expected = Tokenizer::new(&pg, &parts.join(" "))
            .tokenize_with_location()
            .unwrap();
        let actual = Tokenizer::new(&TokenDialect(pg), &parts.join("\u{00a0}"))
            .tokenize_with_location()
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn parse_examples() {
        for block in include_str!("../../docs/json-sql.md")
            .split("\u{60}\u{60}\u{60}sql\n")
            .skip(1)
        {
            parse(block.split("\u{60}\u{60}\u{60}").next().unwrap()).unwrap();
        }
        let query =
            one("select 'JSON_VALUE(x; y)' as j, 'it''s ok', payload ? 'x' from t").unwrap();
        assert!(
            query
                .statement()
                .unwrap()
                .to_string()
                .contains("JSON_VALUE(x; y)")
        );
        assert!(one("select 1; select 2").is_err());
    }
    #[test]
    fn long_unions_keep_their_text() {
        let branches = (0..3000).map(|i| format!("SELECT {i} AS n"));
        let sql = branches.collect::<Vec<_>>().join(" UNION ALL ");
        let text = one(&sql).unwrap().statement().unwrap().to_string();
        assert_eq!(text, sql);
        let nested = format!("WITH a AS ({sql}) SELECT * FROM a");
        assert_eq!(
            one(&nested).unwrap().statement().unwrap().to_string(),
            nested
        );
        let e = one(&sql.replace(" ALL ", " ")).err().unwrap();
        assert_eq!(e.code, "54000");
    }
}
