//! Deliberately small, read-only InfluxQL grammar. Delimiters in strings,
//! regular expressions and quoted identifiers never split statements.
use crate::{
    error::{Error, Result},
    value::{self, Value},
};
use regex::Regex;
use std::collections::VecDeque;

#[derive(Debug, Clone)]
enum Token {
    Word(String),
    Ident(String),
    String(String),
    Regex(Regex),
    Op(String),
}
fn lex(s: &str) -> Result<VecDeque<Token>> {
    if s.len() > 256 * 1024 || s.contains('\0') {
        return Err(Error::invalid("invalid query size or character"));
    }
    let mut chars = s.chars().peekable();
    let mut tokens = VecDeque::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        if tokens.len() >= 4096 {
            return Err(Error::limit("too many InfluxQL tokens"));
        }
        let mut v = String::new();
        let token = match c {
            '\'' | '"' | '/' => {
                loop {
                    let ch = chars
                        .next()
                        .ok_or_else(|| Error::syntax("unterminated quoted value"))?;
                    if ch == c {
                        break;
                    }
                    if ch == '\\' {
                        let escaped = chars
                            .next()
                            .ok_or_else(|| Error::syntax("dangling escape"))?;
                        if escaped != c && (escaped != '\\' || c == '/') {
                            v.push(ch)
                        }
                        v.push(escaped)
                    } else {
                        v.push(ch)
                    }
                }
                match c {
                    '\'' => Token::String(v),
                    '"' => Token::Ident(v),
                    _ => Token::Regex(
                        regex::RegexBuilder::new(&v)
                            .size_limit(512 * 1024)
                            .build()
                            .map_err(|e| Error::syntax(format!("bad regular expression: {e}")))?,
                    ),
                }
            }
            '(' | ')' | ',' | '.' | '*' | ';' | '+' | '-' | '=' | '!' | '>' | '<' | ':' => {
                if c == '-' && chars.peek() == Some(&'-') {
                    for x in chars.by_ref() {
                        if x == '\n' {
                            break;
                        }
                    }
                    continue;
                }
                v.push(c);
                if matches!(
                    (c, chars.peek()),
                    ('=' | '!', Some('~')) | ('!' | '>' | '<', Some('=')) | (':', Some(':'))
                ) {
                    v.push(chars.next().unwrap())
                }
                Token::Op(v)
            }
            _ if c.is_alphanumeric() || c == '_' => {
                v.push(c);
                while let Some(x) = chars.peek() {
                    if x.is_alphanumeric() || *x == '_' || *x == '.' && c.is_ascii_digit() {
                        v.push(*x);
                        chars.next();
                    } else {
                        break;
                    }
                }
                Token::Word(v)
            }
            _ => {
                return Err(Error::syntax(format!(
                    "unexpected InfluxQL character {c:?}"
                )));
            }
        };
        tokens.push_back(token);
    }
    Ok(tokens)
}

#[derive(Clone, Debug)]
pub enum Name {
    All,
    Literal(String),
    Pattern(Regex),
    List(Vec<String>),
}
impl Name {
    pub fn matches(&self, s: &str) -> bool {
        match self {
            Self::All => true,
            Self::Literal(v) => v == s,
            Self::Pattern(r) => r.is_match(s),
            Self::List(names) => names.iter().any(|k| k == s),
        }
    }
}
#[derive(Debug, Clone)]
pub enum Predicate {
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Compare(String, String, Value),
    Match(String, Regex, bool),
}
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Function {
    Raw,
    Mean,
    Sum,
    Count,
    Min,
    Max,
    First,
    Last,
    Spread,
    Stddev,
}
impl Function {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name.to_lowercase().as_str() {
            "mean" => Self::Mean,
            "sum" => Self::Sum,
            "count" => Self::Count,
            "min" => Self::Min,
            "max" => Self::Max,
            "first" => Self::First,
            "last" => Self::Last,
            "spread" => Self::Spread,
            "stddev" => Self::Stddev,
            _ => {
                return Err(Error::unsupported(format!(
                    "unsupported InfluxQL function {name}"
                )));
            }
        })
    }
}
#[derive(Debug)]
pub struct Item {
    pub func: Function,
    pub column: Name,
    pub alias: Option<String>,
}
#[derive(Debug)]
pub enum Action {
    Databases,
    Retention,
    Measurements,
    TagKeys,
    TagValues(Name),
    FieldKeys,
    Select(Vec<Item>),
}
#[derive(Debug)]
pub enum Fill {
    None,
    Null,
    Previous,
    Constant(f64),
    Linear,
}
#[derive(Debug)]
pub struct Query {
    pub action: Action,
    pub database: Option<String>,
    pub sources: Vec<Name>,
    pub predicate: Predicate,
    pub group: Vec<Name>,
    pub window: Option<(i64, i64)>,
    pub fill: Fill,
    pub descending: bool,
    pub offset: usize,
    pub limit: usize,
    pub series_limit: usize,
    pub series_offset: usize,
}

pub fn duration(mut s: &str) -> Result<i64> {
    let bad = || Error::invalid("invalid InfluxQL duration");
    if s.is_empty() {
        return Err(bad());
    }
    let mut total = 0i64;
    while !s.is_empty() {
        let n = s.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
        let value = s[..n].parse::<i64>().map_err(|_| bad())?;
        s = &s[n..];
        let n = s.find(|c: char| c.is_ascii_digit()).unwrap_or(s.len());
        let scale = match &s[..n] {
            "w" => 604_800_000_000_000,
            "d" => 86_400_000_000_000,
            unit => crate::ingest::precision(unit)?,
        };
        total = total
            .checked_add(value.checked_mul(scale).ok_or_else(bad)?)
            .ok_or_else(bad)?;
        s = &s[n..];
    }
    Ok(total)
}
struct Parser {
    tokens: VecDeque<Token>,
    now: i64,
}
impl Parser {
    fn next(&mut self) -> Result<Token> {
        self.tokens
            .pop_front()
            .ok_or_else(|| Error::syntax("incomplete InfluxQL query"))
    }
    fn eat(&mut self, key: &str) -> bool {
        if matches!(self.tokens.front(),Some(Token::Word(s)|Token::Op(s)) if s.eq_ignore_ascii_case(key))
        {
            self.tokens.pop_front();
            true
        } else {
            false
        }
    }
    fn need(&mut self, k: &str) -> Result<()> {
        if self.eat(k) {
            Ok(())
        } else {
            Err(Error::syntax(format!("expected {k}")))
        }
    }
    fn ident(&mut self) -> Result<String> {
        match self.next()? {
            Token::Word(s) | Token::Ident(s) => Ok(s),
            _ => Err(Error::syntax("expected identifier")),
        }
    }
    fn name(&mut self) -> Result<Name> {
        if self.eat("*") {
            return Ok(Name::All);
        }
        if matches!(self.tokens.front(), Some(Token::Regex(_)))
            && let Token::Regex(r) = self.next()?
        {
            return Ok(Name::Pattern(r));
        }
        self.ident().map(Name::Literal)
    }
    fn size(&mut self) -> Result<usize> {
        self.ident()?
            .parse()
            .map_err(|_| Error::syntax("expected unsigned integer"))
    }
    fn signed_duration(&mut self) -> Result<i64> {
        let sign = if self.eat("-") {
            -1
        } else {
            self.eat("+");
            1
        };
        Ok(sign * duration(&self.ident()?)?)
    }
    fn bound(&mut self) -> Result<i64> {
        let mut t = if self.eat("now") {
            self.need("(")?;
            self.need(")")?;
            self.now
        } else {
            let minus = self.eat("-");
            match self.next()? {
                Token::String(s) if !minus => value::parse_time(&s)?,
                Token::Word(mut s) => {
                    if minus {
                        s.insert(0, '-')
                    }
                    if let Ok(v) = s.parse() {
                        v
                    } else if minus {
                        -duration(&s[1..])?
                    } else {
                        duration(&s)?
                    }
                }
                _ => return Err(Error::syntax("expected timestamp")),
            }
        };
        while matches!(self.tokens.front(),Some(Token::Op(s)) if s=="+" || s=="-") {
            t = t
                .checked_add(self.signed_duration()?)
                .ok_or_else(|| Error::invalid("timestamp overflow"))?;
        }
        Ok(t)
    }
    fn predicate(&mut self, depth: usize) -> Result<Predicate> {
        if depth >= 24 {
            return Err(Error::limit("predicate nesting too deep"));
        }
        let mut or = Vec::new();
        loop {
            let mut and = Vec::new();
            loop {
                and.push(if self.eat("(") {
                    let p = self.predicate(depth + 1)?;
                    self.need(")")?;
                    p
                } else {
                    self.comparison()?
                });
                if !self.eat("and") {
                    break;
                }
            }
            or.push(if and.len() == 1 {
                and.pop().unwrap()
            } else {
                Predicate::And(and)
            });
            if !self.eat("or") {
                break;
            }
        }
        Ok(if or.len() == 1 {
            or.pop().unwrap()
        } else {
            Predicate::Or(or)
        })
    }
    fn comparison(&mut self) -> Result<Predicate> {
        let mut col = self.ident()?;
        if col.eq_ignore_ascii_case("time") {
            col = "time".into()
        }
        if self.eat("::") && !self.eat("tag") {
            self.need("field")?
        }
        let Token::Op(op) = self.next()? else {
            return Err(Error::syntax("expected comparison"));
        };
        if op == "=~" || op == "!~" {
            let Token::Regex(re) = self.next()? else {
                return Err(Error::syntax("expected regular expression"));
            };
            return Ok(Predicate::Match(col, re, op == "=~"));
        }
        if !matches!(op.as_str(), "=" | "!=" | ">" | ">=" | "<" | "<=") {
            return Err(Error::syntax("unknown comparison"));
        }
        let v = if col == "time" {
            Value::Time(self.bound()?)
        } else {
            let sign = self.eat("-");
            match self.next()? {
                Token::String(s) if !sign => Value::Text(s),
                Token::Word(s) if !sign && s.eq_ignore_ascii_case("true") => Value::Bool(true),
                Token::Word(s) if !sign && s.eq_ignore_ascii_case("false") => Value::Bool(false),
                Token::Word(mut s) => {
                    if sign {
                        s.insert(0, '-')
                    }
                    if let Ok(i) = s.parse() {
                        Value::Int(i)
                    } else if let Ok(i) = s.parse() {
                        Value::Uint(i)
                    } else {
                        Value::Float(
                            s.parse::<f64>()
                                .ok()
                                .filter(|v| v.is_finite())
                                .ok_or_else(|| Error::syntax("expected literal value"))?,
                        )
                    }
                }
                _ => return Err(Error::syntax("expected literal value")),
            }
        };
        Ok(Predicate::Compare(col, op, v))
    }

    fn source(&mut self, db: &mut Option<String>) -> Result<Name> {
        let first = self.name()?;
        if !self.eat(".") {
            return Ok(first);
        }
        let Name::Literal(s) = first else {
            return Err(Error::syntax("expected retention policy or database"));
        };
        let second = if self.eat(".") {
            None
        } else {
            Some(self.name()?)
        };
        let (rp, source) = match second {
            Some(source) if !self.eat(".") => (s, source),
            policy => {
                if db.as_ref().is_some_and(|d| d != &s) {
                    return Err(Error::unsupported("multi-database queries"));
                }
                *db = Some(s);
                let rp = match policy {
                    None => "autogen".into(),
                    Some(Name::Literal(rp)) => rp,
                    _ => return Err(Error::syntax("expected retention policy")),
                };
                (rp, self.name()?)
            }
        };
        if rp != "autogen" {
            return Err(Error::invalid(format!("unknown retention policy {rp}")));
        }
        Ok(source)
    }
    fn items(&mut self) -> Result<Vec<Item>> {
        let mut items = Vec::new();
        loop {
            let first = self.name()?;
            let (func, column) = if self.eat("(") {
                let Name::Literal(f) = first else {
                    return Err(Error::syntax("expected function name"));
                };
                let c = self.name()?;
                if self.eat("::") {
                    self.need("field")?
                }
                self.need(")")?;
                (Function::parse(&f)?, c)
            } else {
                if self.eat("::") && !self.eat("tag") {
                    self.need("field")?
                }
                (Function::Raw, first)
            };
            let alias = if self.eat("as") {
                Some(self.ident()?)
            } else {
                None
            };
            items.push(Item {
                func,
                column,
                alias,
            });
            if !self.eat(",") {
                break;
            }
        }
        Ok(items)
    }
    fn group(&mut self, q: &mut Query) -> Result<()> {
        if self.eat("group") {
            self.need("by")?;
            loop {
                if self.eat("time") {
                    if q.window.is_some() {
                        return Err(Error::syntax("multiple window sizes"));
                    }
                    self.need("(")?;
                    let width = duration(&self.ident()?)?;
                    if width <= 0 {
                        return Err(Error::invalid("expected a positive time window"));
                    }
                    let shift = if self.eat(",") {
                        self.signed_duration()?
                    } else {
                        0
                    };
                    self.need(")")?;
                    q.window = Some((width, shift));
                } else {
                    q.group.push(self.name()?)
                }
                if !self.eat(",") {
                    break;
                }
            }
        }
        if self.eat("fill") {
            if q.window.is_none() {
                return Err(Error::invalid("fill requires GROUP BY time"));
            }
            self.need("(")?;
            let sign = self.eat("-");
            q.fill = match self.ident()?.to_lowercase().as_str() {
                "none" => Fill::None,
                "null" => Fill::Null,
                "previous" => Fill::Previous,
                "linear" => Fill::Linear,
                s => Fill::Constant(
                    s.parse::<f64>()
                        .ok()
                        .filter(|v| v.is_finite())
                        .ok_or_else(|| Error::syntax("invalid fill value"))?
                        * if sign { -1.0 } else { 1.0 },
                ),
            };
            self.need(")")?;
        }
        Ok(())
    }
    fn query(&mut self) -> Result<Query> {
        let select = self.eat("select");
        let mut action = if select {
            Action::Select(self.items()?)
        } else {
            self.need("show")?;
            if self.eat("databases") {
                Action::Databases
            } else if self.eat("retention") {
                self.need("policies")?;
                Action::Retention
            } else if self.eat("measurements") {
                Action::Measurements
            } else if self.eat("tag") {
                if self.eat("keys") {
                    Action::TagKeys
                } else {
                    self.need("values")?;
                    Action::TagValues(Name::All)
                }
            } else if self.eat("field") {
                self.need("keys")?;
                Action::FieldKeys
            } else {
                return Err(Error::unsupported("unsupported SHOW statement"));
            }
        };
        let mut db = if !select && self.eat("on") {
            Some(self.ident()?)
        } else {
            None
        };
        let mut sources = vec![];
        if self.eat("from") {
            loop {
                sources.push(self.source(&mut db)?);
                if !self.eat(",") {
                    break;
                }
            }
        } else if select {
            return Err(Error::syntax("SELECT requires FROM"));
        }
        match &mut action {
            Action::TagValues(name) => {
                self.need("with")?;
                self.need("key")?;
                *name = if self.eat("in") {
                    self.need("(")?;
                    let mut list = vec![self.ident()?];
                    while self.eat(",") {
                        list.push(self.ident()?)
                    }
                    self.need(")")?;
                    Name::List(list)
                } else {
                    if !self.eat("=~") {
                        self.need("=")?
                    }
                    self.name()?
                }
            }
            Action::Measurements if self.eat("with") => {
                self.need("measurement")?;
                if !self.eat("=~") {
                    self.need("=")?
                }
                sources.push(self.name()?);
            }
            _ => (),
        }
        let predicate = if self.eat("where") {
            self.predicate(0)?
        } else {
            Predicate::And(vec![])
        };
        let mut q = Query {
            action,
            database: db,
            sources,
            predicate,
            group: vec![],
            window: None,
            fill: Fill::Null,
            descending: false,
            offset: 0,
            limit: usize::MAX,
            series_limit: usize::MAX,
            series_offset: 0,
        };
        if select {
            self.group(&mut q)?;
            if self.eat("order") {
                self.need("by")?;
                self.eat("time");
                q.descending = self.eat("desc");
                if !q.descending {
                    self.eat("asc");
                }
            }
        }
        loop {
            if self.eat("limit") {
                q.limit = self.size()?
            } else if self.eat("offset") {
                q.offset = self.size()?
            } else if self.eat("slimit") {
                q.series_limit = self.size()?
            } else if self.eat("soffset") {
                q.series_offset = self.size()?
            } else {
                break;
            }
        }
        if self.eat("tz") {
            self.need("(")?;
            if !matches!(self.next()?, Token::String(s) if s=="UTC"||s=="Etc/UTC") {
                return Err(Error::unsupported("only the UTC time zone is supported"));
            }
            self.need(")")?;
        }
        if !self.tokens.is_empty() {
            self.need(";")?
        }
        Ok(q)
    }
}
pub fn parse(s: &str, now: i64) -> Result<Vec<Query>> {
    let mut p = Parser {
        tokens: lex(s)?,
        now,
    };
    let mut out = vec![];
    while !p.tokens.is_empty() {
        if p.eat(";") {
            continue;
        }
        if out.len() >= 32 {
            return Err(Error::limit("too many statements"));
        }
        out.push(p.query()?)
    }
    if out.is_empty() {
        return Err(Error::syntax("empty InfluxQL query"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grafana() {
        let q=parse(r#"SHOW MEASUREMENTS WITH MEASUREMENT =~ /dev\/[0-9]/; SELECT mean("value") AS "avg" FROM "lab"."autogen"."hot;c" WHERE ("id" =~ /^(m|n)$/ OR "id" = 'x;y') AND time >= now() - 3h30m AND time <= 1735689600000ms GROUP BY time(1m, -1s), "id" fill(previous) ORDER BY time DESC LIMIT 20;"#,1_000_000_000).unwrap();
        assert_eq!(q.len(), 2);
        assert!(q[0].sources[0].matches("dev/8"));
        assert_eq!(q[1].database.as_deref(), Some("lab"));
        assert!(q[1].sources[0].matches("hot;c"));
        assert_eq!(q[1].window, Some((60_000_000_000, -1_000_000_000)));
        assert_eq!(duration("3h30m").unwrap(), 12_600_000_000_000);
    }
    #[test]
    fn bad_queries() {
        for s in [
            "SELECT mean(v) FROM t GROUP BY time(0s)",
            "DROP DATABASE db",
            "SHOW TAG KEYS FROM invalid.readings",
            "SELECT v FROM t WHERE host =~ /[/",
            "SHOW MEASUREMENTS; DELETE FROM t",
            "SELECT * FROM t WHERE time > 9999999999999999999d",
        ] {
            assert!(parse(s, 0).is_err(), "{s}")
        }
    }
}
