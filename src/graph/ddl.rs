//! SQL/PGQ subset. Deliberately bind table/key references, rather than
//! storing SQL text and interpreting it on a replica during apply.
use super::*;
use sqlparser::tokenizer::Token;

pub(super) struct Cursor<'a>(pub &'a [Token]);
impl Cursor<'_> {
    pub fn take(&mut self, t: Token) -> bool {
        if self.0.first() == Some(&t) {
            self.0 = &self.0[1..];
            true
        } else {
            false
        }
    }
    pub fn need(&mut self, t: Token) -> Result<()> {
        if self.take(t.clone()) {
            Ok(())
        } else {
            Err(Error::syntax(format!("expected {t} in property graph")))
        }
    }
    pub fn eat(&mut self, s: &str) -> bool {
        if matches!(self.0.first(),Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(s))
        {
            self.0 = &self.0[1..];
            true
        } else {
            false
        }
    }
    pub fn word(&mut self, s: &str) -> Result<()> {
        if self.eat(s) {
            Ok(())
        } else {
            Err(Error::syntax(format!("expected {s} in property graph")))
        }
    }
    pub fn id(&mut self) -> Result<String> {
        let Some(Token::Word(w)) = self.0.first() else {
            return Err(Error::syntax("expected graph identifier"));
        };
        self.0 = &self.0[1..];
        let name = if w.quote_style.is_some() {
            w.value.clone()
        } else {
            w.value.to_lowercase()
        };
        validate_name(&name)?;
        Ok(name)
    }
    fn single(&mut self) -> Result<String> {
        self.need(Token::LParen)?;
        let name = self.id()?;
        self.need(Token::RParen)?;
        Ok(name)
    }
    fn endpoint(&mut self, vertex: &Element, kind: &str) -> Result<String> {
        self.word(kind)?;
        self.word("KEY")?;
        let col = self.single()?;
        self.word("REFERENCES")?;
        if self.id()? != vertex.table || self.single()? != vertex.key {
            return Err(Error::invalid(
                "endpoint must reference the declared vertex table and key",
            ));
        }
        Ok(col)
    }
    fn element(&mut self, table: String, key: String) -> Result<Element> {
        self.word("LABEL")?;
        let label = self.id()?;
        self.word("PROPERTIES")?;
        self.need(Token::LParen)?;
        let mut properties = vec![self.id()?];
        while self.take(Token::Comma) {
            let prop = self.id()?;
            if properties.contains(&prop) {
                return Err(Error::new("42701", "duplicate graph property"));
            }
            properties.push(prop);
        }
        self.need(Token::RParen)?;
        self.need(Token::RParen)?;
        Ok(Element {
            table,
            key,
            label,
            properties,
        })
    }
    fn start(&mut self, kind: &str) -> Result<(String, String)> {
        self.word(kind)?;
        self.word("TABLES")?;
        self.need(Token::LParen)?;
        let table = self.id()?;
        self.word("KEY")?;
        Ok((table, self.single()?))
    }
}
pub fn parse(tokens: &[Token]) -> Result<Projection> {
    let mut c = Cursor(tokens);
    let name = c.id()?;
    let (table, key) = c.start("VERTEX")?;
    let vertex = c.element(table, key)?;
    let (table, key) = c.start("EDGE")?;
    let src = c.endpoint(&vertex, "SOURCE")?;
    let dst = c.endpoint(&vertex, "DESTINATION")?;
    let edge = c.element(table, key)?;
    if !c.0.is_empty() {
        return Err(Error::syntax("unexpected tokens after property graph"));
    }
    Ok(Projection {
        name,
        vertex,
        edge,
        src,
        dst,
    })
}

impl Element {
    fn validate<'a>(&self, db: &'a Database) -> Result<&'a Schema> {
        validate_name(&self.label)?;
        validate_name(&self.table)?;
        let s = &db.table(&self.table)?.schema;
        if s.series
            || s.primary != [s.idx(&self.key)?]
            || s.columns[s.primary[0]].kind != Kind::Text
        {
            return Err(Error::invalid(
                "graph tables require a single TEXT primary key",
            ));
        }
        for prop in &self.properties {
            s.idx(prop)?;
        }
        Ok(s)
    }
    fn props(&self) -> String {
        self.properties
            .iter()
            .map(|s| ident(s))
            .collect::<Vec<_>>()
            .join(", ")
    }
}
impl Projection {
    pub fn validate(&self, db: &Database) -> Result<Vec<String>> {
        validate_name(&self.name)?;
        if self.vertex.table == REGISTRY || self.edge.table == REGISTRY {
            return Err(Error::forbidden());
        }
        let v = self.vertex.validate(db)?;
        let e = self.edge.validate(db)?;
        if self.src == self.dst || self.src == self.edge.key || self.dst == self.edge.key {
            return Err(Error::invalid(
                "select distinct edge ID, source and destination columns",
            ));
        }
        if self.edge.properties.iter().any(|k| k == "kind")
            && e.columns[e.idx("kind")?].kind != Kind::Text
        {
            return Err(Error::invalid("mapped edge kind must be TEXT"));
        }
        for col in [&self.src, &self.dst] {
            if e.columns[e.idx(col)?].kind != Kind::Text {
                return Err(Error::invalid("graph endpoints must be TEXT"));
            }
        }
        let has = |p: &str| self.edge.properties.iter().any(|name| name == p);
        if has("valid_from") != has("valid_to") {
            return Err(Error::invalid("expose both validity columns or neither"));
        }
        if has("valid_from") {
            for p in ["valid_from", "valid_to"] {
                if e.columns[e.idx(p)?].kind != Kind::Time {
                    return Err(Error::invalid("graph validity must be TIMESTAMPTZ"));
                }
            }
        }
        for p in ["name", "kind", "signal_id"] {
            if self.vertex.properties.iter().any(|k| k == p)
                && v.columns[v.idx(p)?].kind != Kind::Text
            {
                return Err(Error::invalid(format!("mapped property {p} must be TEXT")));
            }
        }
        Ok(vec![v.id.clone(), e.id.clone()])
    }
    pub fn ddl(&self) -> String {
        let v = &self.vertex;
        let e = &self.edge;
        format!(
            "CREATE PROPERTY GRAPH {}\n  VERTEX TABLES ({} KEY ({}) LABEL {} PROPERTIES ({}))\n  EDGE TABLES ({} KEY ({})\n    SOURCE KEY ({}) REFERENCES {} ({})\n    DESTINATION KEY ({}) REFERENCES {} ({})\n    LABEL {} PROPERTIES ({}))",
            ident(&self.name),
            ident(&v.table),
            ident(&v.key),
            ident(&v.label),
            v.props(),
            ident(&e.table),
            ident(&e.key),
            ident(&self.src),
            ident(&v.table),
            ident(&v.key),
            ident(&self.dst),
            ident(&v.table),
            ident(&v.key),
            ident(&e.label),
            e.props()
        )
    }
    pub fn managed(name: &str, label: &str) -> Self {
        let element = |part: &str, label: &str, props: &[&str]| Element {
            table: format!("{name}_{part}"),
            key: "id".into(),
            label: label.into(),
            properties: props.iter().map(|v| v.to_string()).collect(),
        };
        Self {
            name: name.to_string(),
            vertex: element(
                "nodes",
                "entity",
                &[
                    "id",
                    "name",
                    "kind",
                    "signal_id",
                    "valid_from",
                    "valid_to",
                    "properties",
                ],
            ),
            edge: element(
                "links",
                label,
                &["id", "kind", "valid_from", "valid_to", "properties"],
            ),
            src: "src".into(),
            dst: "dst".into(),
        }
    }
}
