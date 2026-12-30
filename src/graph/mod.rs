//! Property graph projections. The catalog describes a graph. Its contents are
//! either existing SQL rows or ordinary, versioned rows in a private table.
//! All traversals use the caller's pinned database, including pending writes.
use crate::{
    engine::{Applied, Change, Command, Database, Mutation},
    error::{Error, Result},
    schema::{Column, Role, Schema, validate_name},
    table::{Filter, Table},
    value::{Kind, Row, Value},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub mod ddl;
pub mod edits;
pub(crate) mod optimize;
pub mod pattern;
pub mod resolve;
pub mod samples;
pub mod sql;
pub mod templates;
pub mod topology;
pub(crate) mod worker;

pub const REGISTRY: &str = "__mdb_graph_registry";
pub const MAX_ROWS: usize = 100_000;
pub const MAX_DEPTH: usize = 32;
pub const MAX_WORK: usize = 1_000_000;
pub const MAX_BYTES: usize = 32 << 20;
pub const MAX_MATCHES: usize = 100_000;

pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
pub fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Element {
    pub table: String,
    pub key: String,
    pub label: String,
    pub properties: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Projection {
    pub name: String,
    pub vertex: Element,
    pub edge: Element,
    pub src: String,
    pub dst: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Mode {
    Tree,
    Network,
    Mapped,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Definition {
    pub id: String,
    pub projection: Projection,
    pub mode: Mode,
    pub root: Option<String>,
    pub edge_kind: String,
    pub aliases: Vec<String>,
    pub description: String,
    pub sources: Vec<String>,
}
impl Definition {
    pub fn managed(&self) -> bool {
        self.mode != Mode::Mapped
    }
    pub fn name(&self) -> &str {
        &self.projection.name
    }
    pub fn dependency(&self) -> String {
        format!("__mdb_graph:{}", self.name())
    }
    pub fn requires(&self, name: &str) -> bool {
        !self.managed()
            && (self.projection.vertex.table == name || self.projection.edge.table == name)
    }
}

/// A graph command consists of this catalog operation plus, optionally,
/// one Change::Write. Keeping each entity as a separate mutation lets the
/// existing active/active journal reconcile independent edits by primary key.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Commit {
    pub name: String,
    pub id: String,
    pub create: Option<Definition>,
    pub drop: bool,
    pub report: Option<String>,
}

impl Commit {
    pub fn ddl(&self) -> bool {
        self.create.is_some() || self.drop
    }
    pub fn apply(&self, db: &mut Database, applied: &mut Applied, remote: bool) -> Result<()> {
        if let Some(def) = &self.create {
            if db.graphs.contains_key(&self.name) {
                return Err(Error::new("42P07", "property graph already exists"));
            }
            if def.name() != self.name || def.id != self.id || self.drop {
                return Err(Error::invalid("invalid graph identity"));
            }
            if def.managed() {
                if !db.tables.contains_key(REGISTRY) {
                    db.tables
                        .insert(REGISTRY.to_owned(), Table::new(registry_schema()));
                }
            } else if def.projection.validate(db)? != def.sources {
                return Err(Error::conflict());
            }
            db.graphs.insert(self.name.clone(), def.clone());
        } else if remote && !self.ddl() && db.graphs.get(&self.name).is_none_or(|v| v.id != self.id)
        {
            // A peer may have committed this edit immediately before receiving
            // an owner's DROP. Apply its winning registry rows with the same
            // clocks on both writers, including any shared signals. Membership
            // rows carry the retired UUID and can never join the new graph.
            // A local edit must still fail its revision/identity checks.
        } else {
            let old = db
                .graphs
                .get(&self.name)
                .filter(|v| v.id == self.id)
                .ok_or_else(Error::conflict)?;
            if self.drop {
                db.check_sql_view_unused(&old.dependency())?;
                db.graphs.remove(&self.name);
            } else if !old.managed() {
                return Err(Error::invalid(
                    "mapped graph requires SQL edits to its source tables",
                ));
            }
        }
        applied.resource = Some(self.id.clone());
        applied.graph = self.report.clone();
        Ok(())
    }
}

fn registry_schema() -> Schema {
    Schema {
        id: "__mdb_graph_registry_v1".into(),
        name: REGISTRY.into(),
        series: false,
        revision: 1,
        primary: vec![0],
        columns: vec![
            Column::new("key", Kind::Text, Role::Attribute).required(),
            Column::new("record", Kind::Text, Role::Attribute).required(),
        ],
        extras: Default::default(),
    }
}
pub fn internal(s: &Schema) -> bool {
    s.name == REGISTRY && s == &registry_schema()
}
pub fn guarded(changes: &[Change]) -> bool {
    matches!(changes,[Change::Graph(c), Change::Write {table,rows,..}] if table==REGISTRY &&
        (!c.drop || rows.iter().all(|m|m.row.is_none())))
}

impl Database {
    pub fn graph(&self, name: &str) -> Result<&Definition> {
        self.graphs
            .get(name)
            .ok_or_else(|| Error::new("42P01", format!("unknown property graph {name}")))
    }
    pub fn graph_dependency(&self, name: &str) -> Result<()> {
        if let Some(g) = self.graphs.values().find(|g| g.requires(name)) {
            return Err(Error::new(
                "2BP01",
                format!("drop property graph {} first", g.name()),
            ));
        }
        if self.tables.contains_key(REGISTRY) && edits::Registry::load(self)?.uses(name) {
            return Err(Error::new(
                "2BP01",
                "a signal binding depends on this object",
            ));
        }
        Ok(())
    }
}

pub fn drop_graph(db: &Database, index: u64, name: &str) -> Result<Command> {
    let graph = db.graph(name)?;
    db.check_sql_view_unused(&graph.dependency())?;
    let op = Commit {
        name: name.into(),
        id: graph.id.clone(),
        create: None,
        drop: true,
        report: None,
    };
    let mut cmd = Command::ddl(db, index, Change::Graph(Box::new(op)));
    if graph.managed() {
        cmd.changes
            .push(edits::Registry::load(db)?.removal(&graph.id)?);
    }
    cmd.check_size()?;
    Ok(cmd)
}
pub fn create_graph(db: &Database, index: u64, projection: &Projection) -> Result<Command> {
    let def = Definition {
        id: new_id(),
        mode: Mode::Mapped,
        root: None,
        description: String::new(),
        edge_kind: projection.edge.label.clone(),
        aliases: vec![],
        sources: projection.validate(db)?,
        projection: projection.clone(),
    };
    let op = Commit {
        name: projection.name.clone(),
        id: def.id.clone(),
        create: Some(def),
        drop: false,
        report: None,
    };
    Ok(Command::ddl(db, index, Change::Graph(Box::new(op))))
}

/// Use a bound on both work and memory. This path is for topology only.
fn rows(t: &Table) -> Result<Vec<Row>> {
    projected_rows(t, &t.columns())
}
fn projected_rows(t: &Table, cols: &[usize]) -> Result<Vec<Row>> {
    if t.schema.series || t.rows > MAX_ROWS as u64 {
        return Err(Error::limit(
            "graph source must be a bounded relational table",
        ));
    }
    let mut out = Vec::new();
    let mut bytes = 0;
    t.visit_regular(&Filter::default(), cols, |batch| {
        worker::check()?;
        for row in batch {
            bytes += row.iter().map(|v| v.bytes()).sum::<usize>();
            if bytes > MAX_BYTES {
                return Err(Error::limit("graph storage budget exceeded"));
            }
            out.push(row);
        }
        Ok(true)
    })?;
    Ok(out)
}
