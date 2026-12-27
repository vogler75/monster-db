//! Influx database names. A name reaches a whole MonsterDB database, one table
//! with a column `measurement`, or a stored read-only query of that layout.
use crate::{
    engine::{Database, State},
    error::{Error, Result},
    schema::{Column, Role, Schema},
    value::Kind,
};
use serde::{Deserialize, Serialize};

/// The tag that holds the measurement name in a shared table or query.
pub const MEASUREMENT: &str = "measurement";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub sql: String,
    /// Result columns with their roles, in the order of the query.
    pub columns: Vec<Column>,
    /// Tables and joined measurements that must not disappear.
    pub relations: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Target {
    Database,
    Table(String),
    Query(Stored),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InfluxName {
    pub id: String,
    pub name: String,
    pub target: Target,
}
impl InfluxName {
    pub fn new(name: String, target: Target) -> Self {
        Self {
            id: format!("influx-{}", uuid::Uuid::new_v4().simple()),
            name,
            target,
        }
    }
    pub fn uses(&self, relation: &str) -> bool {
        match &self.target {
            Target::Database => false,
            Target::Table(t) => t == relation,
            Target::Query(q) => q.relations.iter().any(|r| r == relation),
        }
    }
}

/// The kinds of value one Influx field can hold, in the order InfluxDB prefers
/// them when a field has several.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    Number,
    Text,
    Bool,
}
impl Class {
    pub fn of(kind: Kind) -> Option<Self> {
        match kind {
            Kind::Text => Some(Self::Text),
            Kind::Bool => Some(Self::Bool),
            k if k.numeric() => Some(Self::Number),
            _ => None,
        }
    }
    pub fn column(self, field: &str) -> String {
        match self {
            Self::Number => field.to_owned(),
            Self::Text => format!("{field}_text"),
            Self::Bool => format!("{field}_bool"),
        }
    }
    /// The Influx field behind a column name, if the name follows the layout.
    pub fn field(self, column: &str) -> Option<&str> {
        match self {
            Self::Number => Some(column),
            Self::Text => column.strip_suffix("_text"),
            Self::Bool => column.strip_suffix("_bool"),
        }
        .filter(|f| !f.is_empty())
    }
}
/// The Influx field of a stored field column. Other names stand for themselves.
pub fn field_name(c: &Column) -> &str {
    Class::of(c.kind)
        .and_then(|k| k.field(&c.name))
        .unwrap_or(&c.name)
}

/// A new shared table. Further tags and fields arrive with their first write.
pub fn layout(table: &str, tags: &[String]) -> Result<Schema> {
    let mut columns = vec![
        Column::new("time", Kind::Time, Role::Time),
        Column::new(MEASUREMENT, Kind::Text, Role::Tag).required(),
    ];
    columns.extend(
        tags.iter()
            .map(|t| Column::new(t.clone(), Kind::Text, Role::Tag)),
    );
    columns.push(Column::new("value", Kind::F64, Role::Field));
    columns.push(Column::new("value_text", Kind::Text, Role::Field));
    Schema::new(table, true, columns, vec![])
}
pub fn check_layout(s: &Schema) -> Result<()> {
    s.measurement().map(|_| ()).ok_or_else(|| {
        Error::invalid(format!(
            "table {} needs measurement TEXT NOT NULL as its first tag",
            s.name
        ))
    })
}

impl State {
    /// Resolve the name an Influx client sent. An explicit name takes
    /// precedence over the MonsterDB database that owns it.
    pub fn influx(&self, name: &str) -> Result<(&Database, &Target)> {
        for db in self.databases.values() {
            if let Some(n) = db.influx.get(name) {
                return Ok((db, &n.target));
            }
        }
        Ok((self.database(name)?, &Target::Database))
    }
    /// A name is unique in the cluster. Only the database that owns it may
    /// carry the same name.
    pub fn check_influx_name(&self, owner: &str, name: &str) -> Result<()> {
        if self.databases.values().any(|d| d.influx.contains_key(name)) {
            return Err(Error::new("42710", "Influx database already exists"));
        }
        if name != owner && self.databases.contains_key(name) {
            return Err(Error::new(
                "42710",
                "a MonsterDB database with this name already exists",
            ));
        }
        Ok(())
    }
}
impl Database {
    pub fn check_unused(&self, relation: &str) -> Result<()> {
        match self.influx.values().find(|n| n.uses(relation)) {
            Some(n) => Err(Error::new(
                "2BP01",
                format!("remove the Influx database {} first", n.name),
            )),
            None => self.check_sql_view_unused(relation),
        }
    }
}
