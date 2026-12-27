use crate::{
    document::{Doc, json_path, select},
    error::{Error, Result},
    value::{Kind, Row, Value},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const DAY: i64 = 86_400_000_000_000;
pub const MAX_COLUMNS: usize = 1024;
pub const MAX_KEY: usize = 16 * 1024;

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 255
        || name.chars().any(char::is_control)
        || name.to_ascii_lowercase().starts_with("__mdb_")
    {
        return Err(Error::invalid(
            "names must have 1–255 bytes without control characters or reserved __mdb_ prefix",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Role {
    Attribute,
    Time,
    Tag,
    Field,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projection {
    /// Index in an append-only column list. Part of the stable column ID.
    pub source: usize,
    pub path: String,
    pub error_on_empty: bool,
    pub error_on_error: bool,
}
impl Projection {
    pub fn eval(&self, doc: &Doc, target: Kind) -> Result<Value> {
        let path = json_path(&self.path)?;
        match select(doc, &path) {
            None if self.error_on_empty => Err(Error::new(
                "22035",
                format!("JSON path {} is empty", self.path),
            )),
            None => Ok(Value::Null),
            Some(v) => {
                let result = v.scalar().and_then(|v| match v {
                    Some(v) => target.parse(&v),
                    None => Ok(Value::Null),
                });
                if self.error_on_error {
                    result
                } else {
                    Ok(result.unwrap_or_default())
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub role: Role,
    pub nullable: bool,
    pub generated: Option<Projection>,
}
impl Column {
    pub fn new(name: impl Into<String>, kind: Kind, role: Role) -> Self {
        Self {
            name: name.into(),
            kind,
            role,
            nullable: role != Role::Time,
            generated: None,
        }
    }
    pub fn required(mut self) -> Self {
        self.nullable = false;
        self
    }
    pub fn check(&self, v: &Value) -> Result<()> {
        if v == &Value::Null && !self.nullable {
            return Err(Error::new(
                "23502",
                format!("column {} cannot be null", self.name),
            ));
        }
        if self.role == Role::Tag && v.text() == Some("") {
            return Err(Error::invalid("empty tags are not supported"));
        }
        Ok(())
    }
}

/// What both writers of an active-active pair do with different values for one
/// measurement field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Conflicts {
    /// The value committed last wins.
    Latest,
    /// Keep every value and read NULL until an administrator chooses one.
    Review,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub id: String,
    pub name: String,
    pub series: bool,
    pub columns: Vec<Column>,
    pub primary: Vec<usize>,
    pub revision: u64,
    /// Only for time series. Missing in tables created outside active-active
    /// mode without a choice, and in tables of builds before this option. An
    /// active-active pair reviews conflicts in the latter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicts: Option<Conflicts>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Key {
    pub partition: i64,
    pub bytes: Vec<u8>,
}

pub fn signed(n: i64) -> [u8; 8] {
    ((n as u64) ^ (1 << 63)).to_be_bytes()
}
pub fn unsigned_time(bytes: &[u8]) -> Option<i64> {
    let raw = bytes.last_chunk::<8>()?;
    Some((u64::from_be_bytes(*raw) ^ (1 << 63)) as i64)
}

fn encode(v: &Value, out: &mut Vec<u8>) -> Result<()> {
    match v {
        Value::Text(s) | Value::Decimal(s) => {
            out.extend(s.as_bytes());
            out.push(0)
        }
        Value::Int(n) | Value::Time(n) => out.extend(signed(*n)),
        Value::Uint(n) => out.extend(n.to_be_bytes()),
        Value::Bool(v) => out.push(*v as u8),
        Value::Null => return Err(Error::new("23502", "null primary key")),
        _ => return Err(Error::invalid("invalid primary key type")),
    }
    if out.len() > MAX_KEY {
        return Err(Error::limit("row key exceeds 16 KiB"));
    }
    Ok(())
}

impl Schema {
    pub fn new(
        name: impl Into<String>,
        series: bool,
        columns: Vec<Column>,
        primary: Vec<usize>,
    ) -> Result<Self> {
        let mut s = Self {
            id: format!("tbl-{}", uuid::Uuid::new_v4().simple()),
            name: name.into(),
            series,
            columns,
            primary,
            revision: 1,
            conflicts: None,
        };
        if !s.series {
            for &i in &s.primary {
                if let Some(c) = s.columns.get_mut(i) {
                    c.nullable = false
                }
            }
        }
        s.validate()?;
        Ok(s)
    }
    /// Whether the newest value of a measurement field wins.
    pub fn latest(&self) -> bool {
        self.series && self.conflicts == Some(Conflicts::Latest)
    }
    pub fn column_id(&self, i: usize) -> String {
        format!("{}:{i}", self.id)
    }
    pub fn index_id(&self, id: &str) -> Result<usize> {
        id.strip_prefix(&self.id)
            .and_then(|s| s.strip_prefix(':'))
            .and_then(|s| s.parse().ok())
            .filter(|&i| i < self.columns.len())
            .ok_or_else(|| Error::column(id))
    }
    pub fn idx(&self, name: &str) -> Result<usize> {
        self.columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| Error::column(name))
    }
    /// The column with the measurement name of a table shared by many
    /// measurements. It leads the key, so their rows are stored together.
    pub fn measurement(&self) -> Option<usize> {
        self.indices(Role::Tag).next().filter(|&i| {
            let c = &self.columns[i];
            self.series && !c.nullable && c.name == crate::influx::names::MEASUREMENT
        })
    }
    pub fn time(&self) -> Option<usize> {
        self.columns.iter().position(|c| c.role == Role::Time)
    }
    pub fn indices(&self, role: Role) -> impl Iterator<Item = usize> + '_ {
        self.columns
            .iter()
            .enumerate()
            .filter(move |(_, c)| c.role == role)
            .map(|(i, _)| i)
    }
    pub fn validate(&mut self) -> Result<()> {
        validate_name(&self.name)?;
        if self.columns.len() > MAX_COLUMNS {
            return Err(Error::limit("too many columns"));
        }
        let mut names = HashSet::new();
        for c in &self.columns {
            validate_name(&c.name)?;
            if !names.insert(&c.name) {
                return Err(Error::new("42701", format!("duplicate column {}", c.name)));
            }
            if self.series == (c.role == Role::Attribute) {
                return Err(Error::invalid("invalid column role for table kind"));
            }
            if c.role == Role::Time && (c.kind != Kind::Time || c.nullable) {
                return Err(Error::invalid("time must be TIMESTAMPTZ NOT NULL"));
            }
            if c.role == Role::Tag && c.kind != Kind::Text {
                return Err(Error::invalid("tags must have type TEXT"));
            }
            if let Some(p) = &c.generated {
                if c.kind.document()
                    || matches!(c.role, Role::Tag | Role::Time)
                    || self
                        .columns
                        .get(p.source)
                        .is_none_or(|src| !src.kind.document() || src.generated.is_some())
                {
                    return Err(Error::invalid(
                        "JSON_VALUE requires a document source and a scalar target",
                    ));
                }
                json_path(&p.path)?;
            }
        }
        if self.series {
            if self.indices(Role::Time).count() != 1 || self.indices(Role::Field).count() == 0 {
                return Err(Error::invalid(
                    "time series need one time column and at least one field",
                ));
            }
            self.primary = self
                .indices(Role::Tag)
                .chain(self.indices(Role::Time))
                .collect();
        } else {
            if self.conflicts.is_some() {
                return Err(Error::invalid(
                    "only time series can choose how to handle conflicts",
                ));
            }
            if self.primary.is_empty() {
                return Err(Error::invalid("a primary key is required"));
            }
            let mut used = HashSet::new();
            for &i in &self.primary {
                let Some(c) = self.columns.get(i) else {
                    return Err(Error::invalid("invalid key column"));
                };
                if !used.insert(i)
                    || c.nullable
                    || c.kind.document()
                    || matches!(c.kind, Kind::F32 | Kind::F64)
                    || c.generated.is_some()
                {
                    return Err(Error::invalid(
                        "primary keys require distinct non-null scalar columns (no floats or generated fields)",
                    ));
                }
            }
        }
        Ok(())
    }
    /// Normalize a row before replicating it, parsing a source once for all its generated columns.
    pub fn complete(&self, row: &mut Row) -> Result<()> {
        row.resize(self.columns.len(), Value::Null);
        let mut documents = HashMap::new();
        for (i, c) in self.columns.iter().enumerate() {
            if let Some(p) = &c.generated {
                row[i] = if let Some(src) = row[p.source].text() {
                    let doc = match documents.entry(p.source) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(Doc::parse(src, self.columns[p.source].kind == Kind::Jsonb)?)
                        }
                        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    };
                    p.eval(doc, c.kind)?
                } else {
                    Value::Null
                };
            }
            c.check(&row[i])?;
        }
        Ok(())
    }
    pub fn key(&self, row: &[Value]) -> Result<Key> {
        let mut bytes = Vec::new();
        let mut partition = 0;
        for &idx in &self.primary {
            let value = row.get(idx).unwrap_or(&Value::Null);
            if self.series {
                self.columns[idx].check(value)?;
                match self.columns[idx].role {
                    Role::Tag => {
                        if value == &Value::Null {
                            continue;
                        }
                        bytes.extend(((idx + 1) as u16).to_be_bytes());
                    }
                    Role::Time => {
                        let Value::Time(t) = value else {
                            return Err(Error::invalid("time required"));
                        };
                        partition = t.div_euclid(DAY);
                        bytes.extend(0u16.to_be_bytes());
                    }
                    _ => return Err(Error::internal("invalid series key")),
                }
            }
            encode(value, &mut bytes)?;
        }
        Ok(Key { partition, bytes })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mapping {
    pub idx: usize,
    pub alias: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct View {
    pub id: String,
    pub revision: u64,
    pub table: String,
    pub name: String,
    pub time: usize,
    pub tags: Vec<Mapping>,
    pub fields: Vec<Mapping>,
    pub read_only: bool,
    /// Stored only when present, so catalogs without joins keep their bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<Join>,
}
/// Extra tags from the current row of a lookup table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Join {
    pub table: String,
    /// Source and lookup columns. The lookup side is its whole primary key,
    /// so a point never matches more than one row.
    pub on: Vec<(usize, usize)>,
    /// Hide points without a lookup row instead of omitting their tags.
    pub inner: bool,
    /// Column indices of the lookup table.
    pub tags: Vec<Mapping>,
}
impl View {
    pub fn native(s: &Schema) -> Self {
        let mappings = |role| {
            s.indices(role)
                .filter(|&i| !s.columns[i].kind.document())
                .map(|i| Mapping {
                    idx: i,
                    alias: s.columns[i].name.clone(),
                })
                .collect()
        };
        Self {
            id: format!("view-{}", s.id),
            revision: s.revision,
            table: s.name.clone(),
            name: s.name.clone(),
            time: s.time().expect("validated series"),
            tags: mappings(Role::Tag),
            fields: mappings(Role::Field),
            read_only: false,
            join: None,
        }
    }
    /// Tags from the source table. A joined time series keeps every tag, even
    /// one added later, because two of its series may share all other labels.
    pub fn source_tags(&self, s: &Schema) -> Vec<Mapping> {
        let mut tags = self.tags.clone();
        let Some(join) = self.join.as_ref().filter(|_| s.series) else {
            return tags;
        };
        let mut names: HashSet<String> = self
            .tags
            .iter()
            .chain(&self.fields)
            .chain(&join.tags)
            .map(|m| m.alias.clone())
            .collect();
        names.insert("time".into());
        for idx in s.indices(Role::Tag) {
            if self.tags.iter().any(|m| m.idx == idx) {
                continue;
            }
            let mut alias = s.columns[idx].name.clone();
            if !names.insert(alias.clone()) {
                alias = format!("{}_{alias}", s.name);
                while !names.insert(alias.clone()) {
                    alias.push('_');
                }
            }
            tags.push(Mapping { idx, alias });
        }
        tags
    }
    fn validate_join(&self, join: &Join, s: &Schema, lookup: &Schema) -> Result<()> {
        if lookup.series || lookup.name != join.table || lookup.name == s.name {
            return Err(Error::invalid(
                "the lookup table must be another relational table",
            ));
        }
        let keys: HashSet<_> = join.on.iter().map(|k| k.1).collect();
        if keys.len() != join.on.len() || keys != lookup.primary.iter().copied().collect() {
            return Err(Error::invalid(
                "join the lookup table on each column of its primary key",
            ));
        }
        for &(a, b) in &join.on {
            if s.columns
                .get(a)
                .is_none_or(|c| c.kind != lookup.columns[b].kind)
            {
                return Err(Error::invalid(
                    "joined columns must have the same data type",
                ));
            }
        }
        if join.tags.is_empty() {
            return Err(Error::invalid("select at least one lookup column as a tag"));
        }
        if join.tags.iter().any(|m| {
            lookup
                .columns
                .get(m.idx)
                .is_none_or(|c| c.kind != Kind::Text)
        }) {
            return Err(Error::invalid("lookup tags must be TEXT columns"));
        }
        Ok(())
    }
    /// `lookup` is the schema of the joined table, if this view has one.
    pub fn validate(&self, s: &Schema, lookup: Option<&Schema>) -> Result<()> {
        validate_name(&self.name)?;
        if !self.read_only || self.table != s.name || s.series && self.join.is_none() {
            return Err(Error::invalid("view requires a relational source"));
        }
        match (&self.join, lookup) {
            (Some(join), Some(lookup)) => self.validate_join(join, s, lookup)?,
            (None, None) => (),
            _ => return Err(Error::invalid("missing lookup table")),
        }
        if s.columns
            .get(self.time)
            .is_none_or(|c| c.kind != Kind::Time || c.nullable)
        {
            return Err(Error::invalid("time must be TIMESTAMPTZ NOT NULL"));
        }
        if self.fields.is_empty() {
            return Err(Error::invalid("view requires at least one scalar field"));
        }
        let mut keys = HashSet::from([self.time]);
        let mut names = HashSet::from(["time"]);
        for mapping in &self.tags {
            if s.columns.get(mapping.idx).is_none_or(|c| match s.series {
                true => c.role != Role::Tag,
                false => c.kind != Kind::Text || c.nullable,
            }) || !keys.insert(mapping.idx)
            {
                return Err(Error::invalid(if s.series {
                    "tags must be distinct tag columns"
                } else {
                    "tags must be distinct TEXT NOT NULL columns"
                }));
            }
        }
        if s.series
            && self
                .fields
                .iter()
                .any(|m| s.columns.get(m.idx).is_none_or(|c| c.role != Role::Field))
        {
            return Err(Error::invalid("fields must be field columns"));
        }
        if !s.series && !s.primary.iter().all(|i| keys.contains(i)) {
            return Err(Error::invalid(
                "time and tags must cover the entire primary key",
            ));
        }
        for m in self.tags.iter().chain(&self.fields) {
            validate_name(&m.alias)?;
            if !names.insert(&m.alias) {
                return Err(Error::invalid("duplicate or reserved measurement name"));
            }
            if s.columns
                .get(m.idx)
                .is_none_or(|c| c.kind.document() || c.kind == Kind::Time)
            {
                return Err(Error::invalid(
                    "map a scalar projection, not a document or timestamp",
                ));
            }
        }
        for m in self.join.iter().flat_map(|j| &j.tags) {
            validate_name(&m.alias)?;
            if !names.insert(&m.alias) {
                return Err(Error::invalid("duplicate or reserved measurement name"));
            }
        }
        Ok(())
    }
    /// The names that `source_tags` had to change. Only checked on creation:
    /// a later tag must not block writes.
    pub fn check_names(&self, s: &Schema) -> Result<()> {
        for m in self.source_tags(s).iter().skip(self.tags.len()) {
            let name = &s.columns[m.idx].name;
            if *name != m.alias {
                return Err(Error::invalid(format!(
                    "the name {name} is also a tag of {}, choose another one with AS",
                    s.name
                )));
            }
        }
        Ok(())
    }
    pub fn check_tags(&self, row: &[Value]) -> Result<()> {
        if self.read_only
            && self.tags.iter().any(|m| {
                row.get(m.idx)
                    .and_then(Value::text)
                    .is_none_or(str::is_empty)
            })
        {
            return Err(Error::invalid("view tags must not be empty"));
        }
        Ok(())
    }
    pub fn lookup(&self, name: &str) -> Result<usize> {
        if name == "time" {
            return Ok(self.time);
        }
        self.tags
            .iter()
            .chain(&self.fields)
            .find(|m| m.alias == name)
            .map(|m| m.idx)
            .ok_or_else(|| Error::column(name))
    }
}
