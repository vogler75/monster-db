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
    /// Stored only when present, so other catalogs keep their bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Fill>,
}
/// The value of a column that an INSERT leaves out.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fill {
    /// The text form of a constant.
    Literal(String),
    /// The start of the transaction.
    Now,
    /// The next number of a sequence. `always` rejects other values.
    Identity { always: bool },
    /// The start of the transaction in whole seconds since 1970.
    Epoch,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    pub sql: String,
}
/// A reference to the whole primary key of another table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Foreign {
    pub name: String,
    pub column: usize,
    pub table: String,
    pub cascade: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Index {
    pub name: String,
    pub columns: Vec<IndexColumn>,
    /// The predicate as written. It is informational, the index has all rows.
    pub filter: Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexColumn {
    pub column: usize,
    pub descending: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct Extras {
    pub key_name: Option<String>,
    pub checks: Vec<Check>,
    pub foreign: Vec<Foreign>,
    pub indexes: Vec<Index>,
    /// Combine the finished days of a time series into files for a month.
    #[serde(default)]
    pub monthly: bool,
    /// Merge the finished days of a time series only once they are this old.
    #[serde(default)]
    pub merge_after_days: u32,
}
/// The log and checkpoints store fields by position. Unused fields at the end are
/// left out, so that earlier versions can read the schema, but never one before
/// a field that is used.
impl Serialize for Extras {
    fn serialize<S: serde::Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let after = self.merge_after_days > 0;
        let monthly = self.monthly || after;
        let fields = 4 + usize::from(monthly) + usize::from(after);
        let mut out = to.serialize_struct("Extras", fields)?;
        out.serialize_field("key_name", &self.key_name)?;
        out.serialize_field("checks", &self.checks)?;
        out.serialize_field("foreign", &self.foreign)?;
        out.serialize_field("indexes", &self.indexes)?;
        if monthly {
            out.serialize_field("monthly", &self.monthly)?;
        }
        if after {
            out.serialize_field("merge_after_days", &self.merge_after_days)?;
        }
        out.end()
    }
}
impl Extras {
    /// Names of constraints and indexes share one name space here.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.key_name
            .iter()
            .chain(self.checks.iter().map(|c| &c.name))
            .chain(self.foreign.iter().map(|f| &f.name))
            .chain(self.indexes.iter().map(|i| &i.name))
            .map(String::as_str)
    }
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}
impl Column {
    pub fn new(name: impl Into<String>, kind: Kind, role: Role) -> Self {
        Self {
            name: name.into(),
            kind,
            role,
            nullable: role != Role::Time,
            generated: None,
            default: None,
        }
    }
    pub fn identity(&self) -> bool {
        matches!(self.default, Some(Fill::Identity { .. }))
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub id: String,
    pub name: String,
    pub series: bool,
    pub columns: Vec<Column>,
    pub primary: Vec<usize>,
    pub revision: u64,
    /// Constraints and indexes of a relational table. Stored only when present.
    #[serde(default, skip_serializing_if = "Extras::is_empty")]
    pub extras: Extras,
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

/// Encode a value of an index so that bytes compare like SQL values.
pub(crate) fn sortable(kind: Kind, v: &Value, out: &mut Vec<u8>) -> Result<()> {
    if v == &Value::Null {
        out.push(2);
        return Ok(());
    }
    out.push(1);
    match (v, kind) {
        (Value::Float(f), _) => {
            // Zero has two representations that compare equal.
            let bits = (f + 0.0).to_bits() as i64;
            let ordered = bits ^ ((bits >> 63) | i64::MIN);
            out.extend(ordered.to_be_bytes());
            Ok(())
        }
        (Value::Decimal(s), Kind::Decimal(p, r)) => {
            let n = crate::value::decimal(s, p, r)?;
            out.extend((n ^ i128::MIN).to_be_bytes());
            Ok(())
        }
        _ => encode(v, out),
    }
}
/// The key encoding of one value.
pub(crate) fn encode(v: &Value, out: &mut Vec<u8>) -> Result<()> {
    match v {
        Value::Text(s) | Value::Decimal(s) => {
            out.extend(s.as_bytes());
            out.push(0)
        }
        Value::Int(n) | Value::Time(n) => out.extend(signed(*n)),
        Value::Uint(n) => out.extend(n.to_be_bytes()),
        Value::Bool(v) => out.push(*v as u8),
        // Keep the order and mark the end of each part.
        Value::Bytes(b) => {
            for &b in b {
                out.push(b);
                if b == 0 {
                    out.push(0xff)
                }
            }
            out.extend([0, 0])
        }
        Value::TextArray(items) => {
            for item in items {
                match item {
                    Some(s) => {
                        out.push(1);
                        out.extend(s.as_bytes());
                        out.push(0)
                    }
                    None => out.push(2),
                }
            }
            out.push(0)
        }
        Value::IntArray(items) => {
            for item in items {
                match item {
                    Some(n) => {
                        out.push(1);
                        out.extend(signed(*n))
                    }
                    None => out.push(2),
                }
            }
            out.push(0)
        }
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
            extras: Extras::default(),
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
        if !crate::graph::internal(self) {
            validate_name(&self.name)?;
        }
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
                if !c.kind.scalar()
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
            if let Some(fill) = &c.default {
                let fits = match fill {
                    Fill::Literal(s) => c.kind.parse(s).is_ok(),
                    Fill::Now => c.kind == Kind::Time,
                    Fill::Epoch => matches!(c.kind, Kind::I32 | Kind::I64),
                    Fill::Identity { .. } => matches!(c.kind, Kind::I32 | Kind::I64) && !c.nullable,
                };
                if self.series || c.generated.is_some() || !fits {
                    return Err(Error::new(
                        "42P16",
                        format!("unsupported default for column {}", c.name),
                    ));
                }
            }
        }
        self.validate_extras()?;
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
    fn validate_extras(&self) -> Result<()> {
        let e = &self.extras;
        if (e.monthly || e.merge_after_days > 0) && !self.series {
            return Err(Error::unsupported(
                "only a time series merges the files of finished days",
            ));
        }
        let other = Extras {
            monthly: false,
            merge_after_days: 0,
            ..e.clone()
        };
        if self.series && !other.is_empty() {
            return Err(Error::unsupported(
                "time-series tables have no constraints or indexes",
            ));
        }
        let mut names = HashSet::new();
        for name in e.names() {
            validate_name(name)?;
            if !names.insert(name) {
                return Err(Error::new("42710", format!("{name} already exists")));
            }
        }
        for i in &e.indexes {
            let mut used = HashSet::new();
            if i.columns.is_empty()
                || i.columns.iter().any(|c| {
                    !used.insert(c.column)
                        || self.columns.get(c.column).is_none_or(|c| c.kind.document())
                })
            {
                return Err(Error::unsupported(
                    "an index needs distinct columns that are not JSON",
                ));
            }
        }
        for f in &e.foreign {
            let column = self.columns.get(f.column);
            if column.is_none_or(|c| c.generated.is_some()) {
                return Err(Error::invalid("invalid column in a foreign key"));
            }
        }
        Ok(())
    }
    /// The name of the primary key constraint and its index.
    pub fn key_name(&self) -> String {
        let name = self.extras.key_name.clone();
        name.unwrap_or_else(|| format!("{}_pkey", self.name))
    }
    /// The column that other tables can reference.
    pub fn referable(&self) -> Option<usize> {
        match (&self.primary[..], self.series) {
            (&[i], false) => Some(i),
            _ => None,
        }
    }
    /// The key of the row that a foreign key value points to.
    pub fn reference(&self, v: &Value) -> Result<Key> {
        let mut bytes = Vec::new();
        encode(v, &mut bytes)?;
        Ok(Key {
            partition: 0,
            bytes,
        })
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
                .filter(|&i| s.columns[i].kind.scalar())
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
                .is_none_or(|c| !c.kind.scalar() || c.kind == Kind::Time)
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Every combination survives the log, and earlier versions can read a
    /// schema that does not use the new fields.
    #[test]
    fn stored_extras_keep_their_positions() {
        for (monthly, merge_after_days, fields) in
            [(false, 0, 4), (true, 0, 5), (false, 3650, 6), (true, 7, 6)]
        {
            let extras = Extras {
                key_name: Some("k".into()),
                monthly,
                merge_after_days,
                ..Default::default()
            };
            let data = rmp_serde::to_vec(&extras).unwrap();
            assert_eq!(data[0], 0x90 | fields, "length of the list");
            assert_eq!(rmp_serde::from_slice::<Extras>(&data).unwrap(), extras);
            let named = rmp_serde::to_vec_named(&extras).unwrap();
            assert_eq!(rmp_serde::from_slice::<Extras>(&named).unwrap(), extras);
            let json = serde_json::to_string(&extras).unwrap();
            assert_eq!(serde_json::from_str::<Extras>(&json).unwrap(), extras);
        }
    }
    #[test]
    fn index_values_sort_like_sql() {
        let check = |kind: Kind, values: &[&str]| {
            let mut last = vec![];
            for v in values {
                let mut out = vec![];
                sortable(kind, &kind.parse(v).unwrap(), &mut out).unwrap();
                assert!(out > last, "{kind:?} {v}");
                last = out;
            }
            let mut null = vec![];
            sortable(kind, &Value::Null, &mut null).unwrap();
            assert!(null > last);
        };
        check(Kind::F64, &["-1e300", "-2", "-1e-300", "0", "1e-300", "2"]);
        check(
            Kind::Decimal(10, 2),
            &["-10.5", "-9", "0", "0.01", "9", "10"],
        );
        check(Kind::I64, &["-9223372036854775808", "-1", "0", "5"]);
        check(Kind::Text, &["", "a", "a b", "ab", "b"]);
        check(Kind::Bytes, &["", r"\x00", r"\x0000", r"\x0001", r"\x01"]);
        check(Kind::TextArray, &["{}", "{\"\"}", "{a}", "{a,a}", "{ab}"]);
        check(Kind::Bool, &["false", "true"]);
        let zero = |s: &str| {
            let mut out = vec![];
            sortable(Kind::F64, &Kind::F64.parse(s).unwrap(), &mut out).unwrap();
            out
        };
        assert_eq!(zero("-0"), zero("0"));
    }

    /// Catalogs without the new options must keep their bytes.
    #[test]
    fn options_are_stored_only_when_used() {
        let mut s = Schema::new(
            "t",
            false,
            vec![Column::new("id", Kind::I64, Role::Attribute)],
            vec![0],
        )
        .unwrap();
        let bytes = rmp_serde::to_vec(&s).unwrap();
        assert_eq!(bytes[0], 0x96);
        assert_eq!(rmp_serde::from_slice::<Schema>(&bytes).unwrap(), s);
        s.columns[0].default = Some(Fill::Identity { always: true });
        s.extras.indexes.push(Index {
            name: "i".into(),
            columns: vec![IndexColumn {
                column: 0,
                descending: true,
            }],
            filter: None,
        });
        s.validate().unwrap();
        let bytes = rmp_serde::to_vec(&s).unwrap();
        assert_eq!(rmp_serde::from_slice::<Schema>(&bytes).unwrap(), s);
        s.series = true;
        assert!(s.validate().is_err());
    }
}
