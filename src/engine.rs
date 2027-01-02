//! Deterministic state machine shared by SQL, Line Protocol and management.
//! Commands never consult a clock or parse SQL during apply. Active-active
//! patches can read pinned pages and recompute projections after merging.
use crate::{
    error::{Error, Result},
    influx::names::{InfluxName, Target, check_layout},
    schema::{Key, Schema, View, validate_name},
    sql::views::SqlView,
    storage::{Block, Segment, hex},
    table::{Table, TableImage},
    value::{self, Row, Value},
};
use imbl::OrdMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, sync::Arc};

const LOAD_THREADS: usize = 8;
pub const REQUEST_RETENTION: i64 = 86_400;
pub const MAX_COMMAND: usize = 16 << 20;
pub const MAX_MUTATIONS: usize = 100_000;

#[derive(Debug, Clone)]
pub struct Database {
    pub name: String,
    pub revision: u64,
    /// Local snapshot boundary for volatile plans and cursors. A database can
    /// be dropped and recreated with the same name and revision. Never use
    /// this process-local value to decide the result of a replicated command.
    pub(crate) loaded_at_index: u64,
    pub tables: BTreeMap<String, Table>,
    pub external: BTreeMap<String, Arc<crate::external::Definition>>,
    pub(crate) files: Arc<crate::external::Files>,
    pub views: BTreeMap<String, View>,
    pub influx: BTreeMap<String, InfluxName>,
    pub sql_views: BTreeMap<String, SqlView>,
    pub graphs: BTreeMap<String, crate::graph::Definition>,
    /// Reserved numbers of identity columns by column ID. They are not part of
    /// the schema, so a reservation does not invalidate prepared writes.
    pub sequences: BTreeMap<String, Sequence>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sequence {
    /// The highest number that any node may have handed out.
    pub bound: i64,
    /// Numbers up to here belong to an earlier owner and must not be committed
    /// any more. A reader could already be past them.
    pub floor: i64,
    /// The leader that reserved the numbers above the floor.
    pub owner: u64,
}
impl Database {
    pub(crate) fn segments<'a>(
        &'a self,
        table: &'a Table,
    ) -> impl Iterator<Item = crate::table::SegmentInfo> {
        let archive =
            crate::archive::mounted(self).filter(|a| a.catalog.schema.id == table.schema.id);
        table
            .segments()
            .chain(archive.into_iter().flat_map(|a| a.segments()))
    }

    fn new(name: &str, loaded_at_index: u64) -> Self {
        Self {
            name: name.into(),
            revision: 1,
            loaded_at_index,
            tables: BTreeMap::new(),
            external: BTreeMap::new(),
            files: Default::default(),
            views: BTreeMap::new(),
            influx: BTreeMap::new(),
            sql_views: BTreeMap::new(),
            graphs: BTreeMap::new(),
            sequences: BTreeMap::new(),
        }
    }
    /// Tables with a foreign key to this one, except itself.
    pub(crate) fn referencing<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Table> {
        self.tables.values().filter(move |t| {
            t.schema.name != table && t.schema.extras.foreign.iter().any(|f| f.table == table)
        })
    }
    /// Index names are unique within a database.
    fn check_names(&self, s: &Schema) -> Result<()> {
        for i in &s.extras.indexes {
            let taken = self.tables.contains_key(&i.name)
                || self.external.contains_key(&i.name)
                || self.tables.values().any(|t| {
                    t.schema.id != s.id && t.schema.extras.indexes.iter().any(|o| o.name == i.name)
                });
            if taken {
                return Err(Error::new(
                    "42P07",
                    format!("relation {} already exists", i.name),
                ));
            }
        }
        Ok(())
    }
    fn check_foreign(&self, s: &Schema) -> Result<()> {
        for f in &s.extras.foreign {
            let parent = if f.table == s.name {
                s
            } else {
                &*self.table(&f.table)?.schema
            };
            let key = parent.referable().ok_or_else(|| {
                Error::unsupported("a foreign key must point to a primary key of one column")
            })?;
            if parent.columns[key].kind != s.columns[f.column].kind {
                return Err(Error::new(
                    "42804",
                    format!("foreign key {} has another type than its target", f.name),
                ));
            }
        }
        Ok(())
    }
    /// All rows of a table must satisfy a foreign key that was added later.
    fn check_existing(&self, t: &Table, f: &crate::schema::Foreign) -> Result<()> {
        let parent = self.table(&f.table)?;
        for bytes in t.references(f.column) {
            let key = Key {
                partition: 0,
                bytes: bytes.to_vec(),
            };
            if !parent.exists(&key)? {
                return Err(Error::new(
                    "23503",
                    format!("a row of {} violates foreign key {}", t.schema.name, f.name),
                ));
            }
        }
        Ok(())
    }
    /// Test all foreign keys that these writes can violate, on the state after
    /// them. A row that changed after `base` makes it a conflict to retry.
    pub(crate) fn check_references(
        &self,
        changes: &[Change],
        base: u64,
        horizon: u64,
    ) -> Result<()> {
        for c in changes {
            let Change::Write { table, rows, .. } = c else {
                continue;
            };
            let Some(t) = self.tables.get(table).filter(|t| !t.schema.series) else {
                continue;
            };
            for f in &t.schema.extras.foreign {
                let parent = self.table(&f.table)?;
                for row in rows.iter().filter_map(|m| m.row.as_ref()) {
                    let v = row.get(f.column).unwrap_or(&Value::Null);
                    if v == &Value::Null {
                        continue;
                    }
                    let key = parent.schema.reference(v)?;
                    if !parent.exists(&key)? {
                        let version = parent.version(&key)?;
                        if version > base || version <= horizon && base < horizon {
                            return Err(Error::conflict());
                        }
                        return Err(Error::new(
                            "23503",
                            format!(
                                "insert or update on table {table} violates foreign key {}, no such row in {}",
                                f.name, f.table
                            ),
                        ));
                    }
                }
            }
            let children = || {
                self.tables.values().flat_map(|c| {
                    let foreign = c.schema.extras.foreign.iter();
                    foreign.filter(|f| f.table == *table).map(move |f| (c, f))
                })
            };
            if children().next().is_none() {
                continue;
            }
            for m in rows.iter().filter(|m| m.row.is_none()) {
                if t.exists(&m.key)? {
                    continue;
                }
                for (child, f) in children() {
                    let Some(key) = child.referrers(f.column, &m.key).pop() else {
                        continue;
                    };
                    if child.version(&key)? > base {
                        return Err(Error::conflict());
                    }
                    return Err(Error::new(
                        "23503",
                        format!(
                            "update or delete on table {table} violates foreign key {} on table {}",
                            f.name, child.schema.name
                        ),
                    ));
                }
            }
        }
        Ok(())
    }
    pub fn id(&self) -> String {
        format!("db-{}", self.name)
    }
    pub fn table(&self, name: &str) -> Result<&Table> {
        self.tables.get(name).ok_or_else(|| {
            if self.external.contains_key(name) {
                Error::new("25006", format!("external table {name} is read-only"))
            } else if self.sql_views.contains_key(name) {
                Error::new("42809", format!("{name} is a read-only view, not a table"))
            } else {
                Error::missing(name)
            }
        })
    }
    pub fn view(&self, name: &str) -> Result<(&View, &Table)> {
        let v = self.views.get(name).ok_or_else(|| Error::missing(name))?;
        Ok((v, self.table(&v.table)?))
    }
    pub fn check_view(&self, v: &View) -> Result<()> {
        let lookup = match &v.join {
            Some(j) => Some(&*self.table(&j.table)?.schema),
            None => None,
        };
        v.validate(&self.table(&v.table)?.schema, lookup)
    }
    /// Joined measurements share the namespace of tables, as SQL reads both.
    pub fn check_view_name(&self, v: &View) -> Result<()> {
        if self.views.contains_key(&v.name) {
            return Err(Error::new("42P07", "measurement already exists"));
        }
        self.check_no_sql_view(&v.name)?;
        if v.join.is_some() && self.tables.contains_key(&v.name) {
            return Err(Error::new("42P07", "a table with this name already exists"));
        }
        Ok(())
    }
    pub fn check_view_tags(&self, table: &str, row: &Row) -> Result<()> {
        // The tags of a time series may be absent.
        if self.tables.get(table).is_some_and(|t| t.schema.series) {
            return Ok(());
        }
        for v in self.views.values().filter(|v| v.table == table) {
            v.check_tags(row)?
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct Settings {
    pub revision: u64,
    pub entries: BTreeMap<String, u64>,
}
impl Settings {
    pub fn initial() -> Self {
        Self {
            revision: 1,
            ..Default::default()
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Token {
    pub key: String,
    pub fingerprint: String,
}
impl Token {
    pub fn new(user: &str, id: &str, body: &[u8]) -> Result<Self> {
        if id.is_empty() || id.len() > 128 || id.chars().any(char::is_control) {
            return Err(Error::invalid("invalid request ID"));
        }
        Ok(Self {
            key: format!("{}:{user}{id}", user.len()),
            fingerprint: hex(&Sha256::digest(body)),
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
pub struct Applied {
    pub index: u64,
    pub resource: Option<String>,
    pub revision: Option<u64>,
    pub affected: u64,
    #[serde(default)]
    pub batch: Option<crate::active::BatchId>,
    /// Compact JSON receipt for an atomic topology edit, replayable after recovery.
    #[serde(default)]
    pub graph: Option<String>,
}
// Checkpoints encode structs as positional MessagePack arrays. Only trailing
// fields may be omitted. Preserve the earlier four/five-field encoding when
// there is no graph receipt, including in hashes of graph-free backups.
impl Serialize for Applied {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let len = if self.graph.is_some() {
            6
        } else if self.batch.is_some() {
            5
        } else {
            4
        };
        let mut out = s.serialize_struct("Applied", len)?;
        out.serialize_field("index", &self.index)?;
        out.serialize_field("resource", &self.resource)?;
        out.serialize_field("revision", &self.revision)?;
        out.serialize_field("affected", &self.affected)?;
        if len >= 5 {
            out.serialize_field("batch", &self.batch)?
        }
        if len >= 6 {
            out.serialize_field("graph", &self.graph)?
        }
        out.end()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub fingerprint: String,
    pub expires: i64,
    pub outcome: Result<Applied>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Mutation {
    pub key: Key,
    pub row: Option<Arc<Row>>,
}
impl Mutation {
    pub fn bytes(&self) -> usize {
        self.key.bytes.len()
            + 32
            + self
                .row
                .as_ref()
                .map_or(0, |r| r.iter().map(Value::bytes).sum())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Change {
    CreateDatabase,
    Schema {
        schema: Schema,
        expected: Option<u64>,
        guard_data: bool,
    },
    DropTable {
        name: String,
        id: String,
        revision: u64,
    },
    CreateView(View),
    DropView {
        name: String,
        id: String,
        revision: u64,
    },
    Write {
        table: String,
        id: String,
        revision: u64,
        rows: Vec<Mutation>,
    },
    Configure {
        node: u64,
        expected: u64,
        entries: BTreeMap<String, u64>,
    },
    /// Remember a rejected management operation for idempotent retries.
    Reject(Error),
    Bulk(crate::bulk::Import),
    CreateInflux(InfluxName),
    DropInflux {
        name: String,
        id: String,
    },
    /// Remove the database of the command with all tables and measurements.
    DropDatabase,
    /// Typed fields prior to any default filling. Never executed outside a journal batch.
    Observe(crate::active::Observations),
    Journal(Box<crate::active::Action>),
    /// Create a view, or replace the given revision of it.
    CreateSqlView {
        view: SqlView,
        expected: Option<u64>,
    },
    DropSqlView {
        name: String,
        id: String,
        revision: u64,
    },
    Graph(Box<crate::graph::Commit>),
    /// Reserve numbers of an identity column. The result has the new bound as
    /// its revision.
    Reserve {
        id: String,
        column: usize,
        owner: u64,
        count: i64,
    },
    /// Delete many rows of an ordinary table. The keys are packed.
    Erase {
        table: String,
        id: String,
        revision: u64,
        count: usize,
        #[serde(with = "crate::value::blob")]
        keys: Vec<u8>,
    },
    /// Delete all points of a time series before a time.
    Purge {
        table: String,
        id: String,
        revision: u64,
        before: i64,
    },
    /// The smallest reserved number that the writes of this command use.
    Issued {
        id: String,
        column: usize,
        first: i64,
    },
    CreateExternal(Arc<crate::external::Definition>),
    DropExternal {
        name: String,
        id: String,
        revision: u64,
    },
}
impl Change {
    pub fn write(schema: &Schema, rows: Vec<Mutation>) -> Self {
        Self::Write {
            table: schema.name.clone(),
            id: schema.id.clone(),
            revision: schema.revision,
            rows,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Command {
    pub db: String,
    pub base: u64,
    pub catalog: Option<u64>,
    pub changes: Vec<Change>,
    pub token: Option<Token>,
    pub issued: i64,
    /// Identifies one submission, so that its outcome can be found after a lost
    /// answer. Commands with deletions always have one. Earlier versions never
    /// wrote it, so it also tells where their part of the log ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<Mark>,
}
pub type Mark = [u8; 16];
/// Successful commands with a mark that this node applied lately. This is not
/// part of the replicated state and does not affect any command.
#[derive(Debug, Clone, Default)]
pub struct Recent {
    done: imbl::HashMap<Mark, Applied>,
    order: imbl::Vector<(i64, u64, Mark)>,
    /// All of them after this log index are here.
    since: u64,
}
impl Recent {
    const TIME: i64 = 120 * 1_000_000_000;
    const MOST: usize = 200_000;
    fn add(&mut self, mark: Mark, issued: i64, done: &Applied) {
        self.done.insert(mark, done.clone());
        self.order.push_back((issued, done.index, mark));
        while let Some((at, index, mark)) = self.order.front().copied()
            && (self.order.len() > Self::MOST || at < issued - Self::TIME)
        {
            self.order.pop_front();
            self.done.remove(&mark);
            self.since = index;
        }
    }
}
// Raft diagnostic output must never include user documents or retry tokens.
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Command")
            .field("base", &self.base)
            .field("catalog", &self.catalog)
            .field("change_count", &self.changes.len())
            .finish_non_exhaustive()
    }
}
/// Deletions of one command. All of them apply at once.
pub const MAX_DELETES: usize = 2_000_000;
/// Fewer deletions are ordinary row changes.
const PACKED: usize = 10_000;
fn pack(keys: &[Vec<u8>]) -> Result<Vec<u8>> {
    use std::io::Write;
    let mut out = flate2::write::ZlibEncoder::new(vec![], flate2::Compression::fast());
    for key in keys {
        out.write_all(&(key.len() as u32).to_be_bytes())
            .and_then(|_| out.write_all(key))
            .map_err(Error::internal)?;
    }
    out.finish().map_err(Error::internal)
}
fn unpack(count: usize, data: &[u8]) -> Result<Vec<Mutation>> {
    use std::io::Read;
    if count > MAX_DELETES {
        return Err(Error::limit("commit too large"));
    }
    let mut input = std::io::BufReader::new(flate2::read::ZlibDecoder::new(data));
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let mut len = [0; 4];
        input.read_exact(&mut len).map_err(Error::internal)?;
        let len = u32::from_be_bytes(len) as usize;
        if len > crate::schema::MAX_KEY {
            return Err(Error::invalid("invalid packed key"));
        }
        let mut bytes = vec![0; len];
        input.read_exact(&mut bytes).map_err(Error::internal)?;
        out.push(Mutation {
            key: Key {
                partition: 0,
                bytes,
            },
            row: None,
        });
    }
    Ok(out)
}
impl Command {
    /// Whether this deletes rows of ordinary tables.
    pub(crate) fn deletes(&self) -> bool {
        self.changes.iter().any(|c| match c {
            Change::Write { rows, .. } => {
                rows.iter().any(|m| m.row.is_none() && m.key.partition == 0)
            }
            Change::Erase { .. } => true,
            _ => false,
        })
    }
    pub(crate) fn marked(mut self) -> Self {
        self.mark = Some(uuid::Uuid::new_v4().into_bytes());
        self
    }
    /// Give large deletions of ordinary tables their compact form.
    pub fn packed(&self) -> Result<Self> {
        let mut out = self.clone();
        out.changes = vec![];
        for c in &self.changes {
            let Change::Write {
                table,
                id,
                revision,
                rows,
            } = c
            else {
                out.changes.push(c.clone());
                continue;
            };
            let gone = |m: &&Mutation| m.row.is_none() && m.key.partition == 0;
            let count = rows.iter().filter(gone).count();
            if count < PACKED {
                out.changes.push(c.clone());
                continue;
            }
            let mut keys = rows
                .iter()
                .filter(gone)
                .map(|m| m.key.bytes.clone())
                .collect::<Vec<_>>();
            keys.sort_unstable();
            out.changes.push(Change::Erase {
                table: table.clone(),
                id: id.clone(),
                revision: *revision,
                count,
                keys: pack(&keys)?,
            });
            let rest = rows
                .iter()
                .filter(|m| !gone(m))
                .cloned()
                .collect::<Vec<_>>();
            if !rest.is_empty() {
                out.changes.push(Change::Write {
                    table: table.clone(),
                    id: id.clone(),
                    revision: *revision,
                    rows: rest,
                });
            }
        }
        Ok(out)
    }
    /// The same command with one change per deleted row.
    fn unpacked(&self) -> Result<Option<Self>> {
        if !self
            .changes
            .iter()
            .any(|c| matches!(c, Change::Erase { .. }))
        {
            return Ok(None);
        }
        let mut out = self.clone();
        for c in &mut out.changes {
            if let Change::Erase {
                table,
                id,
                revision,
                count,
                keys,
            } = c
            {
                *c = Change::Write {
                    rows: unpack(*count, keys)?,
                    table: std::mem::take(table),
                    id: std::mem::take(id),
                    revision: *revision,
                };
            }
        }
        Ok(Some(out))
    }
    pub fn new(db: &str, base: u64, changes: Vec<Change>) -> Self {
        Self {
            db: db.into(),
            base,
            catalog: None,
            changes,
            token: None,
            issued: value::now(),
            mark: None,
        }
    }
    pub fn ddl(db: &Database, base: u64, change: Change) -> Self {
        Self {
            catalog: Some(db.revision),
            ..Self::new(&db.name, base, vec![change])
        }
    }
    pub fn check_size(&self) -> Result<usize> {
        let mut count = 0;
        let mut size = 0;
        for c in &self.changes {
            if let Change::Write { rows, .. } = c {
                count += rows.len();
                size += rows.iter().map(Mutation::bytes).sum::<usize>();
            } else if let Change::Observe(observations) = c {
                let (n, bytes) = observations.size();
                count += n;
                size += bytes;
            } else if let Change::Erase { keys, .. } = c {
                size += keys.len() + 256;
            } else if let Change::Bulk(b) = c {
                size += b.data.len() + 1024;
            } else {
                size += rmp_serde::to_vec(c).map_err(Error::internal)?.len()
            }
        }
        if size > MAX_COMMAND || count > MAX_MUTATIONS {
            return Err(Error::limit("commit too large"));
        }
        Ok(size)
    }
}

#[derive(Clone, Debug, Default)]
pub struct State {
    /// Local file access is never serialized or used in replicated decisions.
    pub(crate) files: Arc<crate::external::Files>,
    pub dual: Option<crate::active::Journal>,
    pub index: u64,
    pub databases: BTreeMap<String, Database>,
    pub receipts: crate::receipts::Ledger,
    pub settings: BTreeMap<u64, Settings>,
    pub pending_bytes: u64,
    /// Times and log indexes of recent commands, about one per minute.
    pub history: Vec<(i64, u64)>,
    pub recent: Recent,
}
/// Time for which an ordinary table must remember its deleted keys. No
/// transaction lasts longer than half of it.
const REMEMBER: i64 = 600 * 1_000_000_000;
#[derive(Clone, Debug, Deserialize)]
pub struct DatabaseImage {
    pub name: String,
    pub revision: u64,
    pub tables: Vec<TableImage>,
    pub views: BTreeMap<String, View>,
    #[serde(default)]
    pub influx: BTreeMap<String, InfluxName>,
    #[serde(default)]
    pub sql_views: BTreeMap<String, SqlView>,
    #[serde(default)]
    pub graphs: BTreeMap<String, crate::graph::Definition>,
    #[serde(default)]
    pub sequences: BTreeMap<String, Sequence>,
    #[serde(default)]
    pub external: BTreeMap<String, Arc<crate::external::Definition>>,
}
// See `Applied`: only trailing fields may be left out.
impl Serialize for DatabaseImage {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let len = if !self.external.is_empty() {
            9
        } else if !self.sequences.is_empty() {
            8
        } else if !self.graphs.is_empty() {
            7
        } else {
            6
        };
        let mut out = s.serialize_struct("DatabaseImage", len)?;
        out.serialize_field("name", &self.name)?;
        out.serialize_field("revision", &self.revision)?;
        out.serialize_field("tables", &self.tables)?;
        out.serialize_field("views", &self.views)?;
        out.serialize_field("influx", &self.influx)?;
        out.serialize_field("sql_views", &self.sql_views)?;
        if len >= 7 {
            out.serialize_field("graphs", &self.graphs)?;
        }
        if len >= 8 {
            out.serialize_field("sequences", &self.sequences)?;
        }
        if len >= 9 {
            out.serialize_field("external", &self.external)?;
        }
        out.end()
    }
}
#[derive(Clone, Debug, Deserialize)]
pub struct Image {
    pub index: u64,
    pub databases: Vec<DatabaseImage>,
    pub receipts: OrdMap<String, Receipt>,
    pub settings: BTreeMap<u64, Settings>,
    #[serde(default)]
    pub retry_pages: crate::receipts::Pages,
    #[serde(default)]
    pub dual: Option<crate::active::Snapshot>,
    #[serde(default)]
    pub history: Vec<(i64, u64)>,
}
// Fields are stored by position, so one that is used needs all before it.
impl Serialize for Image {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let len = if !self.history.is_empty() {
            7
        } else if self.dual.is_some() {
            6
        } else {
            5
        };
        let mut out = s.serialize_struct("Image", len)?;
        out.serialize_field("index", &self.index)?;
        out.serialize_field("databases", &self.databases)?;
        out.serialize_field("receipts", &self.receipts)?;
        out.serialize_field("settings", &self.settings)?;
        out.serialize_field("retry_pages", &self.retry_pages)?;
        if len >= 6 {
            out.serialize_field("dual", &self.dual)?;
        }
        if len >= 7 {
            out.serialize_field("history", &self.history)?;
        }
        out.end()
    }
}
impl Image {
    /// All files except retry records and the active-active delivery queue.
    pub(crate) fn table_files(&self) -> impl Iterator<Item = &Segment> {
        // Several days can share one file.
        let mut seen = std::collections::HashSet::new();
        self.databases
            .iter()
            .flat_map(|d| &d.tables)
            .flat_map(|t| {
                let cold = t.cold.values().flat_map(|d| &d.slices);
                let cold = cold.flat_map(|s| s.files.iter());
                let cold = cold.map(|f| (f.joined(), &f.segment));
                let parts = t.parts.values().flatten();
                parts.map(|s| (false, s)).chain(cold)
            })
            .filter(move |(joined, s)| !joined || seen.insert(s.hash.as_str()))
            .map(|(_, s)| s)
            .chain(self.databases.iter().flat_map(|d| &d.tables).flat_map(|t| {
                let merged = t.merged.iter().map(|r| &r.segment);
                t.runs.iter().map(|r| &r.segment).chain(merged)
            }))
    }
    pub fn files(&self) -> impl Iterator<Item = &Segment> {
        self.table_files()
            .chain(&self.retry_pages.blocks)
            .chain(self.dual.iter().flat_map(|d| d.files()))
    }
    pub fn load(&self, dir: &Path) -> Result<State> {
        self.load_with(dir, usize::MAX, &|part| part.verify(dir))
    }
    /// The caller verifies each table segment, so that it can show progress or
    /// reuse an earlier checksum of the same file. If the key index would exceed
    /// the limit, the oldest rows move to time slices while loading.
    pub(crate) fn load_with(
        &self,
        dir: &Path,
        limit: usize,
        verify: &(dyn Fn(&Segment) -> Result<std::path::PathBuf> + Sync),
    ) -> Result<State> {
        use rayon::prelude::*;
        let mut state = State {
            dual: self.dual.as_ref().map(|d| d.load(dir)).transpose()?,
            index: self.index,
            receipts: crate::receipts::Ledger::load(
                dir,
                &self.receipts,
                &self.retry_pages,
                self.index,
            )?,
            settings: self.settings.clone(),
            history: self.history.clone(),
            recent: Recent {
                since: self.index,
                ..Default::default()
            },
            ..State::default()
        };
        // Checksums dominate loading. Share one bounded pool between tables,
        // partitions and segments, so that a single large table also benefits.
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(LOAD_THREADS));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .map_err(Error::internal)?;
        let limit = crate::slices::Limit(limit);
        let rows = self
            .databases
            .iter()
            .flat_map(|d| &d.tables)
            .filter(|t| t.schema.series)
            .flat_map(|t| t.parts.values().flatten())
            .map(|s| s.rows)
            .sum();
        let large = crate::table::estimate(rows) > limit.high();
        for db in &self.databases {
            let mut d = Database::new(&db.name, self.index);
            d.views = db.views.clone();
            d.influx = db.influx.clone();
            d.sql_views = db.sql_views.clone();
            for (name, definition) in &db.external {
                definition.validate(name)?;
            }
            d.external = db.external.clone();
            d.graphs = db.graphs.clone();
            d.sequences = db.sequences.clone();
            d.revision = db.revision;
            d.tables = pool.install(|| {
                db.tables
                    .par_iter()
                    .map(|t| {
                        let table = if large && t.schema.series {
                            Table::shell(t)?
                        } else {
                            Table::load(t, self.index, verify)?
                        };
                        Ok((t.schema.name.clone(), table))
                    })
                    .collect::<Result<_>>()
            })?;
            state.databases.insert(db.name.clone(), d);
        }
        if large {
            self.load_series(&mut state, dir, limit, verify)?;
        }
        Ok(state)
    }
    /// Load the newest days first and keep as many rows indexed as fit. At most
    /// one day exceeds the limit for a moment.
    fn load_series(
        &self,
        state: &mut State,
        dir: &Path,
        limit: crate::slices::Limit,
        verify: &(dyn Fn(&Segment) -> Result<std::path::PathBuf> + Sync),
    ) -> Result<()> {
        let mut days = vec![];
        for db in &self.databases {
            for t in db.tables.iter().filter(|t| t.schema.series) {
                days.extend(t.parts.keys().map(|&day| (day, &db.name, t)));
            }
        }
        days.sort_by_key(|d| std::cmp::Reverse(d.0));
        let mut joined = std::collections::HashMap::new();
        for t in self.databases.iter().flat_map(|d| &d.tables) {
            joined.extend(t.joined(verify)?);
        }
        let mut used = 0;
        for (day, db, image) in days {
            let table = state
                .databases
                .get_mut(db)
                .and_then(|d| d.tables.get_mut(&image.schema.name))
                .ok_or_else(|| Error::internal("missing table"))?;
            let part = table.load_part(image, day, self.index, &joined, verify)?;
            used += part.index_size();
            table.add_part(day, part);
            if used > limit.low() {
                let before = table.index_size();
                let need = used - limit.low();
                table.shed(dir, day, self.index, need, limit.slice())?;
                used -= before - table.index_size();
            }
        }
        for db in &self.databases {
            for image in db.tables.iter().filter(|t| t.schema.series) {
                let tables = state.databases.get_mut(&db.name).map(|d| &mut d.tables);
                let table = tables.and_then(|t| t.get_mut(&image.schema.name));
                table
                    .ok_or_else(|| Error::internal("missing table"))?
                    .load_runs(image, self.index, verify)?;
            }
        }
        Ok(())
    }
}

impl State {
    pub(crate) fn attach_external(&mut self, files: &Arc<crate::external::Files>) {
        self.files = files.clone();
        for db in self.databases.values_mut() {
            db.files = files.clone();
        }
    }
    pub fn initial(db: &str) -> Self {
        let mut state = Self::default();
        state.databases.insert(db.into(), Database::new(db, 0));
        state
    }
    pub fn database(&self, name: &str) -> Result<&Database> {
        self.databases
            .get(name)
            .ok_or_else(|| Error::new("3D000", format!("unknown database {name}")))
    }
    pub fn table(&self, db: &str, name: &str) -> Result<&Table> {
        self.database(db)?.table(name)
    }
    pub fn settings_for(&self, node: u64) -> Settings {
        self.settings
            .get(&node)
            .cloned()
            .unwrap_or_else(Settings::initial)
    }
    pub fn setting(&self, node: u64, key: &str, default: u64) -> u64 {
        [node, 0]
            .into_iter()
            .find_map(|n| self.settings.get(&n)?.entries.get(key).copied())
            .unwrap_or(default)
    }
    /// Whether a command with this mark was applied. None if this node cannot
    /// tell, because it loaded or forgot the commands after `base`.
    pub(crate) fn outcome(&self, mark: Mark, base: u64) -> Option<Option<Applied>> {
        match self.recent.done.get(&mark) {
            Some(done) => Some(Some(done.clone())),
            None => (self.recent.since <= base).then_some(None),
        }
    }
    pub fn receipt(&self, token: &Token, at: i64) -> Option<Result<Applied>> {
        let stored = self.receipts.get(&token.key)?;
        if at >= stored.expires {
            return None;
        }
        Some(if stored.fingerprint == token.fingerprint {
            stored.outcome.clone()
        } else {
            Err(Error::new(
                "23505",
                "request ID reused with different content",
            ))
        })
    }
    /// Changes of ordinary tables that are based on an older state are refused,
    /// so keys that were deleted up to here can be forgotten.
    pub fn horizon(&self) -> u64 {
        match (&self.dual, self.history.last(), self.history.first()) {
            (None, Some(last), Some(first)) if last.0 - first.0 >= REMEMBER => first.1,
            _ => 0,
        }
    }
    fn remember(&mut self, cmd: &Command) {
        // Only deleted rows need the history. It must start at the same command
        // on all nodes. After an upgrade, each one repeats another part of the
        // old log, so that must not start it.
        let minute = 60 * 1_000_000_000;
        match self.history.last() {
            None if cmd.mark.is_none() || !cmd.deletes() => return,
            // The clock was wrong. Start again with the new one, but never
            // lower the horizon, as nodes may already have forgotten keys.
            Some(last) if cmd.issued < last.0 - REMEMBER => {
                self.history = vec![(cmd.issued - REMEMBER, self.horizon())];
            }
            Some(last) if cmd.issued < last.0 + minute => return,
            _ => (),
        }
        self.history.push((cmd.issued, self.index));
        while self.history.len() > 2 && cmd.issued - self.history[1].0 >= REMEMBER {
            self.history.remove(0);
        }
    }
    /// Even a rejected command advances the applied index. Only an entirely
    /// valid batch replaces the old logical state.
    pub fn apply(&mut self, cmd: &Command, index: u64) -> Result<Applied> {
        if index <= self.index {
            return Err(Error::internal("non-increasing log index"));
        }
        self.index = index;
        self.receipts.advance(cmd.issued);
        if self.dual.is_none() {
            self.remember(cmd);
        }
        if let Some(t) = &cmd.token
            && let Some(previous) = self.receipt(t, cmd.issued)
        {
            return previous;
        }
        let mut next = self.clone();
        let result = match cmd.changes.as_slice() {
            [Change::Journal(action)] => next.apply_journal(action),
            _ if next.dual.is_some() => Err(Error::invalid(
                "active-active command missing journal envelope",
            )),
            _ => next.execute(cmd),
        };
        if result.is_ok() {
            *self = next
        }
        // An outbox capacity race made no durable promise to this producer.
        // Let it retry the same ID as soon as the peer drains the queue.
        if let Some(t) = &cmd.token
            && !(self.dual.is_some() && result.as_ref().is_err_and(|e| e.code == "53300"))
        {
            self.receipts.record(t, index, result.clone());
        }
        if let (Some(mark), Ok(done)) = (cmd.mark, &result) {
            self.recent.add(mark, cmd.issued, done);
        }
        result
    }
    pub(crate) fn execute(&mut self, cmd: &Command) -> Result<Applied> {
        self.execute_merged(cmd, false)
    }
    pub(crate) fn execute_merged(&mut self, cmd: &Command, remote: bool) -> Result<Applied> {
        if cmd.base >= self.index {
            return Err(Error::conflict());
        }
        if let Some(v) = cmd.catalog
            && self.database(&cmd.db)?.revision != v
        {
            return Err(Error::conflict());
        }
        let mut applied = Applied {
            index: self.index,
            ..Default::default()
        };
        let size = cmd.check_size()?;
        if !matches!(&cmd.changes[..], [Change::Bulk(_)]) {
            self.pending_bytes += size as u64;
        }
        let unpacked = cmd.unpacked()?;
        let cmd = unpacked.as_ref().unwrap_or(cmd);
        let horizon = self.horizon();
        for c in &cmd.changes {
            if let Change::Reject(e) = c {
                return Err(e.clone());
            }
            if matches!(c, Change::CreateDatabase) {
                validate_name(&cmd.db)?;
                if self.databases.contains_key(&cmd.db) {
                    return Err(Error::new("42P04", "database already exists"));
                }
                if self
                    .databases
                    .values()
                    .any(|d| d.influx.contains_key(&cmd.db))
                {
                    return Err(Error::new(
                        "42P04",
                        "an Influx database with this name already exists",
                    ));
                }
                let mut db = Database::new(&cmd.db, self.index);
                db.files = self.files.clone();
                applied.resource = Some(db.id());
                applied.revision = Some(db.revision);
                self.databases.insert(cmd.db.clone(), db);
                continue;
            }
            if matches!(c, Change::DropDatabase) {
                let db = self
                    .databases
                    .remove(&cmd.db)
                    .ok_or_else(|| Error::new("3D000", "unknown database"))?;
                applied.resource = Some(db.id());
                continue;
            }
            if let Change::Configure {
                node,
                expected,
                entries,
            } = c
            {
                crate::settings::validate(*node, entries)?;
                let cfg = self.settings.entry(*node).or_insert_with(Settings::initial);
                if cfg.revision != *expected {
                    return Err(Error::conflict());
                }
                cfg.entries.extend(entries.clone());
                cfg.revision += 1;
                applied.resource = Some(format!("settings-{node}"));
                applied.revision = Some(cfg.revision);
                continue;
            }
            if let Change::CreateInflux(n) = c {
                validate_name(&n.name)?;
                self.check_influx_name(&cmd.db, &n.name)?;
            }
            let db = self
                .databases
                .get_mut(&cmd.db)
                .ok_or_else(|| Error::new("3D000", "unknown database"))?;
            match c {
                Change::Graph(g) => {
                    if db
                        .tables
                        .get(crate::graph::REGISTRY)
                        .is_some_and(|t| t.last_write > cmd.base)
                    {
                        return Err(Error::conflict());
                    }
                    g.apply(db, &mut applied, remote)?;
                    #[cfg(feature = "test-controls")]
                    if g.create.is_some() {
                        crate::faults::crash(crate::faults::GRAPH_CATALOG);
                    }
                    if !g.ddl() {
                        continue;
                    }
                }
                Change::CreateInflux(n) => {
                    if let Target::Table(t) = &n.target {
                        check_layout(&db.table(t)?.schema)?;
                    }
                    db.influx.insert(n.name.clone(), n.clone());
                    applied.resource = Some(n.id.clone());
                }
                Change::DropInflux { name, id } => {
                    db.graph_dependency(name)?;
                    if db.influx.get(name).is_none_or(|n| n.id != *id) {
                        return Err(Error::conflict());
                    }
                    db.influx.remove(name);
                    applied.resource = Some(id.clone());
                }
                Change::Reserve {
                    id,
                    column,
                    owner,
                    count,
                } => {
                    let table = db.tables.values().find(|t| {
                        t.schema.id == *id
                            && t.schema.columns.get(*column).is_some_and(|c| c.identity())
                    });
                    let Some(table) = table.filter(|_| *count > 0) else {
                        return Err(Error::conflict());
                    };
                    let name = format!("{id}:{column}");
                    if !db.sequences.contains_key(&name) {
                        // An import can have written numbers before.
                        let used = table.largest_key(*column).unwrap_or(0).max(0);
                        db.sequences.entry(name.clone()).or_default().bound = used;
                    }
                    let s = db.sequences.entry(name).or_default();
                    if s.owner != *owner {
                        s.owner = *owner;
                        s.floor = s.bound;
                    }
                    s.bound = s
                        .bound
                        .checked_add(*count)
                        .ok_or_else(|| Error::new("2200H", "identity numbers are used up"))?;
                    applied.revision = Some(s.bound as u64);
                    continue;
                }
                Change::Issued { id, column, first } => {
                    let known = db.sequences.get(&format!("{id}:{column}"));
                    if known.is_none_or(|s| *first <= s.floor) {
                        return Err(Error::conflict());
                    }
                    continue;
                }
                Change::Journal(_) | Change::Observe(_) => {
                    return Err(Error::invalid(
                        "unexpected internal active-active operation",
                    ));
                }
                Change::CreateDatabase
                | Change::DropDatabase
                | Change::Erase { .. }
                | Change::Configure { .. }
                | Change::Reject(_) => {
                    unreachable!()
                }
                Change::Bulk(b) => {
                    let t = db.tables.get_mut(&b.table).ok_or_else(Error::conflict)?;
                    if t.schema.id != b.id || t.schema.revision != b.revision {
                        return Err(Error::conflict());
                    }
                    let mut meta = b.meta.clone();
                    meta.version = self.index;
                    t.learn(&b.measurements);
                    applied.affected += t.attach(
                        meta,
                        b.block
                            .clone()
                            .ok_or_else(|| Error::internal("missing local segment"))?,
                    )?;
                    continue;
                }
                Change::Schema {
                    schema,
                    expected,
                    guard_data,
                } => {
                    let mut s = schema.clone();
                    s.validate()?;
                    db.check_names(&s)?;
                    db.check_foreign(&s)?;
                    if let Some(old) = db.tables.get_mut(&s.name) {
                        if expected.is_none() {
                            return Err(Error::new("42P07", "table already exists"));
                        }
                        if Some(old.schema.revision) != *expected
                            || old.schema.id != s.id
                            || old.schema.revision + 1 != s.revision
                            || *guard_data && old.last_write > cmd.base
                        {
                            return Err(Error::conflict());
                        }
                        if !s.columns.starts_with(&old.schema.columns)
                            || old.schema.series != s.series
                            || (!s.series && old.schema.primary != s.primary)
                        {
                            return Err(Error::unsupported(
                                "only additive schema changes are supported",
                            ));
                        }
                        // Sealed segments keep their columns and read added
                        // ones as NULL, which only suits optional plain columns.
                        if !old.runs.is_empty()
                            && s.columns[old.schema.columns.len()..]
                                .iter()
                                .any(|c| !c.nullable || c.generated.is_some())
                        {
                            return Err(Error::unsupported(
                                "a table with bulk history only accepts optional columns",
                            ));
                        }
                        old.directory = Default::default();
                        let known = std::mem::replace(&mut old.schema, Arc::new(s.clone()));
                        old.reindex()?;
                        let added = s
                            .extras
                            .foreign
                            .iter()
                            .filter(|f| !known.extras.foreign.contains(f))
                            .collect::<Vec<_>>();
                        if !added.is_empty() {
                            let t = &db.tables[&s.name];
                            for f in added {
                                db.check_existing(t, f)?;
                            }
                        }
                    } else {
                        if expected.is_some() {
                            return Err(Error::conflict());
                        }
                        if db
                            .views
                            .get(&s.name)
                            .is_some_and(|v| s.series || v.join.is_some())
                        {
                            return Err(Error::new("42P07", "measurement already exists"));
                        }
                        db.check_no_sql_view(&s.name)?;
                        db.tables.insert(s.name.clone(), Table::new(s.clone()));
                    }
                    if s.series {
                        db.views.insert(s.name.clone(), View::native(&s));
                    }
                    applied.resource = Some(s.id);
                    applied.revision = Some(s.revision);
                }
                Change::CreateExternal(definition) => {
                    let s = &definition.schema;
                    db.check_external_name(&s.name)?;
                    definition.validate(&s.name)?;
                    db.external.insert(s.name.clone(), definition.clone());
                    applied.resource = Some(s.id.clone());
                    applied.revision = Some(s.revision);
                }
                Change::DropExternal { name, id, revision } => {
                    if db
                        .external
                        .get(name)
                        .is_none_or(|t| t.schema.id != *id || t.schema.revision != *revision)
                    {
                        return Err(Error::conflict());
                    }
                    db.check_unused(name)?;
                    db.external.remove(name);
                    applied.resource = Some(id.clone());
                }
                Change::DropTable { name, id, revision } => {
                    if name == crate::graph::REGISTRY {
                        return Err(Error::forbidden());
                    }
                    db.graph_dependency(name)?;
                    let t = db.table(name)?;
                    if t.schema.id != *id || t.schema.revision != *revision {
                        return Err(Error::conflict());
                    }
                    db.check_unused(name)?;
                    if let Some(other) = db.referencing(name).next() {
                        return Err(Error::new(
                            "2BP01",
                            format!("table {} references this table", other.schema.name),
                        ));
                    }
                    if db.views.values().any(|v| {
                        v.table == *name && v.read_only
                            || v.join.as_ref().is_some_and(|j| j.table == *name)
                    }) {
                        return Err(Error::new(
                            "2BP01",
                            "remove the measurements of this table first",
                        ));
                    }
                    if t.schema.series {
                        db.views.remove(name);
                    }
                    db.tables.remove(name);
                    let prefix = format!("{id}:");
                    db.sequences
                        .retain(|column, _| !column.starts_with(&prefix));
                    applied.resource = Some(id.clone());
                }
                Change::CreateView(v) => {
                    db.check_view_name(v)?;
                    db.check_view(v)?;
                    let t = db.table(&v.table)?;
                    // Only rows of a relational source had to be checked.
                    if !t.schema.series && t.last_write > cmd.base {
                        return Err(Error::conflict());
                    }
                    db.views.insert(v.name.clone(), v.clone());
                    applied.resource = Some(v.id.clone());
                    applied.revision = Some(v.revision);
                }
                Change::DropView { name, id, revision } => {
                    db.graph_dependency(name)?;
                    let v = db.views.get(name).ok_or_else(|| Error::missing(name))?;
                    if !v.read_only {
                        return Err(Error::unsupported(
                            "native measurement belongs to its table",
                        ));
                    }
                    if v.id != *id || v.revision != *revision {
                        return Err(Error::conflict());
                    }
                    if v.join.is_some() {
                        db.check_unused(name)?;
                    }
                    db.views.remove(name);
                    applied.resource = Some(id.clone());
                }
                Change::CreateSqlView { view, expected } => {
                    let old = db.sql_views.get(&view.name);
                    if old.is_some() && expected.is_none() {
                        db.check_no_sql_view(&view.name)?;
                    }
                    if old.map(|o| o.revision) != *expected
                        || old.is_some_and(|o| o.id != view.id || o.revision + 1 != view.revision)
                    {
                        return Err(Error::conflict());
                    }
                    if let Some(old) = old {
                        db.check_replacement(old, view)?;
                    }
                    db.check_sql_view(view)?;
                    db.sql_views.insert(view.name.clone(), view.clone());
                    applied.resource = Some(view.id.clone());
                    applied.revision = Some(view.revision);
                }
                Change::DropSqlView { name, id, revision } => {
                    db.graph_dependency(name)?;
                    if db
                        .sql_views
                        .get(name)
                        .is_none_or(|v| v.id != *id || v.revision != *revision)
                    {
                        return Err(Error::conflict());
                    }
                    db.check_unused(name)?;
                    db.sql_views.remove(name);
                    applied.resource = Some(id.clone());
                }
                Change::Purge {
                    table,
                    id,
                    revision,
                    before,
                } => {
                    if self.dual.is_some() {
                        return Err(Error::unsupported("DELETE by time in active/active"));
                    }
                    let t = db.tables.get_mut(table).ok_or_else(Error::conflict)?;
                    if t.schema.id != *id || t.schema.revision != *revision {
                        return Err(Error::conflict());
                    }
                    if !t.schema.series {
                        return Err(Error::internal("deletion by time in an ordinary table"));
                    }
                    applied.affected += t.purge(*before, self.index)?;
                    continue;
                }
                Change::Write {
                    table,
                    id,
                    revision,
                    rows,
                } => {
                    if table == crate::graph::REGISTRY && !crate::graph::guarded(&cmd.changes) {
                        return Err(Error::forbidden());
                    }
                    let t = db.tables.get_mut(table).ok_or_else(Error::conflict)?;
                    if t.schema.id != *id || t.schema.revision != *revision {
                        return Err(Error::conflict());
                    }
                    let prior = t.prior(rows.iter().map(|m| &m.key))?;
                    for m in rows {
                        if t.sealed(&m.key) {
                            return Err(Error::unsupported("overlapping write to sealed history"));
                        }
                        // Nodes forget keys that were deleted up to the horizon
                        // at different times. They must all refuse the same.
                        let version = t.version_with(&prior, &m.key);
                        let forgotten = version <= horizon && !t.exists_with(&prior, &m.key);
                        if version > cmd.base
                            || forgotten && cmd.base < horizon && !t.schema.series && !remote
                            || t.purged(&m.key) > cmd.base
                        {
                            return Err(Error::conflict());
                        }
                        if let Some(row) = &m.row {
                            if row.len() != t.schema.columns.len() || t.schema.key(row)? != m.key {
                                return Err(Error::internal("invalid materialized key"));
                            }
                            for (c, v) in t.schema.columns.iter().zip(row.iter()) {
                                c.check(v)?
                            }
                            for v in db
                                .views
                                .values()
                                .filter(|v| v.table == *table && !t.schema.series)
                            {
                                v.check_tags(row)?
                            }
                        }
                        t.put_with(&prior, &m.key, m.row.clone(), self.index, None);
                        #[cfg(feature = "test-controls")]
                        if table == crate::graph::REGISTRY {
                            crate::faults::crash(crate::faults::GRAPH_ROW);
                        }
                        applied.affected += 1;
                    }
                    continue;
                }
            }
            db.revision += 1;
        }
        if let Some(db) = self.databases.get(&cmd.db) {
            db.check_references(&cmd.changes, cmd.base, horizon)?;
        }
        Ok(applied)
    }
    pub fn files(&self) -> impl Iterator<Item = &Arc<Block>> {
        self.databases
            .values()
            .flat_map(|db| db.tables.values())
            .flat_map(Table::files)
            .chain(self.receipts.files())
            .chain(self.dual.iter().flat_map(|d| d.files()))
    }
    pub fn checkpoint(&self, dir: &Path, compact: bool) -> Result<(Self, Image)> {
        self.checkpoint_with_workers(dir, compact, 1)
    }
    pub fn checkpoint_with_workers(
        &self,
        dir: &Path,
        compact: bool,
        workers: usize,
    ) -> Result<(Self, Image)> {
        use rayon::prelude::*;
        let mut persisted = self.clone();
        let tables = persisted
            .databases
            .values_mut()
            .flat_map(|d| d.tables.values_mut())
            .collect::<Vec<_>>();
        let budget = crate::table::MergeBudget::default();
        let horizon = self.horizon();
        let flush = |t: &mut Table| -> Result<()> {
            *t = t.checkpoint(dir, compact, &budget, horizon)?;
            Ok(())
        };
        if tables.len() > 1 && workers > 1 {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(workers.min(tables.len()))
                .build()
                .map_err(Error::internal)?;
            pool.install(|| tables.into_par_iter().try_for_each(flush))?;
        } else {
            tables.into_iter().try_for_each(flush)?;
        }
        persisted.pending_bytes = 0;
        let (receipts, retry_pages) = persisted.receipts.checkpoint(dir)?;
        let image = Image {
            dual: persisted
                .dual
                .as_mut()
                .map(|d| d.checkpoint(dir))
                .transpose()?,
            index: self.index,
            receipts,
            retry_pages,
            settings: self.settings.clone(),
            history: self.history.clone(),
            databases: persisted
                .databases
                .values()
                .map(|db| DatabaseImage {
                    name: db.name.clone(),
                    revision: db.revision,
                    views: db.views.clone(),
                    influx: db.influx.clone(),
                    sql_views: db.sql_views.clone(),
                    external: db.external.clone(),
                    graphs: db.graphs.clone(),
                    sequences: db.sequences.clone(),
                    tables: db.tables.values().map(Table::image).collect(),
                })
                .collect(),
        };
        Ok((persisted, image))
    }
    pub fn adopt(&mut self, persisted: &Self, flushed: u64) {
        if let (Some(active), Some(saved)) = (&mut self.dual, &persisted.dual) {
            active.adopt(saved);
        }
        self.receipts.adopt(&persisted.receipts, persisted.index);
        for (name, db) in &mut self.databases {
            if let Some(old) = persisted.databases.get(name) {
                for (n, t) in &mut db.tables {
                    if let Some(p) = old.tables.get(n) {
                        t.adopt(p, persisted.index)
                    }
                }
            }
        }
        self.pending_bytes = self.pending_bytes.saturating_sub(flushed);
    }
    /// Compare logical states at one barrier independent of file layout.
    pub fn fingerprint(&self) -> Result<String> {
        self.fingerprint_with(&crate::table::Scan::default())
    }
    pub fn fingerprint_with(&self, scan: &crate::table::Scan) -> Result<String> {
        let mut hash = Sha256::new();
        hash.update(rmp_serde::to_vec(&(self.index, &self.settings)).map_err(Error::internal)?);
        if !self.history.is_empty() {
            hash.update(rmp_serde::to_vec(&self.history).map_err(Error::internal)?);
        }
        self.receipts.hash_into(&mut hash)?;
        for db in self.databases.values() {
            if !db.external.is_empty() {
                hash.update(rmp_serde::to_vec(&db.external).map_err(Error::internal)?);
            }
            if !db.graphs.is_empty() {
                hash.update(rmp_serde::to_vec(&db.graphs).map_err(Error::internal)?);
            }
            if !db.sequences.is_empty() {
                hash.update(rmp_serde::to_vec(&db.sequences).map_err(Error::internal)?);
            }
            hash.update(
                rmp_serde::to_vec(&(&db.name, db.revision, &db.views, &db.influx, &db.sql_views))
                    .map_err(Error::internal)?,
            );
            for t in db.tables.values() {
                t.hash_into(&mut hash, scan)?;
            }
        }
        Ok(hex(&hash.finalize()))
    }
}
