//! All write transports stage against the same snapshot. The registry is
//! private, so a client cannot evade validation with a direct UPDATE.
use super::{
    topology::{Link, Node, Topology, Window},
    *,
};
use crate::value::{parse_time, timestamp};
use serde_json::{Value as J, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const MAX_ITEMS: usize = 2048;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Signal {
    pub id: String,
    pub name: String,
    pub quantity: String,
    pub unit: String,
    pub kind: Kind,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Binding {
    pub id: String,
    pub signal_id: String,
    pub device_id: Option<String>,
    pub valid: Window,
    pub source: samples::SourceRef,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Record {
    Member(String, Node),
    Link(String, Link),
    Signal(Signal),
    Binding(Binding),
    Version(String, String),
}
/// Index tag tuples for each wildcard pattern. For example, all signals with
/// ANY occurrence still have a precise (tag,type) key. Only projections with
/// different tag columns or wildcard positions need a broader overlap check.
type SourceKey = (String, String, String);
type TagShape = Vec<(String, bool)>;
type TagTuples = BTreeMap<Vec<samples::Match>, Vec<String>>;
#[derive(Clone, Default)]
struct Channels(BTreeMap<TagShape, TagTuples>);
impl Channels {
    fn key(source: &samples::SourceRef) -> SourceKey {
        (
            source.physical.clone(),
            source.column.clone(),
            source.time.clone(),
        )
    }

    fn tuple(source: &samples::SourceRef) -> (TagShape, Vec<samples::Match>) {
        source
            .coordinates()
            .into_iter()
            .map(|(name, test)| {
                (
                    (name.to_owned(), matches!(test, samples::Match::Any)),
                    test.clone(),
                )
            })
            .unzip()
    }

    fn insert(&mut self, b: &Binding) {
        let (shape, tuple) = Self::tuple(&b.source);
        self.0
            .entry(shape)
            .or_default()
            .entry(tuple)
            .or_default()
            .push(b.id.clone());
    }

    fn candidates<'a>(&'a self, src: &samples::SourceRef) -> impl Iterator<Item = &'a String> + 'a {
        let (shape, tuple) = Self::tuple(src);
        self.0.iter().flat_map(move |(test, tuples)| {
            let same_shape = *test == shape;
            let single = same_shape
                .then(|| tuples.get(&tuple))
                .flatten()
                .into_iter()
                .flatten();
            let others = (!same_shape)
                .then(|| tuples.values())
                .into_iter()
                .flatten()
                .flatten();
            single.chain(others)
        })
    }
}

#[derive(Clone, Default)]
pub struct Registry {
    pub graphs: BTreeMap<String, Topology>,
    pub signals: BTreeMap<String, Signal>,
    pub bindings: BTreeMap<String, Binding>,
    by_signal: BTreeMap<String, Vec<String>>,
    channels: BTreeMap<SourceKey, Channels>,
    versions: BTreeMap<String, String>,
}

fn hash<T: Serialize>(v: &T) -> Result<String> {
    Ok(crate::storage::hex(&Sha256::digest(
        serde_json::to_vec(v).map_err(Error::internal)?,
    )))
}
impl Registry {
    pub fn load(db: &Database) -> Result<Self> {
        let mut r = Self::default();
        if let Some(t) = db.tables.get(REGISTRY) {
            for (i, row) in rows(t)?.into_iter().enumerate() {
                if i % 128 == 0 {
                    worker::check()?;
                }
                let [_, Value::Text(body)] = &row[..] else {
                    return Err(Error::internal("invalid graph registry"));
                };
                match serde_json::from_str::<Record>(body).map_err(Error::internal)? {
                    Record::Member(g, n) => {
                        r.graphs.entry(g).or_default().nodes.insert(n.id.clone(), n);
                    }
                    Record::Link(g, l) => {
                        r.graphs.entry(g).or_default().links.insert(l.id.clone(), l);
                    }
                    Record::Signal(s) => {
                        r.signals.insert(s.id.clone(), s);
                    }
                    Record::Binding(b) => {
                        r.bindings.insert(b.id.clone(), b);
                    }
                    Record::Version(g, v) => {
                        r.versions.insert(g, v);
                    }
                }
            }
        }
        r.reindex();
        Ok(r)
    }
    fn reindex(&mut self) {
        self.by_signal.clear();
        self.channels.clear();
        for b in self.bindings.values() {
            self.by_signal
                .entry(b.signal_id.clone())
                .or_default()
                .push(b.id.clone());
            self.channels
                .entry(Channels::key(&b.source))
                .or_default()
                .insert(b);
        }
    }
    pub fn uses(&self, name: &str) -> bool {
        self.bindings.values().any(|b| b.source.name == name)
    }
    pub fn topology(&self, db: &Database, g: &Definition) -> Result<Topology> {
        if g.managed() {
            let mut view = self.graphs.get(&g.id).cloned().unwrap_or_default();
            // Read shared names and effective edge bounds at this read's
            // snapshot, without rewriting every copy of a signal placement.
            for n in view.nodes.values_mut() {
                if let Some(id) = &n.signal_id {
                    if let Some(s) = self.signals.get(id) {
                        n.name.clone_from(&s.name)
                    } else {
                        view.issues.push(format!("missing signal {id}"))
                    }
                }
            }
            for l in view.links.values_mut() {
                if let (Some(a), Some(b)) = (view.nodes.get(&l.src), view.nodes.get(&l.dst))
                    && let Some(w) = l
                        .valid
                        .intersect(a.valid)
                        .and_then(|w| w.intersect(b.valid))
                {
                    l.valid = w;
                }
            }
            Ok(view)
        } else {
            Topology::mapped(db, g)
        }
    }
    pub fn for_signal<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a Binding> {
        self.by_signal
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|k| self.bindings.get(k))
    }
    pub fn graph_revision(&self, g: &Definition) -> Result<String> {
        let Some(local) = self.graphs.get(&g.id) else {
            return Ok("1".into());
        };
        // Include the complete merged state. Two disconnected writers can
        // advance the same counter while updating different link IDs.
        let v = self.versions.get(&g.id);
        if v.is_some_and(|s| s == "1") {
            return Ok("1".into());
        }
        hash(&(&g.id, v, &local.nodes, &local.links))
    }
    pub fn shared_revision(&self) -> Result<String> {
        hash(&(&self.signals, &self.bindings))
    }
    /// Serialize only changes into the WAL. One ordinary primary key per
    /// member, interval, binding and signal, even in active/active mode.
    fn records(&self) -> Result<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        let mut put = |key: String, r: Record| -> Result<()> {
            if out.len() % 128 == 0 {
                worker::check()?
            }
            out.insert(key, serde_json::to_string(&r).map_err(Error::internal)?);
            Ok(())
        };
        for (g, t) in &self.graphs {
            for n in t.nodes.values() {
                put(
                    format!("n/{g}/{}", n.id),
                    Record::Member(g.clone(), n.clone()),
                )?;
            }
            for e in t.links.values() {
                put(
                    format!("e/{g}/{}", e.id),
                    Record::Link(g.clone(), e.clone()),
                )?;
            }
        }
        for s in self.signals.values() {
            put(format!("s/{}", s.id), Record::Signal(s.clone()))?;
        }
        for b in self.bindings.values() {
            put(format!("b/{}", b.id), Record::Binding(b.clone()))?;
        }
        for (k, v) in &self.versions {
            put(format!("v/{k}"), Record::Version(k.clone(), v.clone()))?;
        }
        Ok(out)
    }
    pub(super) fn removal(mut self, id: &str) -> Result<Change> {
        let before = self.records()?;
        self.graphs.remove(id);
        self.versions.remove(id);
        self.diff(before)
    }
    fn diff(&self, old: BTreeMap<String, String>) -> Result<Change> {
        let schema = registry_schema();
        let mut mutations = vec![];
        let new = self.records()?;
        if new.len() > MAX_ROWS
            || new
                .iter()
                .map(|(k, v)| k.len() + v.len() + 2 * std::mem::size_of::<Value>())
                .sum::<usize>()
                > MAX_BYTES
        {
            return Err(Error::limit("graph registry size limit exceeded"));
        }
        for key in new
            .keys()
            .chain(old.keys().filter(|k| !new.contains_key(*k)))
        {
            let v = new.get(key);
            if old.get(key) == v {
                continue;
            }
            let row = vec![
                Value::Text(key.clone()),
                v.cloned().map(Value::Text).unwrap_or_default(),
            ];
            mutations.push(Mutation {
                key: schema.key(&row)?,
                row: v.map(|_| Arc::new(row)),
            });
        }
        Ok(Change::write(&schema, mutations))
    }
    fn bind(&mut self, db: &Database, id: &str, raw: &BindInput, at: i64) -> Result<String> {
        let source = samples::SourceRef::bind(db, raw)?;
        let valid = Window::from(raw.valid_from.as_deref(), raw.valid_to.as_deref(), at)?;
        if let Some(s) = self.signals.get(id)
            && s.kind != source.kind
        {
            return Err(Error::invalid("a binding cannot change the value type"));
        }
        if let Some(d) = &raw.device_id {
            validate_name(d)?
        }
        if self
            .for_signal(id)
            .any(|b| valid.intersect(b.valid).is_some())
        {
            return Err(Error::invalid("overlapping signal bindings"));
        }
        let group = self.channels.entry(Channels::key(&source)).or_default();
        for (i, key) in group.candidates(&source).enumerate() {
            if i % 128 == 0 {
                worker::check()?
            }
            if let Some(b) = self.bindings.get(key)
                && valid.intersect(b.valid).is_some()
                && source.overlaps(&b.source)
            {
                return Err(Error::invalid(format!(
                    "source already bound to {}, attach the existing signal",
                    b.signal_id
                )));
            }
        }
        let key = new_id();
        let binding = Binding {
            id: key.clone(),
            signal_id: id.into(),
            device_id: raw.device_id.clone(),
            valid,
            source,
        };
        self.by_signal
            .entry(id.to_owned())
            .or_default()
            .push(key.clone());
        group.insert(&binding);
        self.bindings.insert(key.clone(), binding);
        Ok(key)
    }
    fn add_signal(&mut self, db: &Database, n: &SignalInput, at: i64) -> Result<String> {
        validate_name(&n.id)?;
        validate_name(&n.name)?;
        if self.signals.contains_key(&n.id) {
            return Err(Error::new(
                "23505",
                "signal ID exists, reference it with signalId",
            ));
        }
        let kind = if let Some(b) = &n.binding {
            let key = self.bind(db, &n.id, b, at)?;
            self.bindings[&key].source.kind
        } else {
            samples::kind(
                n.value_type
                    .as_deref()
                    .ok_or_else(|| Error::invalid("unbound signal needs valueType"))?,
            )?
        };
        if let Some(k) = &n.value_type
            && samples::kind(k)? != kind
        {
            return Err(Error::invalid("field and signal types differ"));
        }
        self.signals.insert(
            n.id.clone(),
            Signal {
                id: n.id.clone(),
                name: n.name.clone(),
                quantity: n.quantity.clone().unwrap_or_default(),
                unit: n.unit.clone().unwrap_or_default(),
                kind,
            },
        );
        Ok(n.id.clone())
    }
    pub fn validate_signal(&self, db: &Database, id: &str) -> Result<()> {
        self.validate_during(db, id, &[Window::ALWAYS])
    }
    pub fn validate_during(&self, db: &Database, id: &str, ranges: &[Window]) -> Result<()> {
        let s = self
            .signals
            .get(id)
            .ok_or_else(|| Error::invalid(format!("unregistered signal {id}")))?;
        for b in self.for_signal(id) {
            let overlaps = |w: Window| ranges.iter().any(|v| w.intersect(*v).is_some());
            if !overlaps(b.valid) {
                continue;
            }
            b.source.verify(db)?;
            if b.source.kind != s.kind {
                return Err(Error::invalid("changed signal type"));
            }
            let check = |other: &Binding| -> Result<()> {
                if other.id != b.id
                    && let Some(w) = other.valid.intersect(b.valid)
                    && overlaps(w)
                    && (other.signal_id == id || b.source.overlaps(&other.source))
                {
                    return Err(Error::invalid(format!(
                        "overlapping bindings for {id} ({}) and {} ({}) during {w}, close one by bindingId",
                        b.id, other.signal_id, other.id
                    )));
                }
                Ok(())
            };
            for (i, other) in self.for_signal(id).enumerate() {
                if i % 128 == 0 {
                    worker::check()?
                }
                check(other)?;
            }
            if let Some(channels) = self.channels.get(&Channels::key(&b.source)) {
                for (i, key) in channels.candidates(&b.source).enumerate() {
                    if i % 128 == 0 {
                        worker::check()?
                    }
                    if let Some(other) = self.bindings.get(key) {
                        check(other)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TagInput {
    pub name: String,
    pub value: Option<String>,
    pub mode: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BindInput {
    pub source: String,
    pub source_kind: Option<String>,
    pub source_id: Option<String>,
    pub field: String,
    pub measurement: Option<String>,
    pub device_id: Option<String>,
    #[serde(default)]
    pub tags: Vec<TagInput>,
    pub allow_fanout: Option<bool>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalInput {
    pub id: String,
    pub name: String,
    pub unit: Option<String>,
    pub quantity: Option<String>,
    pub value_type: Option<String>,
    pub binding: Option<BindInput>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemberInput {
    pub properties: Option<String>,
    pub id: String,
    pub name: String,
    pub kind: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EdgeInput {
    pub properties: Option<String>,
    pub id: Option<String>,
    pub from: String,
    pub to: String,
    pub kind: Option<String>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Placement {
    pub properties: Option<String>,
    pub id: String,
    pub parent: String,
    pub signal_id: Option<String>,
    pub new_signal: Option<SignalInput>,
    pub kind: Option<String>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Move {
    pub link_id: String,
    pub new_parent: String,
    pub id: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rename {
    pub id: String,
    pub name: String,
    pub aliases: Option<Vec<String>>,
    pub properties: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rebind {
    pub signal_id: String,
    pub binding_id: Option<String>,
    pub binding: Option<BindInput>,
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Edit {
    pub graph: Option<String>,
    pub graph_id: Option<String>,
    pub definition_id: Option<String>,
    pub create_if_missing: bool,
    pub expected_revision: String,
    pub expected_registry_revision: Option<String>,
    pub mode: Option<Mode>,
    pub root: Option<String>,
    pub description: Option<String>,
    pub aliases: Vec<String>,
    pub edge_kind: Option<String>,
    pub edge_label: Option<String>,
    pub effective_at: Option<String>,
    pub nodes: Vec<MemberInput>,
    pub edges: Vec<EdgeInput>,
    pub measurements: Vec<Placement>,
    pub moves: Vec<Move>,
    pub renames: Vec<Rename>,
    pub unlinks: Vec<String>,
    pub retire: Vec<String>,
    pub signals: Vec<SignalInput>,
    pub rebind: Vec<Rebind>,
    pub rename_signals: Vec<Rename>,
}
fn properties(input: Option<&str>) -> Result<BTreeMap<String, Value>> {
    let Some(raw) = input else {
        return Ok(BTreeMap::new());
    };
    if raw.len() > 16 * 1024 {
        return Err(Error::limit("properties exceed 16 KiB"));
    }
    let doc = Kind::Jsonb.parse(raw)?;
    if !raw.trim_start().starts_with('{') {
        return Err(Error::invalid("properties must be a JSON object"));
    }
    Ok(BTreeMap::from([("properties".into(), doc)]))
}
fn names(aliases: &[String]) -> Result<()> {
    if aliases.len() > 32 {
        return Err(Error::limit("too many aliases"));
    }
    for a in aliases {
        validate_name(a)?;
    }
    Ok(())
}
fn indexed<T>(field: &str, idx: usize, v: Result<T>) -> Result<T> {
    v.map_err(|e| e.context(&format!("{field}[{idx}]")))
}
impl Topology {
    fn insert_node(&mut self, n: Node) -> Result<()> {
        validate_name(&n.id)?;
        validate_name(&n.name)?;
        validate_name(&n.kind)?;
        names(&n.aliases)?;
        if self.nodes.insert(n.id.clone(), n).is_some() {
            return Err(Error::invalid("duplicate node ID"));
        }
        Ok(())
    }
    fn insert_link(&mut self, l: Link) -> Result<()> {
        validate_name(&l.id)?;
        validate_name(&l.kind)?;
        if !self.nodes.contains_key(&l.src) || !self.nodes.contains_key(&l.dst) {
            return Err(Error::invalid("missing link endpoint"));
        }
        if self.links.insert(l.id.clone(), l).is_some() {
            return Err(Error::invalid("duplicate link ID"));
        }
        Ok(())
    }
    fn close(&mut self, id: &str, at: i64) -> Result<Link> {
        let old = self
            .links
            .get_mut(id)
            .ok_or_else(|| Error::invalid(format!("unknown link {id}")))?;
        if at < old.valid.lo || at >= old.valid.hi {
            return Err(Error::invalid("link is not active at effectiveAt"));
        }
        let link = old.clone();
        if old.valid.lo == at {
            self.links.remove(id);
        } else {
            old.valid.hi = at;
        }
        Ok(link)
    }
}

impl Edit {
    fn create(&self, name: &str) -> Result<Definition> {
        validate_name(name)?;
        names(&self.aliases)?;
        let mode = self.mode.clone().unwrap_or(Mode::Tree);
        if mode == Mode::Mapped {
            return Err(Error::invalid(
                "use CREATE PROPERTY GRAPH for existing SQL tables",
            ));
        }
        let kind = self.edge_kind.as_deref().unwrap_or(if mode == Mode::Tree {
            "CONTAINS"
        } else {
            "CONNECTS"
        });
        validate_name(kind)?;
        let label = self.edge_label.as_deref().unwrap_or(match kind {
            "GROUPS" => "classification",
            "CONTAINS" => "placement",
            _ => "connection",
        });
        validate_name(label)?;
        if mode == Mode::Tree && self.root.is_none() {
            return Err(Error::invalid("tree requires a root"));
        }
        Ok(Definition {
            id: new_id(),
            mode,
            projection: Projection::managed(name, label),
            root: self.root.clone(),
            aliases: self.aliases.clone(),
            edge_kind: kind.into(),
            description: self.description.clone().unwrap_or_default(),
            sources: vec![],
        })
    }
    pub fn plan(&self, db: &Database, index: u64, now: i64) -> Result<(Command, J)> {
        let n = self.nodes.len()
            + self.edges.len()
            + self.measurements.len()
            + self.moves.len()
            + self.renames.len()
            + self.unlinks.len()
            + self.retire.len()
            + self.signals.len()
            + self.rebind.len()
            + self.rename_signals.len();
        if n > MAX_ITEMS {
            return Err(Error::limit("at most 2048 items per graph edit"));
        }
        let creating = self.create_if_missing;
        let mut r = Registry::load(db)?;
        let graph = if creating {
            if self.expected_revision != "ABSENT"
                || self.graph_id.is_some()
                || self.definition_id.is_some()
            {
                return Err(Error::invalid(
                    "creation requires graph and expectedRevision ABSENT",
                ));
            }
            let name = self
                .graph
                .as_deref()
                .ok_or_else(|| Error::invalid("missing graph name"))?;
            if db.graphs.contains_key(name) {
                return Err(Error::new("42P07", "property graph already exists"));
            }
            self.create(name)?
        } else {
            if self.graph.is_some()
                || self.mode.is_some()
                || self.edge_kind.is_some()
                || self.edge_label.is_some()
                || self.root.is_some()
                || self.description.is_some()
                || !self.aliases.is_empty()
            {
                return Err(Error::invalid(
                    "a patch cannot replace the graph definition",
                ));
            }
            if n == 0 {
                return Err(Error::invalid("empty graph edit"));
            }
            let g = db.graph(
                self.graph_id
                    .as_deref()
                    .ok_or_else(|| Error::invalid("missing graphId"))?,
            )?;
            if !g.managed() {
                return Err(Error::invalid(
                    "mapped graph requires SQL edits to its source tables",
                ));
            }
            if self.definition_id.as_ref().is_some_and(|id| id != &g.id)
                || self.expected_revision != r.graph_revision(g)?
            {
                return Err(Error::conflict());
            }
            g.clone()
        };
        let shared = r.shared_revision()?;
        if self
            .expected_registry_revision
            .as_ref()
            .is_some_and(|v| *v != shared)
        {
            return Err(Error::conflict());
        }
        if (!self.rebind.is_empty() || !self.rename_signals.is_empty())
            && self.expected_registry_revision.is_none()
        {
            return Err(Error::invalid(
                "shared changes require expectedRegistryRevision",
            ));
        }
        let at = self
            .effective_at
            .as_deref()
            .map(parse_time)
            .transpose()?
            .unwrap_or(now);
        let before = r.records()?;
        let mut g = r.graphs.remove(&graph.id).unwrap_or_default();
        let mut resolved = BTreeMap::<String, String>::new();
        let mut created = vec![];
        let mut affected = BTreeSet::<String>::new();
        for (i, s) in self.signals.iter().enumerate() {
            worker::check()?;
            created.push(indexed("signals", i, r.add_signal(db, s, at))?)
        }
        for (i, m) in self.measurements.iter().enumerate() {
            worker::check()?;
            if let Some(s) = &m.new_signal {
                created.push(indexed("measurements", i, r.add_signal(db, s, at))?)
            }
        }
        for (i, m) in self.nodes.iter().enumerate() {
            let kind = m.kind.as_deref().unwrap_or("GROUP");
            if kind.eq_ignore_ascii_case("SIGNAL") {
                return Err(Error::invalid(format!(
                    "nodes[{i}] use measurements to place a signal"
                )));
            }
            indexed(
                "nodes",
                i,
                g.insert_node(Node {
                    id: m.id.clone(),
                    name: m.name.clone(),
                    kind: kind.into(),
                    aliases: m.aliases.clone(),
                    signal_id: None,
                    valid: indexed(
                        "nodes",
                        i,
                        Window::from(m.valid_from.as_deref(), m.valid_to.as_deref(), at),
                    )?,
                    properties: indexed("nodes", i, properties(m.properties.as_deref()))?,
                }),
            )?;
        }
        for (i, m) in self.measurements.iter().enumerate() {
            worker::check()?;
            let sid = match (&m.new_signal, &m.signal_id) {
                (Some(s), None) => &s.id,
                (None, Some(s)) => s,
                _ => {
                    return Err(Error::invalid(format!(
                        "measurements[{i}] needs either signalId or newSignal"
                    )));
                }
            };
            let signal = r
                .signals
                .get(sid)
                .ok_or_else(|| Error::invalid(format!("measurements[{i}] unknown signal {sid}")))?;
            let valid = indexed(
                "measurements",
                i,
                Window::from(m.valid_from.as_deref(), m.valid_to.as_deref(), at),
            )?;
            let leaf = format!("signal:{sid}");
            if let Some(existing) = g.nodes.get_mut(&leaf) {
                if existing.signal_id.as_ref() != Some(sid) {
                    return Err(Error::invalid("signal node ID collision"));
                }
                existing.valid.lo = existing.valid.lo.min(valid.lo);
            } else {
                g.insert_node(Node {
                    id: leaf.clone(),
                    name: signal.name.clone(),
                    kind: "SIGNAL".into(),
                    signal_id: Some(sid.clone()),
                    aliases: vec![],
                    valid: Window {
                        lo: valid.lo,
                        hi: i64::MAX,
                    },
                    properties: BTreeMap::new(),
                })?;
            }
            indexed(
                "measurements",
                i,
                g.insert_link(Link {
                    id: m.id.clone(),
                    kind: m.kind.clone().unwrap_or_else(|| graph.edge_kind.clone()),
                    src: m.parent.clone(),
                    dst: leaf.clone(),
                    valid,
                    properties: indexed("measurements", i, properties(m.properties.as_deref()))?,
                }),
            )?;
            resolved.insert(m.id.clone(), leaf);
        }
        for (i, e) in self.edges.iter().enumerate() {
            let key = e.id.clone().unwrap_or_else(new_id);
            indexed(
                "edges",
                i,
                g.insert_link(Link {
                    id: key.clone(),
                    kind: e.kind.clone().unwrap_or_else(|| graph.edge_kind.clone()),
                    src: e.from.clone(),
                    dst: e.to.clone(),
                    valid: indexed(
                        "edges",
                        i,
                        Window::from(e.valid_from.as_deref(), e.valid_to.as_deref(), at),
                    )?,
                    properties: indexed("edges", i, properties(e.properties.as_deref()))?,
                }),
            )?;
            resolved.insert(format!("edges[{i}]"), key);
        }
        for (i, v) in self.moves.iter().enumerate() {
            let mut l = indexed("moves", i, g.close(&v.link_id, at))?;
            l.id = v.id.clone().unwrap_or_else(new_id);
            l.src = v.new_parent.clone();
            l.valid.lo = at;
            resolved.insert(v.link_id.clone(), l.id.clone());
            indexed("moves", i, g.insert_link(l))?;
        }
        for (i, v) in self.unlinks.iter().enumerate() {
            indexed("unlinks", i, g.close(v, at))?;
        }
        for m in &self.renames {
            let node = g
                .nodes
                .get_mut(&m.id)
                .ok_or_else(|| Error::invalid("unknown node to rename"))?;
            if node.signal_id.is_some() {
                return Err(Error::invalid("use renameSignals for a shared signal"));
            }
            validate_name(&m.name)?;
            node.name = m.name.clone();
            if let Some(a) = &m.aliases {
                names(a)?;
                node.aliases = a.clone();
            }
            if m.properties.is_some() {
                node.properties = properties(m.properties.as_deref())?;
            }
        }
        for key in &self.retire {
            let node = g
                .nodes
                .get_mut(key)
                .ok_or_else(|| Error::invalid("unknown node to retire"))?;
            if node.valid.hi <= at || node.valid.lo >= at {
                return Err(Error::invalid("invalid retirement time"));
            }
            node.valid.hi = at;
            for l in g
                .links
                .values_mut()
                .filter(|l| l.src == *key || l.dst == *key)
            {
                if l.valid.lo >= at {
                    return Err(Error::invalid("remove scheduled links before retiring"));
                }
                l.valid.hi = l.valid.hi.min(at);
            }
        }
        for (i, m) in self.rebind.iter().enumerate() {
            if !r.signals.contains_key(&m.signal_id) {
                return Err(Error::invalid("unknown signal"));
            }
            if m.binding_id.is_none()
                && r.for_signal(&m.signal_id)
                    .filter(|b| b.valid.lo <= at && at < b.valid.hi)
                    .take(2)
                    .count()
                    > 1
            {
                return Err(Error::invalid(format!(
                    "rebind[{i}] multiple active bindings, choose a bindingId"
                )));
            }
            let prev = r.bindings.values_mut().find(|b| {
                b.signal_id == m.signal_id
                    && m.binding_id.as_ref().is_none_or(|id| b.id == *id)
                    && b.valid.lo <= at
                    && at < b.valid.hi
            });
            if let Some(b) = prev {
                if at == b.valid.lo {
                    let id = b.id.clone();
                    r.bindings.remove(&id);
                } else {
                    b.valid.hi = at
                }
            } else if m.binding_id.is_some() || m.binding.is_none() {
                return Err(Error::invalid("no active binding to close"));
            }
            if let Some(b) = &m.binding {
                indexed("rebind", i, r.bind(db, &m.signal_id, b, at))?;
            }
        }
        for m in &self.rename_signals {
            validate_name(&m.name)?;
            if m.aliases.is_some() || m.properties.is_some() {
                return Err(Error::invalid(
                    "aliases and properties belong to graph nodes",
                ));
            }
            r.signals
                .get_mut(&m.id)
                .ok_or_else(|| Error::invalid("unknown signal"))?
                .name = m.name.clone();
        }
        r.reindex();
        g.validate(&graph)?;
        // A newly added tag can invalidate several historical selectors.
        // Allow the operator to repair those independently. Always validate
        // new bindings, changed signals and new memberships. Historical
        // lookups continue to report stale references for their own windows.
        let repair_only = n == self.rebind.len() && n != 0;
        if !repair_only {
            for node in g.nodes.values() {
                if let Some(s) = &node.signal_id {
                    r.validate_during(
                        db,
                        s,
                        &[Window {
                            lo: at,
                            hi: i64::MAX,
                        }],
                    )?;
                }
            }
        }
        for (i, m) in self.measurements.iter().enumerate() {
            let signal = m
                .signal_id
                .as_ref()
                .or_else(|| m.new_signal.as_ref().map(|n| &n.id))
                .unwrap();
            let valid = Window::from(m.valid_from.as_deref(), m.valid_to.as_deref(), at)?;
            indexed("measurements", i, r.validate_during(db, signal, &[valid]))?;
        }
        let containers = g.nodes.values().filter(|v| v.signal_id.is_none()).count();
        let edges = g.links.len();
        r.graphs.insert(graph.id.clone(), g);
        for id in self
            .rename_signals
            .iter()
            .map(|m| &m.id)
            .chain(self.rebind.iter().map(|v| &v.signal_id))
        {
            r.validate_during(
                db,
                id,
                &[Window {
                    lo: at,
                    hi: i64::MAX,
                }],
            )?;
        }
        // Include mapped projections that reference the same signal IDs.
        // Read their explicit key mapping rather than guessing by node name.
        let changed = self
            .rename_signals
            .iter()
            .map(|m| &m.id)
            .chain(self.rebind.iter().map(|v| &v.signal_id))
            .collect::<BTreeSet<_>>();
        if !changed.is_empty() {
            for d in db
                .graphs
                .values()
                .chain(std::iter::once(&graph).filter(|_| creating))
            {
                let mapped;
                let view = if d.managed() {
                    r.graphs.get(&d.id)
                } else if d
                    .projection
                    .vertex
                    .properties
                    .iter()
                    .any(|p| p == "signal_id")
                {
                    mapped = Topology::mapped(db, d)?;
                    Some(&mapped)
                } else {
                    None
                };
                if view.is_some_and(|t| {
                    t.nodes
                        .values()
                        .any(|n| n.signal_id.as_ref().is_some_and(|id| changed.contains(id)))
                }) {
                    affected.insert(d.name().to_owned());
                }
            }
        }
        r.versions.insert(
            graph.id.clone(),
            if creating { "1".into() } else { new_id() },
        );
        let revision = r.graph_revision(&graph)?;
        let registry_revision = r.shared_revision()?;
        let write = r.diff(before)?;
        let report = json!({"graphId":graph.name(),"definitionId":graph.id,"revision":revision,"registryRevision":registry_revision,
            "created":creating,"ddl":graph.projection.ddl(),"resolvedIds":resolved,"signalIds":created,"affectedGraphs":affected,
            "counts":{"nodes":containers,"links":edges,"placements":self.measurements.len(),"items":n},
            "effectiveAt":timestamp(at),"warnings":[]});
        let saved = serde_json::to_string(&report).map_err(Error::internal)?;
        if saved.len() > 128 << 10 {
            return Err(Error::limit("graph receipt exceeds 128 KiB"));
        }
        let op = Commit {
            name: graph.name().into(),
            id: graph.id.clone(),
            create: creating.then_some(graph),
            drop: false,
            report: Some(saved),
        };
        let mut command = Command::ddl(db, index, Change::Graph(Box::new(op)));
        command.changes.push(write);
        command.check_size()?;
        Ok((command, report))
    }
}
