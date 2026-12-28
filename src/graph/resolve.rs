//! Snapshot-bound discovery. The dashboard and MCP share this resolver and
//! the parameterized SQL generator. No sample provider runs during discovery.
use super::{
    edits::{BindInput, Registry},
    topology::{Direction, Index, Window, intersect, union},
    *,
};
use crate::{
    auth::Identity,
    management::pagination,
    value::{parse_time, timestamp},
};
use serde_json::{Value as J, json};
use sha2::{Digest, Sha256};

pub fn graph_info(db: &Database, d: &Definition, r: Option<&Registry>) -> Result<J> {
    let p = &d.projection;
    let describe = |element: &Element| -> Result<J> {
        let fields = element
            .properties
            .iter()
            .map(|name| {
                let k = if d.managed() {
                    match name.as_str() {
                        "valid_from" | "valid_to" => Kind::Time,
                        "properties" => Kind::Jsonb,
                        _ => Kind::Text,
                    }
                } else {
                    let s = &db.table(&element.table)?.schema;
                    s.columns[s.idx(name)?].kind
                };
                Ok(json!({"name":name,"valueType":k.api()}))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(
            json!({"table":element.table,"key":element.key,"label":element.label,"properties":fields}),
        )
    };
    let mut result = json!({"name":d.name(),"id":d.id,"graphId":d.name(),"quotedName":ident(d.name()),"mode":d.mode,
        "edgeKind":d.edge_kind,"edgeLabel":p.edge.label,"vertex":describe(&p.vertex)?,"edge":describe(&p.edge)?,
        "sourceKey":p.src,"destinationKey":p.dst,"managed":d.managed(),"definition":p.ddl(),"maxDepth":MAX_DEPTH,
        "scope":"SQL/PGQ MATCH IS WHERE COLUMNS, directed and undirected bounded walks",
        "dated":p.edge.properties.iter().any(|k|k=="valid_from")});
    if let Some(reg) = r {
        let t = reg.topology(db, d)?;
        let mut warnings = t.issues.clone();
        if let Err(e) = t.validate(d) {
            warnings.push(e.message)
        }
        for id in t
            .nodes
            .values()
            .filter_map(|n| n.signal_id.as_deref())
            .collect::<BTreeSet<_>>()
        {
            if let Err(e) = reg.validate_signal(db, id) {
                warnings.push(e.message);
            }
            if warnings.len() >= 32 {
                warnings.push(
                    "Further issues may exist. Inspect individual signals for details.".into(),
                );
                break;
            }
        }
        result["warnings"] = json!(warnings);
        result["revision"] = json!(reg.graph_revision(d)?);
        result["registryRevision"] = json!(reg.shared_revision()?);
        result["aliases"] = json!(d.aliases);
        result["description"] = json!(d.description);
        result["root"] = json!(d.root);
        result["nodeCount"] = json!(t.nodes.len());
        result["linkCount"] = json!(t.links.len());
    }
    Ok(result)
}
pub fn string<'a>(v: &'a J, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .ok_or_else(|| Error::invalid(format!("expected {k}")))
}
fn lower(s: &str) -> String {
    s.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}
fn matches_node(raw: &str, n: &topology::Node) -> Option<usize> {
    if raw.is_empty() {
        return Some(0);
    }
    let search = lower(raw);
    std::iter::once(&n.name)
        .chain(n.aliases.iter())
        .chain(std::iter::once(&n.id))
        .map(|s| {
            if s.eq_ignore_ascii_case(raw) {
                0
            } else if lower(s) == search {
                1
            } else if !search.is_empty() && lower(s).contains(&search) {
                2
            } else {
                3
            }
        })
        .min()
        .filter(|v| *v < 3)
}
pub fn typed<T: serde::de::DeserializeOwned>(v: &J) -> Result<T> {
    serde_json::from_value(v.clone()).map_err(|e| Error::invalid(e.to_string()))
}
fn instant(v: &J, key: &str) -> Result<Option<i64>> {
    v[key].as_str().map(parse_time).transpose()
}
#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Selector {
    pub graph_id: String,
    pub node_id: String,
    #[serde(default)]
    pub direction: Direction,
    #[serde(default)]
    pub edge_kinds: Vec<String>,
    pub max_depth: Option<usize>,
}
impl Selector {
    pub fn depth(&self) -> usize {
        self.max_depth.unwrap_or(MAX_DEPTH)
    }
    pub fn kinds(&self, d: &Definition) -> Vec<String> {
        if self.edge_kinds.is_empty() && d.managed() {
            vec![d.edge_kind.clone()]
        } else {
            self.edge_kinds.clone()
        }
    }
}
#[derive(Clone, Copy)]
pub struct Time {
    pub membership: Window,
    pub samples: Option<Window>,
    pub frozen: Option<i64>,
}
impl Time {
    fn parse(v: &J, at: i64) -> Result<Self> {
        match (
            instant(v, "start")?,
            instant(v, "end")?,
            instant(v, "asOf")?,
            instant(v, "freezeAt")?,
        ) {
            (None, None, t, None) => Ok(Self {
                membership: Window::at(t.unwrap_or(at))?,
                samples: None,
                frozen: None,
            }),
            (Some(start), Some(end), None, frozen) => {
                let span = Window::new(start, end)?;
                Ok(Self {
                    membership: frozen.map(Window::at).transpose()?.unwrap_or(span),
                    samples: Some(span),
                    frozen,
                })
            }
            _ => Err(Error::invalid(
                "use asOf or start and end, with optional freezeAt for sample queries",
            )),
        }
    }
}

/// Account for intermediate result data before sorting and pagination.
/// A compact topology can otherwise expand to unbounded repeated labels,
/// paths and historical bindings. This budget is independent of page size.
#[derive(Default)]
struct InventoryBudget(usize);
impl InventoryBudget {
    fn add(&mut self, n: usize) -> Result<()> {
        self.0 = self.0.saturating_add(n);
        if self.0 > MAX_BYTES {
            return Err(Error::limit(
                "graph discovery budget exceeded, narrow the selection",
            ));
        }
        Ok(())
    }
    fn value(&mut self, item: &J) -> Result<()> {
        self.add(std::mem::size_of::<J>())?;
        match item {
            J::String(s) => self.add(s.len())?,
            J::Array(a) => {
                for v in a {
                    self.value(v)?
                }
            }
            J::Object(m) => {
                for (k, v) in m {
                    self.add(k.len() + std::mem::size_of::<String>())?;
                    self.value(v)?
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn push(&mut self, out: &mut Vec<J>, item: J) -> Result<()> {
        if out.len().is_multiple_of(128) {
            worker::check()?
        }
        self.value(&item)?;
        out.push(item);
        Ok(())
    }
}

struct Inventory {
    items: Vec<J>,
    extra: J,
}
impl Inventory {
    fn new(items: Vec<J>) -> Self {
        Self {
            items,
            extra: json!({}),
        }
    }
}
struct Witness {
    selector: usize,
    during: Window,
    path: J,
}

/// One representative per selector, chosen after the temporal intersection.
/// ALL witnesses must explain the same instant, even with multiple routes.
fn representatives(witnesses: &[Witness], ranges: &[Window], all: bool) -> Vec<J> {
    let mut used = BTreeSet::new();
    let mut out = vec![];
    for w in witnesses {
        if used.contains(&w.selector) {
            continue;
        }
        let Some(overlap) = ranges.iter().find_map(|r| w.during.intersect(*r)) else {
            continue;
        };
        if all && overlap.lo != ranges[0].lo {
            continue;
        }
        used.insert(w.selector);
        let mut path = w.path.clone();
        path["validFrom"] = json!(timestamp(overlap.lo));
        path["validTo"] = json!(overlap.end());
        out.push(path);
    }
    out
}

struct Traversal {
    combined: BTreeMap<String, Vec<Window>>,
    evidence: BTreeMap<String, Vec<Witness>>,
    patterns: Vec<super::templates::Path>,
    metrics: Vec<String>,
}

fn traverse(
    db: &Database,
    registry: &Registry,
    selectors: &[Selector],
    time: Time,
    all: bool,
    guards: Option<&[(String, bool)]>,
) -> Result<Traversal> {
    let inventory = guards.is_none();
    let mut evidence_budget = InventoryBudget::default();
    let mut combined = BTreeMap::<String, Vec<Window>>::new();
    let mut evidence = BTreeMap::<String, Vec<Witness>>::new();
    let mut patterns = vec![];
    let mut metrics = vec![];
    for (i, s) in selectors.iter().enumerate() {
        let d = db.graph(&s.graph_id)?;
        let t = registry.topology(db, d)?;
        t.validate_during(d, time.membership)?;
        let root = t.nodes.get(&s.node_id);
        if let Some(guards) = guards {
            let (expected, direct) = &guards[i];
            check_stamp(db, d, &t, registry, expected)?;
            if root.is_some_and(|n| n.signal_id.is_some() != *direct) {
                return Err(Error::new(
                    "STALE_SELECTION",
                    "selected node changed, resolve again",
                ));
            }
        }
        if inventory && root.is_none() {
            return Err(Error::invalid("unknown selector node"));
        }
        let kinds = s.kinds(d);
        if kinds.len() > 16 {
            return Err(Error::limit("at most 16 edge kinds"));
        }
        let start = std::time::Instant::now();
        let index = Index::new(&t);
        let built = start.elapsed();
        let mut paths = index.reach(
            &s.node_id,
            s.direction,
            &kinds,
            s.depth(),
            time.membership,
            s.max_depth.is_none(),
        )?;
        if !inventory {
            metrics.push(format!("GraphTraversal: direction={:?}, max_depth={}, vertices={}, edges={}, index_us={}, reached={}, traverse_us={}",s.direction,s.depth(),t.nodes.len(),t.links.len(),built.as_micros(),paths.len(),start.elapsed().saturating_sub(built).as_micros()));
        }
        if root.is_some_and(|n| n.signal_id.is_some()) {
            paths.retain(|key, _| key == &s.node_id)
        }
        let mut local = BTreeMap::<String, Vec<Window>>::new();
        for (key, p) in paths {
            let node = &t.nodes[&key];
            if let Some(signal) = &node.signal_id {
                local.entry(signal.clone()).or_default().extend(p.windows);
                if !inventory {
                    continue;
                }
                for (during, ids) in p.witnesses {
                    let names = ids.iter().map(|k| &t.nodes[k].name).collect::<Vec<_>>();
                    let path = json!({"graphId":s.graph_id,"nodeId":s.node_id,"path":ids,"pathNames":names});
                    evidence_budget.value(&path)?;
                    evidence.entry(signal.clone()).or_default().push(Witness {
                        selector: i,
                        during,
                        path,
                    });
                }
            }
        }
        for w in local.values_mut() {
            *w = union(std::mem::take(w))
        }
        if all && i != 0 {
            combined.retain(|key, w| {
                if let Some(next) = local.get(key) {
                    *w = intersect(w, next);
                    !w.is_empty()
                } else {
                    false
                }
            });
        } else {
            for (k, mut periods) in local {
                let dest = combined.entry(k).or_default();
                dest.append(&mut periods);
                *dest = union(std::mem::take(dest))
            }
        }
        if inventory {
            patterns.push(super::templates::Path::new(
                stamp(db, d, &t, registry)?,
                s,
                d,
                root.is_some_and(|n| n.signal_id.is_some()),
            )?);
        }
    }

    Ok(Traversal {
        combined,
        evidence,
        patterns,
        metrics,
    })
}
pub(crate) fn intervals(
    db: &Database,
    r: &Registry,
    selectors: &[Selector],
    time: Time,
    all: bool,
    guards: &[(String, bool)],
    metrics: &mut Vec<String>,
) -> Result<BTreeMap<String, Vec<Window>>> {
    let mut traversal = traverse(db, r, selectors, time, all, Some(guards))?;
    if let Some(span) = time.samples
        && time.frozen.is_some()
    {
        for periods in traversal.combined.values_mut() {
            *periods = vec![span];
        }
    }
    metrics.extend(traversal.metrics);
    Ok(traversal.combined)
}

struct Read<'a> {
    db: &'a Database,
    registry: Registry,
    at: i64,
}
impl Read<'_> {
    fn nodes(&self, op: &str, a: &J) -> Result<Inventory> {
        let mut budget = InventoryBudget::default();
        let mut ranked = vec![];
        let mut warnings = vec![];
        let graph = a["graphId"].as_str();
        let wanted = a["signalId"].as_str();
        let range = Window::at(instant(a, "asOf")?.unwrap_or(self.at))?;
        // Device identity belongs to an effective binding. A disconnected
        // conflict must never resolve to an arbitrary device during a move.
        let mut devices = BTreeMap::new();
        for b in self.registry.bindings.values() {
            if b.valid.intersect(range).is_some() {
                devices
                    .entry(b.signal_id.as_str())
                    .and_modify(|d| *d = None)
                    .or_insert(b.device_id.as_deref());
            }
        }
        let root = a["nodeId"].as_str();
        let search = a["search"].as_str().unwrap_or("").trim();
        if let Some(k) = graph {
            self.db.graph(k)?;
        }
        let mut edges = vec![];
        let mut work = 0;
        for g in self
            .db
            .graphs
            .values()
            .filter(|g| graph.is_none_or(|name| name == g.name()))
        {
            let mut t = self.registry.topology(self.db, g)?;
            if let Err(e) = t.validate(g) {
                warnings.push(e.message)
            }
            for n in t.nodes.values_mut() {
                if let Some(s) = n
                    .signal_id
                    .as_ref()
                    .and_then(|id| self.registry.signals.get(id))
                {
                    n.name = s.name.clone();
                }
            }
            let index = Index::new(&t);
            let dir = if a["direction"].is_null() {
                Direction::Out
            } else {
                typed(&a["direction"])?
            };
            let paths = g
                .root
                .as_deref()
                .map(|id| index.reach(id, Direction::Out, &[], MAX_DEPTH, range, false))
                .transpose()?
                .unwrap_or_default();
            let neighborhood = if op == "graphNeighborhood" {
                let id = root.ok_or_else(|| Error::invalid("missing nodeId"))?;
                let depth = if a["maxDepth"].is_null() {
                    1
                } else {
                    typed::<usize>(&a["maxDepth"])?
                };
                let kinds: Vec<String> = if a["edgeKinds"].is_null() {
                    vec![]
                } else {
                    typed(&a["edgeKinds"])?
                };
                if kinds.len() > 16 {
                    return Err(Error::limit("at most 16 edge kinds"));
                }
                let reached = index.reach(id, dir, &kinds, depth, range, false)?;
                for e in t.links.values() {
                    if !kinds.is_empty() && !kinds.contains(&e.kind) {
                        continue;
                    }
                    if reached.contains_key(&e.src)
                        && reached.contains_key(&e.dst)
                        && t.effective(e).and_then(|v| v.intersect(range)).is_some()
                    {
                        budget.push(&mut edges, e.json())?;
                    }
                }
                Some(reached)
            } else {
                None
            };
            for n in t.nodes.values() {
                topology::step(&mut work)?;
                if n.valid.intersect(range).is_none()
                    || wanted.is_some_and(|s| n.signal_id.as_deref() != Some(s))
                    || a["kind"]
                        .as_str()
                        .is_some_and(|k| !k.eq_ignore_ascii_case(&n.kind))
                    || neighborhood
                        .as_ref()
                        .is_some_and(|nb| !nb.contains_key(&n.id))
                {
                    continue;
                }
                let device = n
                    .signal_id
                    .as_deref()
                    .and_then(|id| devices.get(id).copied().flatten());
                if a["deviceId"].as_str().is_some_and(|id| device != Some(id)) {
                    continue;
                }
                let Some(rank) = matches_node(search, n) else {
                    continue;
                };
                let mut item = n.json();
                if let Some(s) = n
                    .signal_id
                    .as_ref()
                    .and_then(|id| self.registry.signals.get(id))
                {
                    item["deviceId"] = json!(device);
                    item["unit"] = json!(s.unit);
                }
                item["nodeId"] = json!(n.id);
                item["graphId"] = json!(g.name());
                let path = paths
                    .get(&n.id)
                    .map(|p| p.path.clone())
                    .unwrap_or_else(|| vec![n.id.clone()]);
                item["path"] = json!(path);
                item["pathNames"] =
                    json!(path.iter().map(|k| &t.nodes[k].name).collect::<Vec<_>>());
                // A gateway can receive links from every device in the
                // network. Keep node search bounded even for a single result.
                // graphLinks(direction: IN) provides all link IDs and details.
                let mut refs = vec![];
                let mut parent_count = 0;
                for (e, _) in index.neighbors(&n.id, Direction::In) {
                    topology::step(&mut work)?;
                    if t.effective(e).and_then(|v| v.intersect(range)).is_some() {
                        parent_count += 1;
                        if refs.len() < 16 {
                            refs.push(e.json());
                        }
                    }
                }
                item["parentCount"] = json!(parent_count);

                item["children"] = json!(
                    index
                        .neighbors(&n.id, Direction::Out)
                        .filter(|(l, _)| t.effective(l).and_then(|w| w.intersect(range)).is_some())
                        .count()
                );
                // An unattached signal still belongs to the registry, not to the location.
                if wanted.is_some() && refs.is_empty() && n.signal_id.is_some() {
                    continue;
                }
                item["parents"] = J::Array(refs);
                budget.value(&item)?;
                // Start each neighborhood with the requested node. Children
                // stay near their parent even if IDs sort in another order.
                let rank = neighborhood
                    .as_ref()
                    .and_then(|nb| nb.get(&n.id))
                    .map_or(rank, |p| p.path.len());
                ranked.push((rank, item));
            }
        }
        ranked.sort_by_key(|r| r.0);
        let ambiguous = ranked.get(1).is_some_and(|r| r.0 == ranked[0].0);
        let items = ranked.into_iter().map(|(_, i)| i).collect();
        Ok(Inventory {
            items,
            extra: json!({"warnings":warnings,"edges":edges,"ambiguous":ambiguous,"asOf":timestamp(range.lo)}),
        })
    }

    /// Page relationship periods independently from vertices. A single
    /// gateway can have thousands of past links, including several to the
    /// same node. History must not expand eagerly on every tree lookup.
    fn links(&self, a: &J) -> Result<Inventory> {
        let d = self.db.graph(string(a, "graphId")?)?;
        let root = string(a, "nodeId")?;
        let t = self.registry.topology(self.db, d)?;
        if !t.nodes.contains_key(root) {
            return Err(Error::invalid("unknown graph node"));
        }
        let at = Window::at(instant(a, "asOf")?.unwrap_or(self.at))?;
        let direction = if a["direction"].is_null() {
            Direction::Both
        } else {
            typed(&a["direction"])?
        };
        let history = a["history"].as_bool().unwrap_or(false);
        let mut budget = InventoryBudget::default();
        let mut work = 0;
        let mut items = vec![];
        let index = Index::new(&t);
        let mut links = vec![];
        for (link, other) in index.neighbors(root, direction) {
            topology::step(&mut work)?;
            let Some(period) = t.effective(link) else {
                continue;
            };
            let active = period.intersect(at).is_some();
            if history || active {
                links.push((period, link, other, active))
            }
        }
        links.sort_unstable_by_key(|(period, link, _, _)| (std::cmp::Reverse(period.lo), &link.id));
        for (_, link, other, active) in links {
            topology::step(&mut work)?;
            let node = &t.nodes[other];
            let name = node
                .signal_id
                .as_ref()
                .and_then(|s| self.registry.signals.get(s))
                .map_or(&node.name, |s| &s.name);
            let mut item = link.json();
            item["neighborName"] = json!(name);
            item["active"] = json!(active);
            budget.push(&mut items, item)?;
        }
        Ok(Inventory {
            items,
            extra: json!({"asOf":timestamp(at.lo)}),
        })
    }

    fn sources(&self, a: &J) -> Result<Inventory> {
        let query = a["search"].as_str().unwrap_or_default().to_lowercase();
        let matches = |v: &J| query.is_empty() || v.to_string().to_lowercase().contains(&query);
        let mut budget = InventoryBudget::default();
        let mut out = vec![];
        if a["registered"] == true {
            for s in self.registry.signals.values() {
                worker::check()?;
                if a["signalId"].as_str().is_some_and(|k| k != s.id) {
                    continue;
                }
                if let Some(name) = a["source"].as_str()
                    && !self.registry.for_signal(&s.id).any(|b| {
                        b.source.name == name
                            || self.db.views.get(&b.source.name).is_some_and(|v| {
                                v.table == name || v.join.as_ref().is_some_and(|j| j.table == name)
                            })
                    })
                {
                    continue;
                }
                let bindings = self
                    .registry
                    .for_signal(&s.id)
                    .map(binding)
                    .collect::<Vec<_>>();
                let v = json!({"id":s.id,"name":s.name,"sourceKind":"SIGNAL","unit":s.unit,"quantity":s.quantity,"valueType":s.kind.api(),"bindings":bindings});
                if matches(&v) {
                    budget.push(&mut out, v)?
                }
            }
        } else {
            // A paged picker may cover every published measurement. Index
            // aliases and physical bindings once, rather than rescanning
            // them for each entry in a table-per-sensor catalog.
            use crate::influx::names::Target;
            let mut owners = BTreeMap::<_, BTreeSet<_>>::new();
            for binding in self.registry.bindings.values() {
                owners
                    .entry(&binding.source.physical)
                    .or_default()
                    .insert(&binding.signal_id);
            }
            let mut global = BTreeSet::new();
            let mut aliases = BTreeMap::<_, BTreeSet<_>>::new();
            for alias in self.db.influx.values() {
                match &alias.target {
                    Target::Database => {
                        global.insert(&alias.name);
                    }
                    Target::Table(table) => {
                        aliases.entry(table).or_default().insert(&alias.name);
                    }
                    Target::Query(_) => {}
                }
            }
            for (name, query) in self.db.views.keys().map(|k| (k, false)).chain(
                self.db
                    .influx
                    .values()
                    .filter(|v| matches!(v.target, crate::influx::names::Target::Query(_)))
                    .map(|v| (&v.name, true)),
            ) {
                worker::check()?;
                let source = samples::Source::resolve(self.db, name, query)?;
                let mut v = source.describe();
                v["influxNames"] = if source.query {
                    json!([name])
                } else if let Some(extra) = aliases.get(name) {
                    json!(global.union(extra).collect::<Vec<_>>())
                } else {
                    json!(global)
                };
                if let Err(e) = source.check_independent(self.db) {
                    v["advisory"] = json!(e.message);
                } else if source.query {
                    v["advisory"] = json!(
                        "Read-only Influx query. Cost depends on its underlying SQL and filters."
                    )
                } else if self.db.views[name].join.is_some() {
                    v["advisory"] = json!(
                        "Lookup tags use current values. Use dated links for historical membership."
                    )
                }
                v["signals"] = owners
                    .get(&source.physical)
                    .map(|ids| json!(ids))
                    .unwrap_or_else(|| json!([]));
                if matches(&v) {
                    budget.push(&mut out, v)?
                }
            }
        }
        Ok(Inventory::new(out))
    }

    fn select(&self, a: &J) -> Result<Inventory> {
        let selectors: Vec<Selector> = typed(&a["selectors"])?;
        if selectors.is_empty() || selectors.len() > 16 {
            return Err(Error::invalid("provide 1..16 selectors"));
        }
        let all = match a["combine"].as_str().unwrap_or("ANY") {
            "ALL" => true,
            "ANY" => false,
            _ => return Err(Error::invalid("unknown combination")),
        };
        let devices = match a["resultKind"].as_str().unwrap_or("SIGNAL") {
            "DEVICE" => true,
            "SIGNAL" => false,
            _ => return Err(Error::invalid("expected SIGNAL or DEVICE")),
        };
        let time = Time::parse(a, self.at)?;
        let Traversal {
            combined,
            mut evidence,
            patterns,
            ..
        } = traverse(self.db, &self.registry, &selectors, time, all, None)?;
        let mut items = vec![];
        let mut budget = InventoryBudget::default();
        let mut by_device = BTreeMap::<String, Vec<J>>::new();
        let mut unmapped = vec![];
        let mut types = BTreeSet::new();
        let mut warnings = vec![];
        let mut invalid = false;
        let signal_count = combined.len();
        for (id, mut w) in combined {
            worker::check()?;
            let Some(s) = self.registry.signals.get(&id) else {
                return Err(Error::invalid(format!("no registered signal {id}")));
            };
            let witnesses = evidence.remove(&id).unwrap_or_default();
            let paths = representatives(&witnesses, &w, all);
            if let Some(span) = time.samples
                && time.frozen.is_some()
            {
                w = vec![span];
            }
            let issue = self.registry.validate_during(self.db, &id, &w).err();
            if let Some(e) = &issue {
                warnings.push(e.message.clone());
                invalid = true;
            }
            let mut bound = vec![];
            let mut owners = BTreeMap::<String, Vec<Window>>::new();
            for b in self.registry.for_signal(&id) {
                if bound.len().is_multiple_of(128) {
                    worker::check()?
                }
                let periods = intersect(&w, &[b.valid]);
                if periods.is_empty() {
                    continue;
                }
                let mut v = binding(b);
                v["effective"] = json!(periods.iter().map(|w| w.json()).collect::<Vec<_>>());
                if let Some(d) = &b.device_id {
                    owners.entry(d.clone()).or_default().extend(periods);
                }
                bound.push(v);
            }
            if owners.is_empty() {
                unmapped.push(id.clone())
            }
            if !bound.is_empty()
                && a["unit"].as_str().is_none_or(|u| s.unit == u)
                && a["signalIds"]
                    .as_array()
                    .is_none_or(|v| v.is_empty() || v.iter().any(|id| id == &s.id))
            {
                types.insert(samples::relation(s.kind));
            }
            let status = if issue.is_some() {
                "INVALID"
            } else if bound.is_empty() {
                "UNBOUND"
            } else {
                "BOUND"
            };
            if !devices {
                let item = json!({"id":s.id,"signalId":s.id,"name":s.name,"unit":s.unit,"quantity":s.quantity,"valueType":s.kind.api(),
                    "sampleRelation":samples::relation(s.kind),
                    "deviceIds":owners.keys().collect::<Vec<_>>(),"status":status,"bindings":bound,"paths":paths,
                    "intervals":w.iter().map(|v|v.json()).collect::<Vec<_>>()});
                budget.push(&mut items, item)?;
            }
            for (device, periods) in owners {
                let target = by_device.entry(device.clone()).or_default();
                if devices {
                    let covered = union(periods);
                    let links = bound
                        .iter()
                        .filter(|b| b["deviceId"] == device)
                        .collect::<Vec<_>>();
                    let proofs = if time.frozen.is_some() {
                        paths.clone()
                    } else {
                        representatives(&witnesses, &covered, all)
                    };
                    let channel = json!({"id":s.id,"name":s.name,"unit":s.unit,"quantity":s.quantity,"valueType":s.kind.api(),
                        "sampleRelation":samples::relation(s.kind),
                        "status":status,"bindings":links,"paths":proofs,"intervals":covered.iter().map(|w|w.json()).collect::<Vec<_>>()});
                    budget.push(target, channel)?;
                }
            }
        }
        let device_count = by_device.len();
        if devices {
            items = by_device
                .into_iter()
                .map(|(id, signals)| json!({"id":id,"deviceId":id,"name":id,"signals":signals}))
                .collect()
        }
        let mut templates = vec![];
        if !invalid {
            templates.push(super::templates::build(
                &patterns, all, devices, time, None, a,
            )?);
            if time.samples.is_some() {
                for name in types {
                    templates.push(super::templates::build(
                        &patterns,
                        all,
                        false,
                        time,
                        Some(&name),
                        a,
                    )?);
                }
            }
        }
        Ok(Inventory {
            items,
            extra: json!({"templates":templates,"selectors":selectors,"combine":if all{"ALL"}else{"ANY"},
            "signalCount":signal_count,"deviceCount":device_count,"unmappedCount":unmapped.len(),"unmappedSignalIds":unmapped,
            "warnings":warnings,"asOf":time.samples.is_none().then(||timestamp(time.membership.lo)),
            "start":time.samples.map(|w|timestamp(w.lo)),"end":time.samples.map(Window::end),"freezeAt":time.frozen.map(timestamp)}),
        })
    }
}
fn binding(b: &edits::Binding) -> J {
    let mut v = b.source.describe();
    v["id"] = json!(b.id);
    v["deviceId"] = json!(b.device_id);
    v["validFrom"] = json!(timestamp(b.valid.lo));
    v["validTo"] = json!(b.valid.end());
    v
}

/// Keep rendered SQL valid when transported outside of the original session.
/// A SQL template may be replayed on another writer. The same local MVCC
/// position can describe different rows there, and identical projections
/// can have different positions after a merge, checkpoint or restore.
/// Hash the ordered logical projection and just the signals it references.
/// Nothing here reads samples or consults a process-local index.
fn stamp(db: &Database, d: &Definition, t: &topology::Topology, r: &Registry) -> Result<String> {
    let mut h = Sha256::new();
    let mut buffer = Vec::new();
    // Stream one record at a time to avoid materializing a second topology.
    fn push(hash: &mut Sha256, scratch: &mut Vec<u8>, value: impl Serialize) -> Result<()> {
        worker::check()?;
        scratch.clear();
        rmp_serde::encode::write(scratch, &value).map_err(Error::internal)?;
        hash.update(&*scratch);
        Ok(())
    }
    push(&mut h, &mut buffer, (&db.name, db.revision, d))?;
    let mut signals = BTreeSet::new();
    for n in t.nodes.values() {
        push(&mut h, &mut buffer, ("n", n))?;
        if let Some(id) = &n.signal_id {
            signals.insert(id);
        }
    }
    for e in t.links.values() {
        push(&mut h, &mut buffer, ("e", e))?;
    }
    for id in signals {
        push(&mut h, &mut buffer, ("s", id, r.signals.get(id)))?;
        for b in r.for_signal(id) {
            push(&mut h, &mut buffer, ("b", b))?;
        }
    }
    Ok(format!(
        "__mdb_at_{}",
        crate::storage::hex(&h.finalize()[..16])
    ))
}

pub(super) fn check_stamp(
    db: &Database,
    d: &Definition,
    t: &topology::Topology,
    r: &Registry,
    expected: &str,
) -> Result<()> {
    if expected != stamp(db, d, t, r)? {
        return Err(Error::new(
            "STALE_SELECTION",
            "topology or binding revision changed, resolve the graph selection again",
        ));
    }
    Ok(())
}
pub fn revision(db: &Database) -> Result<String> {
    // Cursor versions depend only on objects used for discovery. Appending a
    // sample to a high-rate source must not invalidate an inventory page.
    let mut stamp = Sha256::new();
    stamp.update(db.name.as_bytes());
    stamp.update(db.revision.to_be_bytes());
    stamp.update(db.loaded_at_index.to_be_bytes());
    for d in db.graphs.values() {
        stamp.update(d.id.as_bytes());
        if !d.managed() {
            for name in [&d.projection.vertex.table, &d.projection.edge.table] {
                stamp.update(db.table(name)?.last_write.to_be_bytes());
            }
        }
    }
    if let Some(t) = db.tables.get(REGISTRY) {
        stamp.update(t.last_write.to_be_bytes())
    }
    Ok(crate::storage::hex(&stamp.finalize()))
}

pub fn read(db: &Database, id: &Identity, op: &str, a: &J, secret: Option<&[u8]>) -> Result<J> {
    let mut filter = a.clone();
    let map = filter
        .as_object_mut()
        .ok_or_else(|| Error::invalid("expected graph arguments"))?;
    let size = map
        .remove("first")
        .or_else(|| map.remove("pageSize"))
        .unwrap_or_default();
    let cursor = map
        .remove("after")
        .or_else(|| map.remove("cursor"))
        .unwrap_or_default();
    let (at, after) = if let Some(token) = cursor.as_str() {
        let stale = || Error::new("STALE_CURSOR", "invalid graph cursor");
        let (prefix, page) = token.split_once(':').ok_or_else(stale)?;
        (prefix.parse::<i64>().map_err(|_| stale())?, json!(page))
    } else {
        (crate::value::now(), J::Null)
    };
    let registry = if matches!(op, "graphDefinitions" | "graphDefinition") {
        None
    } else {
        Some(Registry::load(db)?)
    };
    if op == "graph" || op == "graphDefinition" {
        return graph_info(
            db,
            db.graph(string(a, "graphId")?)?,
            if op == "graph" {
                registry.as_ref()
            } else {
                None
            },
        );
    }
    let service = Read {
        db,
        registry: registry.unwrap_or_default(),
        at,
    };
    let Inventory { items, mut extra } = match op {
        "graphs" | "graphDefinitions" => {
            let mut budget = InventoryBudget::default();
            let mut out = vec![];
            for d in db.graphs.values() {
                budget.push(
                    &mut out,
                    graph_info(db, d, (op == "graphs").then_some(&service.registry))?,
                )?;
            }
            Inventory::new(out)
        }
        "graphNodes" | "graphNeighborhood" | "signalMemberships" => service.nodes(op, a)?,
        "graphSources" => service.sources(a)?,
        "graphLinks" => service.links(a)?,
        "previewSignalBinding" => {
            let input: BindInput = typed(&a["binding"])?;
            let source = samples::SourceRef::bind(db, &input)?;
            let mut j = source.describe();
            let valid = Window::from(input.valid_from.as_deref(), input.valid_to.as_deref(), at)?;
            j["preview"] = source.preview(db, valid.lo)?;
            j["overlaps"] = json!(
                service
                    .registry
                    .bindings
                    .values()
                    .filter(|b| b.valid.intersect(valid).is_some() && b.source.overlaps(&source))
                    .map(|b| &b.signal_id)
                    .collect::<BTreeSet<_>>()
            );
            j["aggregations"] = if source.kind.numeric() {
                json!(["RAW", "COUNT", "AVG", "MIN", "MAX", "SUM", "LATEST"])
            } else {
                json!(["RAW", "COUNT", "LATEST"])
            };
            j["seriesCount"] = J::Null;
            j["deviceId"] = json!(input.device_id);
            j["validFrom"] = json!(timestamp(valid.lo));
            j["validTo"] = json!(valid.end());
            return Ok(j);
        }
        "resolveGraphMeasurements" => service.select(a)?,
        _ => return Err(Error::invalid("unknown graph read")),
    };
    let rev = revision(db)?;
    let scope = format!("graph/{op}/{rev}/{at}/{filter}");
    let (range, mut info) = pagination::page(
        id,
        &scope,
        items.len(),
        &json!({"first":size,"after":after}),
        secret,
    )?;
    if let Some(k) = info["endCursor"].as_str() {
        info["endCursor"] = json!(format!("{at}:{k}"))
    }
    extra["nextCursor"] = if info["hasNextPage"] == true {
        info["endCursor"].clone()
    } else {
        J::Null
    };
    extra["totalCount"] = json!(items.len());
    extra["revision"] = json!(rev);
    extra["observedAt"] = json!(timestamp(at));
    extra["pageInfo"] = info;
    extra["items"] = json!(&items[range.clone()]);
    if let Some(edges) = extra["edges"].as_array().filter(|e| !e.is_empty()) {
        let page_range = range;
        // Associate an edge with the page of its later endpoint. This
        // avoids repeating every outgoing edge on a high-degree root's page.
        let positions = items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| Some((item["nodeId"].as_str()?, i)))
            .collect::<BTreeMap<_, _>>();
        let selected = edges
            .iter()
            .filter(|e| {
                let from = positions.get(e["from"].as_str().unwrap_or_default());
                let to = positions.get(e["to"].as_str().unwrap_or_default());
                from.max(to).is_some_and(|p| page_range.contains(p))
            })
            .collect::<Vec<_>>();
        if selected.len() > 2048 {
            return Err(Error::limit(
                "narrow this neighborhood to return at most 2048 links",
            ));
        }
        extra["edges"] = json!(selected);
    }
    if serde_json::to_vec(&extra).map_err(Error::internal)?.len() > 4 * 1024 * 1024 {
        return Err(Error::limit("graph page too large, reduce page size"));
    }
    Ok(extra)
}
