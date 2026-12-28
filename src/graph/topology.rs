//! An ephemeral topology over one pinned read. Raw SQL walks preserve path
//! multiplicity. Inventory can union equivalent paths, but only where their
//! effective intervals overlap.
use super::*;
use crate::value::{parse_time, timestamp};
use serde_json::{Value as J, json};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Window {
    pub lo: i64,
    pub hi: i64,
}
impl std::fmt::Display for Window {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}, {})",
            timestamp(self.lo),
            self.end().as_deref().unwrap_or("open")
        )
    }
}
impl Window {
    pub const ALWAYS: Self = Self {
        lo: i64::MIN,
        hi: i64::MAX,
    };
    pub fn at(t: i64) -> Result<Self> {
        Self::new(t, t.saturating_add(1))
    }
    pub fn new(lo: i64, hi: i64) -> Result<Self> {
        if hi <= lo {
            return Err(Error::invalid("valid_to must follow valid_from"));
        }
        Ok(Self { lo, hi })
    }
    pub fn from(start: Option<&str>, end: Option<&str>, default: i64) -> Result<Self> {
        Self::new(
            start.map(parse_time).transpose()?.unwrap_or(default),
            end.map(parse_time).transpose()?.unwrap_or(i64::MAX),
        )
    }
    pub fn intersect(self, b: Self) -> Option<Self> {
        let lo = self.lo.max(b.lo);
        let hi = self.hi.min(b.hi);
        (lo < hi).then_some(Self { lo, hi })
    }
    pub fn end(self) -> Option<String> {
        (self.hi != i64::MAX).then(|| timestamp(self.hi))
    }
    pub fn json(self) -> J {
        json!({"validFrom":timestamp(self.lo),"validTo":self.end()})
    }
}
pub fn union(mut v: Vec<Window>) -> Vec<Window> {
    v.sort_unstable();
    let mut out: Vec<Window> = vec![];
    for w in v {
        if let Some(last) = out.last_mut()
            && w.lo <= last.hi
        {
            last.hi = last.hi.max(w.hi)
        } else {
            out.push(w)
        }
    }
    out
}
pub fn intersect(a: &[Window], b: &[Window]) -> Vec<Window> {
    let (mut i, mut j) = (0, 0);
    let mut out = vec![];
    while i < a.len() && j < b.len() {
        if let Some(w) = a[i].intersect(b[j]) {
            out.push(w)
        }
        if a[i].hi <= b[j].hi { i += 1 } else { j += 1 }
    }
    out
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub aliases: Vec<String>,
    pub signal_id: Option<String>,
    pub valid: Window,
    pub properties: BTreeMap<String, Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Link {
    pub id: String,
    pub src: String,
    pub dst: String,
    pub kind: String,
    pub valid: Window,
    pub properties: BTreeMap<String, Value>,
}
fn metadata(properties: &BTreeMap<String, Value>) -> Option<String> {
    if let Some(Value::Jsonb(s) | Value::Json(s)) = properties.get("properties") {
        return Some(s.clone());
    }
    if properties.is_empty() {
        return None;
    }
    let mut fields = serde_json::Map::new();
    for (name, value) in properties {
        fields.insert(name.clone(), value.cell(value.kind().unwrap_or(Kind::Text)));
    }
    Some(J::Object(fields).to_string())
}
impl Node {
    pub fn json(&self) -> J {
        json!({"id":self.id,"name":self.name,"kind":self.kind,"aliases":self.aliases,"signalId":self.signal_id,
            "properties":metadata(&self.properties),
            "validFrom":timestamp(self.valid.lo),"validTo":self.valid.end()})
    }
    pub fn get(&self, prop: &str) -> Value {
        if let Some(v) = self.properties.get(prop) {
            return v.clone();
        }
        match prop {
            "id" => Value::Text(self.id.clone()),
            "kind" => Value::Text(self.kind.clone()),
            "name" => Value::Text(self.name.clone()),
            "signal_id" => self.signal_id.clone().map(Value::Text).unwrap_or_default(),
            "valid_from" => Value::Time(self.valid.lo),
            "valid_to" if self.valid.hi != i64::MAX => Value::Time(self.valid.hi),
            _ => Value::Null,
        }
    }
}
impl Link {
    pub fn json(&self) -> J {
        json!({"id":self.id,"from":self.src,"to":self.dst,"kind":self.kind,
            "properties":metadata(&self.properties),
            "validFrom":timestamp(self.valid.lo),"validTo":self.valid.end()})
    }
    pub fn get(&self, prop: &str) -> Value {
        if let Some(v) = self.properties.get(prop) {
            return v.clone();
        }
        match prop {
            "id" => Value::Text(self.id.clone()),
            "kind" => Value::Text(self.kind.clone()),
            "valid_from" => Value::Time(self.valid.lo),
            "valid_to" if self.valid.hi != i64::MAX => Value::Time(self.valid.hi),
            _ => Value::Null,
        }
    }
}
#[derive(Clone, Debug, Default)]
pub struct Topology {
    pub nodes: BTreeMap<String, Node>,
    pub links: BTreeMap<String, Link>,
    pub issues: Vec<String>,
}
/// Project only the mapped columns (especially when the source has large
/// JSON documents) and resolve column positions once per snapshot.
struct Mapped<'a> {
    rows: Vec<Row>,
    properties: Vec<(&'a str, usize)>,
}
impl<'a> Mapped<'a> {
    fn load(t: &Table, keys: &[&str], e: &'a Element) -> Result<Self> {
        let mut cols = keys
            .iter()
            .map(|k| t.schema.idx(k))
            .collect::<Result<Vec<_>>>()?;
        let mut properties = vec![];
        for name in &e.properties {
            let idx = t.schema.idx(name)?;
            let pos = cols.iter().position(|k| *k == idx).unwrap_or_else(|| {
                cols.push(idx);
                cols.len() - 1
            });
            properties.push((name.as_str(), pos));
        }
        Ok(Self {
            rows: projected_rows(t, &cols)?,
            properties,
        })
    }
    fn props(&self, row: &mut Row) -> BTreeMap<String, Value> {
        self.properties
            .iter()
            .map(|(key, i)| (key.to_string(), std::mem::take(&mut row[*i])))
            .collect()
    }
}
fn text(row: &Row, index: usize) -> Result<String> {
    row[index]
        .text()
        .map(str::to_owned)
        .ok_or_else(|| Error::invalid("missing graph key"))
}
impl Topology {
    pub fn mapped(db: &Database, d: &Definition) -> Result<Self> {
        let p = &d.projection;
        let v = db.table(&p.vertex.table)?;
        let e = db.table(&p.edge.table)?;
        if p.validate(db)? != d.sources {
            return Err(Error::conflict());
        }
        let mut a = Self::default();
        let mut vertex = Mapped::load(v, &[&p.vertex.key], &p.vertex)?;
        for mut row in std::mem::take(&mut vertex.rows) {
            let id = text(&row, 0)?;
            let properties = vertex.props(&mut row);
            let field = |key: &str| properties.get(key).and_then(Value::text).map(str::to_owned);
            let name = field("name").unwrap_or_else(|| id.clone());
            let kind = field("kind").unwrap_or_else(|| p.vertex.label.clone());
            a.nodes.insert(
                id.clone(),
                Node {
                    id,
                    name,
                    kind,
                    aliases: vec![],
                    signal_id: field("signal_id"),
                    valid: Window::ALWAYS,
                    properties,
                },
            );
        }
        let mut edge = Mapped::load(e, &[&p.edge.key, &p.src, &p.dst], &p.edge)?;
        for mut row in std::mem::take(&mut edge.rows) {
            let id = text(&row, 0)?;
            let (src, dst) = (text(&row, 1), text(&row, 2));
            let properties = edge.props(&mut row);
            let kind = properties
                .get("kind")
                .and_then(Value::text)
                .unwrap_or(&p.edge.label)
                .to_owned();
            let valid = match (properties.get("valid_from"), properties.get("valid_to")) {
                (None, None) => Some(Window::ALWAYS),
                (Some(Value::Time(lo)), Some(Value::Time(hi))) => Window::new(*lo, *hi).ok(),
                (Some(Value::Time(lo)), Some(Value::Null)) => Window::new(*lo, i64::MAX).ok(),
                _ => None,
            };
            let (Ok(src), Ok(dst), Some(valid)) = (src, dst, valid) else {
                a.issues.push(format!("invalid link or interval {id}"));
                continue;
            };
            a.links.insert(
                id.clone(),
                Link {
                    id,
                    src,
                    dst,
                    kind,
                    valid,
                    properties,
                },
            );
        }
        Ok(a)
    }
    pub fn effective(&self, l: &Link) -> Option<Window> {
        self.nodes
            .get(&l.src)?
            .valid
            .intersect(l.valid)?
            .intersect(self.nodes.get(&l.dst)?.valid)
    }
    pub fn validate(&self, d: &Definition) -> Result<()> {
        self.validate_during(d, Window::ALWAYS)
    }
    /// Validate only the part of valid time being asked about. An invalid
    /// future merge must not make an earlier valid history unavailable.
    pub fn validate_during(&self, d: &Definition, range: Window) -> Result<()> {
        if let Some(err) = self.issues.first() {
            return Err(Error::invalid(err.clone()));
        }
        if let Some(root) = &d.root
            && !self.nodes.contains_key(root)
        {
            return Err(Error::invalid("unknown root node"));
        }
        let mut events = vec![];
        for l in self.links.values() {
            if l.valid.intersect(range).is_none() {
                continue;
            }
            let w = self.effective(l).ok_or_else(|| {
                Error::invalid(format!(
                    "dangling or inactive link {} ({} -> {}) during {}",
                    l.id, l.src, l.dst, l.valid
                ))
            })?;
            if w.intersect(range).is_none() {
                continue;
            }
            if d.mode == Mode::Tree {
                if self.nodes[&l.src].signal_id.is_some() {
                    return Err(Error::invalid(format!(
                        "a signal must remain a leaf in a tree (link {}) during {w}",
                        l.id
                    )));
                }
                if d.root.as_ref() == Some(&l.dst) || l.src == l.dst {
                    return Err(Error::invalid(format!(
                        "tree cycle or incoming root link {} ({} -> {}) during {w}",
                        l.id, l.src, l.dst
                    )));
                }
                events.push((w.lo, true, &l.dst, &l.src, &l.id, w.hi));
                events.push((w.hi, false, &l.dst, &l.src, &l.id, w.hi));
            }
        }
        // Process closes before opens at the same instant, including a move.
        events.sort_unstable();
        let mut parents = BTreeMap::new();
        let mut work = 0;
        for (t, open, dst, src, id, end) in events {
            if !open {
                parents.remove(dst);
                continue;
            }
            if let Some((parent, other, until)) = parents.insert(dst, (src, id, end)) {
                let overlap = Window {
                    lo: t,
                    hi: end.min(until),
                };
                return Err(Error::invalid(format!(
                    "multiple parents of {dst} during {overlap}: {parent} via {other} and {src} via {id}"
                )));
            }
            let mut at = src;
            let mut hi = end;
            while let Some(&(next, _, until)) = parents.get(at) {
                if at == dst {
                    let overlap = Window { lo: t, hi };
                    return Err(Error::invalid(format!(
                        "cycle at {dst} via {src} (link {id}) during {overlap}"
                    )));
                }
                step(&mut work)?;
                hi = hi.min(until);
                at = next;
            }
        }
        Ok(())
    }
}
pub fn step(work: &mut usize) -> Result<()> {
    if (*work).is_multiple_of(128) {
        worker::check()?;
    }
    *work += 1;
    if *work > MAX_WORK {
        return Err(Error::limit("graph traversal work limit exceeded"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Direction {
    #[default]
    Out,
    In,
    Both,
}
/// Indices borrow nodes and links. No copy of vertex properties per neighbor.
pub struct Index<'a> {
    pub graph: &'a Topology,
    pub out: BTreeMap<&'a str, Vec<&'a Link>>,
    pub incoming: BTreeMap<&'a str, Vec<&'a Link>>,
}
impl<'a> Index<'a> {
    pub fn new(g: &'a Topology) -> Self {
        let mut i = Self {
            graph: g,
            out: BTreeMap::new(),
            incoming: BTreeMap::new(),
        };
        for l in g.links.values() {
            i.out.entry(&l.src).or_default().push(l);
            i.incoming.entry(&l.dst).or_default().push(l);
        }
        i
    }
    pub fn neighbors(&self, id: &str, dir: Direction) -> impl Iterator<Item = (&'a Link, &'a str)> {
        self.out
            .get(id)
            .into_iter()
            .flatten()
            .filter(move |_| dir != Direction::In)
            .map(|&l| (l, l.dst.as_str()))
            .chain(
                self.incoming
                    .get(id)
                    .into_iter()
                    .flatten()
                    .filter(move |l| {
                        dir != Direction::Out && (dir == Direction::In || l.src != l.dst)
                    })
                    .map(|&l| (l, l.src.as_str())),
            )
    }
    /// FIFO order ensures earlier covered intervals always have at least
    /// as much hop budget remaining. Preserve disjoint windows at a node.
    pub fn reach(
        &self,
        root: &str,
        dir: Direction,
        kinds: &[String],
        depth: usize,
        range: Window,
        all: bool,
    ) -> Result<BTreeMap<String, Reached>> {
        if !(1..=MAX_DEPTH).contains(&depth) {
            return Err(Error::invalid("graph depth must be 1..32"));
        }
        let mut seen = BTreeMap::<String, Reached>::new();
        let Some(n) = self.graph.nodes.get(root) else {
            return Ok(seen);
        };
        let Some(w) = n.valid.intersect(range) else {
            return Ok(seen);
        };
        let mut q = VecDeque::from([(n.id.as_str(), w, vec![n.id.clone()])]);
        let mut work = 0;
        let mut bytes = 0;
        while let Some((id, w, path)) = q.pop_front() {
            step(&mut work)?;
            let r = seen.entry(id.to_owned()).or_default();
            if r.windows.iter().any(|a| a.lo <= w.lo && w.hi <= a.hi) {
                continue;
            }
            if path.len() > depth + 1 {
                return Err(Error::limit(
                    "graph has more levels than the configured depth",
                ));
            }
            if r.path.is_empty() {
                r.path = path.clone()
            }
            // The first shortest path is sufficient for browsing. For
            // signal evidence keep a witness only when it added coverage.
            // A later ALL intersection can exclude the initial path.
            if self.graph.nodes[id].signal_id.is_some() {
                r.witnesses.push((w, path.clone()));
            }
            r.windows.push(w);
            r.windows = union(std::mem::take(&mut r.windows));
            if r.windows.len() > 1024 {
                return Err(Error::limit("too many topology intervals"));
            }
            if path.len() > depth && !all {
                continue;
            }
            for (link, to) in self.neighbors(id, dir) {
                step(&mut work)?;
                if !kinds.is_empty() && !kinds.contains(&link.kind) {
                    continue;
                }
                if let Some(t) = self.graph.effective(link).and_then(|v| w.intersect(v)) {
                    let mut next = path.clone();
                    next.push(to.to_owned());
                    bytes += next.iter().map(|s| s.len() + 24).sum::<usize>();
                    if bytes > MAX_BYTES {
                        return Err(Error::limit("graph selection memory limit exceeded"));
                    }
                    q.push_back((to, t, next));
                }
            }
        }
        Ok(seen)
    }
}
#[derive(Default, Debug)]
pub struct Reached {
    pub windows: Vec<Window>,
    pub path: Vec<String>,
    pub witnesses: Vec<(Window, Vec<String>)>,
}

#[cfg(test)]
mod tests {
    use super::*;
    fn vertex(n: usize) -> Node {
        let id = n.to_string();
        Node {
            id: id.clone(),
            name: id,
            kind: "device".into(),
            signal_id: None,
            aliases: vec![],
            valid: Window::ALWAYS,
            properties: BTreeMap::new(),
        }
    }
    fn connect(g: &mut Topology, a: usize, b: usize, lo: i64, hi: i64) {
        let id = g.links.len().to_string();
        let kind = if g.links.len().is_multiple_of(3) {
            "X"
        } else {
            "Y"
        };
        g.links.insert(
            id.clone(),
            Link {
                id,
                src: a.to_string(),
                dst: b.to_string(),
                kind: kind.into(),
                valid: Window { lo, hi },
                properties: BTreeMap::new(),
            },
        );
    }
    #[test]
    fn interval_reach_matches_per_instant_reference() -> Result<()> {
        // A separate reference repeatedly expands a set, using no adjacency
        // index, no visited ranges, and no interval-merging functions.
        let mut seed = 17_u64;
        let mut pick = |limit: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 32) % limit
        };
        for _ in 0..18 {
            let mut g = Topology::default();
            for n in 0..7 {
                let mut v = vertex(n);
                if n > 0 {
                    v.valid = Window {
                        lo: pick(4) as i64,
                        hi: 8 + pick(4) as i64,
                    };
                }
                g.nodes.insert(v.id.clone(), v);
            }
            for _ in 0..21 {
                let lo = pick(10) as i64;
                connect(
                    &mut g,
                    pick(7) as usize,
                    pick(7) as usize,
                    lo,
                    lo + 1 + pick(6) as i64,
                )
            }
            let index = Index::new(&g);
            for dir in [Direction::Out, Direction::In, Direction::Both] {
                for depth in [1, 2, 4, 8] {
                    for kinds in [vec![], vec!["Y".to_string()]] {
                        let actual = index.reach(
                            "0",
                            dir,
                            &kinds,
                            depth,
                            Window { lo: 0, hi: 12 },
                            false,
                        )?;
                        for t in 0..12 {
                            let contains = |v: Window| v.lo <= t && t < v.hi;
                            let mut expected = BTreeSet::from(["0"]);
                            for _ in 0..depth {
                                let mut next = expected.clone();
                                for e in g.links.values() {
                                    if !(contains(e.valid)
                                        && contains(g.nodes[&e.src].valid)
                                        && contains(g.nodes[&e.dst].valid))
                                        || (!kinds.is_empty() && !kinds.contains(&e.kind))
                                    {
                                        continue;
                                    }
                                    if dir != Direction::In && expected.contains(e.src.as_str()) {
                                        next.insert(&e.dst);
                                    }
                                    if dir != Direction::Out && expected.contains(e.dst.as_str()) {
                                        next.insert(&e.src);
                                    }
                                }
                                expected = next;
                            }
                            let at_time = actual
                                .iter()
                                .filter(|(_, r)| r.windows.iter().copied().any(contains))
                                .map(|(id, _)| id.as_str())
                                .collect::<BTreeSet<_>>();
                            assert_eq!(at_time, expected, "time {t}, {dir:?}, {depth} hops");
                        }
                    }
                }
            }
        }
        Ok(())
    }
    #[test]
    fn depth_and_fragment_limits_are_errors() {
        let mut g = Topology::default();
        for n in 0..=34 {
            g.nodes.insert(n.to_string(), vertex(n));
        }
        for i in 0..34 {
            connect(&mut g, i, i + 1, 0, 5000)
        }
        let reach = |g: &Topology, depth, all| {
            Index::new(g).reach("0", Direction::Out, &[], depth, Window::ALWAYS, all)
        };
        assert!(reach(&g, 0, false).is_err());
        assert!(reach(&g, 33, false).is_err());
        assert!(reach(&g, 32, true).is_err());
        assert_eq!(reach(&g, 32, false).unwrap().len(), 33);
        g.links.clear();
        for i in 0..1025 {
            connect(&mut g, 0, 1, 2 * i, 2 * i + 1)
        }
        assert!(
            reach(&g, 1, false)
                .unwrap_err()
                .message
                .contains("intervals")
        );
    }
}
