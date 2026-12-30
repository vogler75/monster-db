//! Ordered secondary indexes of ordinary tables. Only their definition is
//! replicated. Each node builds the content from its rows and keeps it in
//! memory next to the key index.
use crate::{
    error::Result,
    schema::{Schema, encode, sortable},
    value::{Row, Value},
};
use imbl::{OrdMap, OrdSet};
use std::{ops::Bound, sync::Arc};

type Bytes = Arc<[u8]>;
/// Estimated memory of an entry besides its bytes, for both maps.
const ENTRY_BYTES: usize = 120;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Order {
    /// Values in the order of SQL, with NULL last.
    Columns(Vec<usize>),
    /// The key of the referenced row. Rows without a reference are left out.
    Reference(usize),
}
impl Order {
    pub fn columns(&self) -> Option<&[usize]> {
        match self {
            Self::Columns(columns) => Some(columns),
            Self::Reference(_) => None,
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct Secondary {
    pub order: Order,
    /// Encoded values, the primary key and the length of that key.
    set: OrdSet<Bytes>,
    /// The entry of each row. An update would have to read the old row otherwise.
    rows: OrdMap<Bytes, Bytes>,
    bytes: usize,
}
/// Bounds of encoded values, or of primary keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub low: Vec<u8>,
    /// The first key that no longer belongs to the range.
    pub high: Option<Vec<u8>>,
}
impl Span {
    pub fn all() -> Self {
        Self {
            low: vec![],
            high: None,
        }
    }
    /// All keys that start with these bytes.
    pub fn prefix(bytes: Vec<u8>) -> Self {
        Self {
            high: after(&bytes),
            low: bytes,
        }
    }
    pub(crate) fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        (
            Bound::Included(&self.low),
            self.high
                .as_deref()
                .map_or(Bound::Unbounded, Bound::Excluded),
        )
    }
    pub fn is_empty(&self) -> bool {
        self.high.as_ref().is_some_and(|h| *h <= self.low)
    }
}
/// The smallest key after all keys with a prefix.
pub(crate) fn after(prefix: &[u8]) -> Option<Vec<u8>> {
    let end = prefix.iter().rposition(|b| *b != 0xff)?;
    let mut out = prefix[..=end].to_vec();
    out[end] += 1;
    Some(out)
}
fn primary(entry: &[u8]) -> &[u8] {
    let (rest, len) = entry.split_last_chunk::<4>().expect("index entry");
    &rest[rest.len() - u32::from_be_bytes(*len) as usize..]
}

impl Secondary {
    pub fn new(order: Order) -> Self {
        Self {
            order,
            set: OrdSet::new(),
            rows: OrdMap::new(),
            bytes: 0,
        }
    }
    /// The indexes that a schema needs. References always have one, so that
    /// deleting a row does not scan the tables that point to it.
    pub fn wanted(s: &Schema) -> Vec<Order> {
        let mut out: Vec<Order> = vec![];
        let named = s.extras.indexes.iter().map(|i| {
            let columns = i.columns.iter().map(|c| c.column).collect();
            Order::Columns(columns)
        });
        let foreign = s.extras.foreign.iter().map(|f| Order::Reference(f.column));
        for order in named.chain(foreign) {
            if !out.contains(&order) {
                out.push(order);
            }
        }
        out
    }
    fn entry(&self, s: &Schema, key: &[u8], row: &[Value]) -> Result<Option<Bytes>> {
        let mut out = vec![];
        match &self.order {
            Order::Columns(columns) => {
                for &i in columns {
                    sortable(s.columns[i].kind, &row[i], &mut out)?;
                }
            }
            Order::Reference(i) if row[*i] == Value::Null => return Ok(None),
            Order::Reference(i) => encode(&row[*i], &mut out)?,
        }
        out.extend(key);
        out.extend((key.len() as u32).to_be_bytes());
        Ok(Some(out.into()))
    }
    pub fn put(&mut self, s: &Schema, key: &Bytes, row: Option<&Row>) -> Result<()> {
        let entry = match row {
            Some(row) => self.entry(s, key, row)?,
            None => None,
        };
        if self.rows.get(key) == entry.as_ref() {
            return Ok(());
        }
        if let Some(old) = self.rows.remove(key) {
            self.bytes -= old.len() + ENTRY_BYTES;
            self.set.remove(&old);
        }
        if let Some(entry) = entry {
            self.bytes += entry.len() + ENTRY_BYTES;
            self.set.insert(entry.clone());
            self.rows.insert(key.clone(), entry);
        }
        Ok(())
    }
    /// Primary keys in the order of the index.
    pub fn range<'a>(&'a self, span: &'a Span) -> impl DoubleEndedIterator<Item = &'a [u8]> {
        let span = if span.is_empty() { None } else { Some(span) };
        span.into_iter()
            .flat_map(|s| self.set.range::<_, [u8]>(s.bounds()))
            .map(|e| primary(e))
    }
    /// Primary keys in their own order whose entry is in one of the spans.
    pub fn by_primary<'a>(&'a self, spans: &'a [Span]) -> impl Iterator<Item = &'a [u8]> {
        self.rows
            .iter()
            .filter(|(_, entry)| {
                let i = spans.partition_point(|s| s.low[..] <= entry[..]);
                i > 0 && spans[i - 1].high.as_ref().is_none_or(|h| entry[..] < h[..])
            })
            .map(|(key, _)| &key[..])
    }
    /// The encoded values of each entry without the primary key.
    pub fn values(&self) -> impl Iterator<Item = &[u8]> {
        self.set
            .iter()
            .map(|e| &e[..e.len() - 4 - primary(e).len()])
    }
    pub fn memory(&self) -> usize {
        self.bytes
    }
}
