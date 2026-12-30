//! Choose key ranges of the primary key or a secondary index from simple
//! conditions, so that a statement reads only the rows it needs.
use crate::{
    error::Result,
    schema::{Schema, encode, sortable},
    secondary::{Order, Span, after},
    value::{Kind, Value},
};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
thread_local! {
    /// Compare results: 0 scans, 1 plans with an index, 2 uses the short path.
    pub static LEVEL: std::cell::Cell<u8> = const { std::cell::Cell::new(2) };
}
/// Conditions that all rows of the result meet. The caller still tests the
/// complete predicate, so leaving one out is always correct.
#[derive(Clone, Debug, Default)]
pub(crate) struct Bounds {
    equal: BTreeMap<usize, Value>,
    /// The value is one of these.
    sets: BTreeMap<usize, Vec<Value>>,
    /// A limit and whether it belongs to the range.
    low: BTreeMap<usize, (Value, bool)>,
    high: BTreeMap<usize, (Value, bool)>,
}
/// Ranges of one index in ascending order, without overlaps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Access {
    /// The position in `Table::indexes`, or none for the primary key.
    pub index: Option<usize>,
    pub spans: Vec<Span>,
    /// Leading columns with one fixed value.
    pub fixed: usize,
}
/// More ranges than this are not better than a scan.
const MAX_SPANS: usize = 10_000;

impl Bounds {
    pub fn is_empty(&self) -> bool {
        self.equal.is_empty() && self.sets.is_empty() && self.low.is_empty() && self.high.is_empty()
    }
    pub fn equal(&mut self, column: usize, v: Value) {
        self.equal.insert(column, v);
    }
    pub fn one_of(&mut self, column: usize, values: Vec<Value>) {
        self.sets.insert(column, values);
    }
    // One limit per side is enough. A second one stays in the predicate.
    pub fn above(&mut self, column: usize, v: Value, inclusive: bool) {
        self.low.entry(column).or_insert((v, inclusive));
    }
    pub fn below(&mut self, column: usize, v: Value, inclusive: bool) {
        self.high.entry(column).or_insert((v, inclusive));
    }
    /// The narrowest path, by the number of columns that it can use.
    pub fn choose(&self, s: &Schema, orders: &[Order]) -> Option<Access> {
        #[cfg(test)]
        if LEVEL.get() == 0 {
            return None;
        }
        if s.series || self.is_empty() {
            return None;
        }
        let mut best: Option<(usize, Access)> = None;
        let primary = std::iter::once((None, Order::Columns(s.primary.clone())));
        let others = orders.iter().enumerate().map(|(i, o)| (Some(i), o.clone()));
        for (index, order) in primary.chain(others) {
            let Ok(Some((score, spans, fixed))) = self.spans(s, index.is_none(), &order) else {
                continue;
            };
            if best.as_ref().is_none_or(|(known, _)| score > *known) {
                best = Some((
                    score,
                    Access {
                        index,
                        spans,
                        fixed,
                    },
                ));
            }
        }
        best.map(|(_, a)| a)
    }
    fn spans(
        &self,
        s: &Schema,
        primary: bool,
        order: &Order,
    ) -> Result<Option<(usize, Vec<Span>, usize)>> {
        let (columns, keyed) = match order {
            Order::Columns(columns) => (columns.as_slice(), primary),
            Order::Reference(column) => (std::slice::from_ref(column), true),
        };
        let part = |i: usize, v: &Value, prefix: &[u8]| -> Result<Vec<u8>> {
            let mut out = prefix.to_vec();
            if keyed {
                encode(v, &mut out)?
            } else {
                sortable(s.columns[i].kind, v, &mut out)?
            }
            Ok(out)
        };
        let mut prefixes = BTreeSet::from([vec![]]);
        let mut score = 0;
        let mut fixed = 0;
        for &i in columns {
            if let Some(v) = self.equal.get(&i) {
                prefixes = prefixes
                    .iter()
                    .map(|p| part(i, v, p))
                    .collect::<Result<_>>()?;
                fixed += usize::from(prefixes.len() == 1);
                score += 2;
                continue;
            }
            if let Some(values) = self.sets.get(&i)
                && values.len().saturating_mul(prefixes.len()) <= MAX_SPANS
            {
                prefixes = prefixes
                    .iter()
                    .flat_map(|p| values.iter().map(move |v| (p, v)))
                    .map(|(p, v)| part(i, v, p))
                    .collect::<Result<_>>()?;
                score += 2;
                continue;
            }
            let (low, high) = (self.low.get(&i), self.high.get(&i));
            // Keys store a decimal as text, which is not in numeric order.
            if low.is_none() && high.is_none()
                || keyed && matches!(s.columns[i].kind, Kind::Decimal(..))
            {
                break;
            }
            let spans = prefixes
                .iter()
                .map(|p| {
                    let low = match low {
                        None => p.clone(),
                        Some((v, true)) => part(i, v, p)?,
                        Some((v, false)) => after(&part(i, v, p)?).unwrap_or_default(),
                    };
                    let high = match high {
                        // NULL sorts last and meets no comparison.
                        None if !keyed => Some([p.as_slice(), &[2]].concat()),
                        None => after(p),
                        Some((v, true)) => after(&part(i, v, p)?),
                        Some((v, false)) => Some(part(i, v, p)?),
                    };
                    Ok(Span { low, high })
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(Some((score + 1, spans, fixed)));
        }
        Ok((score > 0).then(|| {
            (
                score,
                prefixes.into_iter().map(Span::prefix).collect(),
                fixed,
            )
        }))
    }
}
