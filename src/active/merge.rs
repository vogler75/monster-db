//! Observations are sets of supplied typed cells, never replacement rows.
//! The newest value of a cell wins, see `SqlHistory`.
use super::{Journal, rows::Incoming};
use crate::{
    engine::{Change, MAX_COMMAND},
    error::{Error, Result},
    schema::{Key, Role, Schema},
    table::{Prior, Table},
    value::{Row, Value},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observations {
    pub table: String,
    id: String,
    revision: u64,
    points: Vec<Point>,
}
impl Observations {
    pub fn size(&self) -> (usize, usize) {
        (
            self.points.len(),
            self.points
                .iter()
                .map(|p| p.row.iter().map(Value::bytes).sum::<usize>() + p.fields.len() * 8 + 32)
                .sum(),
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Point {
    row: Row,
    fields: Vec<usize>,
}
pub fn eligible(s: &Schema) -> Result<()> {
    if !s.series {
        return Err(Error::invalid("observation requires a time-series table"));
    }
    Ok(())
}

/// Called before normal ingestion would inherit omitted values from the local snapshot.
pub fn observations(s: &Schema, batch: Vec<Vec<(usize, Value)>>) -> Result<Change> {
    eligible(s)?;
    let mut points = BTreeMap::<Key, Point>::new();
    let mut size = 0;
    for values in batch {
        let mut row = vec![Value::Null; s.columns.len()];
        let mut fields = Vec::new();
        for (i, value) in values {
            // Both signs of floating zero compare equal in SQL. Store the
            // same bit pattern, regardless of which endpoint received it first.
            let value = if value == Value::Float(0.) {
                Value::Float(0.)
            } else {
                value
            };
            let c = &s.columns[i];
            if c.generated.is_some() {
                return Err(Error::new("428C9", "cannot supply a generated value"));
            }
            if c.role == Role::Tag && value == Value::Null {
                return Err(Error::invalid(
                    "omit absent tags instead of explicitly supplying NULL",
                ));
            }
            if c.role == Role::Field {
                fields.push(i);
            }
            c.check(&value)?;
            row[i] = value;
        }
        if fields.is_empty() {
            return Err(Error::invalid("point needs at least one field"));
        }
        let key = s.key(&row)?;
        fields.sort_unstable();
        fields.dedup();
        size += key.bytes.len() + row.iter().map(Value::bytes).sum::<usize>();
        if size > MAX_COMMAND {
            return Err(Error::limit("observation batch too large"));
        }
        if let Some(old) = points.get_mut(&key) {
            for i in fields {
                // The last assignment within one batch wins.
                if !old.fields.contains(&i) {
                    old.fields.push(i);
                }
                old.row[i] = std::mem::take(&mut row[i]);
            }
            old.fields.sort_unstable();
        } else {
            points.insert(key, Point { row, fields });
        }
    }
    Ok(Change::Observe(Observations {
        table: s.name.clone(),
        id: s.id.clone(),
        revision: s.revision,
        points: points.into_values().collect(),
    }))
}

struct MergeRange<'a> {
    database: &'a str,
    previous: Option<Key>,
    days: std::collections::BTreeSet<i64>,
}

impl Journal {
    pub(super) fn merge(
        &mut self,
        database: &str,
        t: &mut Table,
        obs: &Observations,
        incoming: &mut Incoming,
        index: u64,
    ) -> Result<u64> {
        let s = &t.schema;
        eligible(s)?;
        if s.id != obs.id || s.revision != obs.revision {
            return Err(Error::conflict());
        }
        // The size limit applies to the submitted patch. A peer can already
        // hold complementary fields much larger than the entire patch. Resolve
        // a bounded projection at a time inside State::apply's private clone.
        let batch = t.batch_size(&t.columns());
        let mut range = MergeRange {
            database,
            previous: None,
            days: Default::default(),
        };
        for chunk in obs.points.chunks(batch) {
            self.merge_chunk(t, chunk, incoming, index, &mut range)?;
        }
        for day in range.days {
            self.meta
                .touched
                .insert((database.to_owned(), obs.table.clone(), day));
        }
        Ok(obs.points.len() as u64)
    }

    fn merge_chunk(
        &mut self,
        t: &mut Table,
        points: &[Point],
        incoming: &mut Incoming,
        index: u64,
        range: &mut MergeRange<'_>,
    ) -> Result<()> {
        let s = t.schema.clone();
        let mut keys = Vec::new();
        let mut all = Vec::with_capacity(points.len());
        for point in points {
            if point.row.len() != s.columns.len() || point.fields.is_empty() {
                return Err(Error::invalid("incomplete active-active observation"));
            }
            all.push(s.key(&point.row)?);
        }
        let prior = t.prior(&all)?;
        for key in all {
            if t.sealed(&key) {
                return Err(Error::unsupported("overlapping write to sealed history"));
            }
            if range.previous.as_ref().is_some_and(|k| k >= &key)
                || t.version_with(&prior, &key) == index
            {
                return Err(Error::invalid("unsorted or duplicate observation"));
            }
            range.previous = Some(key.clone());
            range.days.insert(key.partition);
            if t.exists_with(&prior, &key) {
                keys.push(key);
            }
        }
        let mut existing = BTreeMap::new();
        t.project_keys(&keys, &t.columns(), |key, row| {
            existing.insert(key.clone(), row);
            Ok(())
        })?;
        for point in points {
            self.keep_newest(
                (t, &prior),
                &s,
                point,
                &mut existing,
                incoming,
                index,
                range.database,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn keep_newest(
        &mut self,
        (t, prior): (&mut Table, &Prior),
        s: &Schema,
        point: &Point,
        existing: &mut BTreeMap<Key, Row>,
        incoming: &mut Incoming,
        index: u64,
        database: &str,
    ) -> Result<()> {
        if point.fields.iter().any(|&i| {
            s.columns
                .get(i)
                .is_none_or(|c| c.role != Role::Field || c.generated.is_some())
        }) || !point.fields.is_sorted()
        {
            return Err(Error::invalid("invalid observation field mask"));
        }
        let key = s.key(&point.row)?;
        let previous = existing.remove(&key);
        let winners = self.meta.sql.observe(
            s,
            (database.to_owned(), s.name.clone(), key.clone()),
            previous
                .as_deref()
                .map(|row| (t.version_with(prior, &key), row)),
            &point.fields,
            &point.row,
            incoming,
        )?;
        if winners.is_empty() {
            return Ok(());
        }
        let mut row = previous.unwrap_or_else(|| point.row.clone());
        for &i in &winners {
            row[i] = point.row[i].clone();
        }
        s.complete(&mut row)?;
        t.put_with(prior, &key, Some(row.into()), index, Some(&winners));
        Ok(())
    }
}
