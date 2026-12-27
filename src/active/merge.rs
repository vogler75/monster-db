//! Observations are sets of supplied typed cells, never replacement rows.
//! By default the newest value of a cell wins, see `SqlHistory`. The rest of
//! this comment describes tables with `Conflicts::Review`.
//! A regular row stores its uncontested non-NULL values. Only explicit NULL,
//! disputed cells and correction floors need extra durable metadata.
use super::{Journal, encode, rows::Incoming};
use crate::{
    engine::{Change, MAX_COMMAND, Mutation},
    error::{Error, Result},
    schema::{Key, Role, Schema},
    storage::hex,
    table::Table,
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
    pub fn touches(&self, schema: &Schema, cell: &Cell) -> Result<bool> {
        if self.table != cell.table {
            return Ok(false);
        }
        for point in &self.points {
            if schema.key(&point.row)? == cell.key {
                return Ok(true);
            }
        }
        Ok(false)
    }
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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Cell {
    pub database: String,
    pub table: String,
    pub key: Key,
    pub column: usize,
}
impl Cell {
    pub fn tags(&self, t: &Table) -> Result<BTreeMap<String, String>> {
        let row = t
            .get(&self.key)?
            .ok_or_else(|| Error::internal("conflict lost its point"))?;
        Ok(t.schema
            .indices(Role::Tag)
            .filter(|i| row[*i] != Value::Null)
            .map(|i| (t.schema.columns[i].name.clone(), row[i].to_string()))
            .collect())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Field {
    pub revision: u64,
    pub candidates: Vec<Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Resolution {
    pub request: String,
    pub actor: String,
    pub cell: Cell,
    pub expected: String,
    pub revision: u64,
    pub alternatives: Vec<Value>,
    pub chosen: Value,
    pub candidate_index: usize,
}

impl Field {
    pub fn disputed(&self) -> bool {
        self.candidates.len() > 1
    }
    pub fn fingerprint(&self, cell: &Cell) -> Result<String> {
        Ok(hex(&encode(&(cell, self)).map_err(Error::internal)?[..32]))
    }
    fn observe(&mut self, value: &Value) -> Result<()> {
        if self.revision != 0 {
            return Ok(());
        }
        let bytes = rmp_serde::to_vec(value).map_err(Error::internal)?;
        for (i, old) in self.candidates.iter().enumerate() {
            let existing = rmp_serde::to_vec(old).map_err(Error::internal)?;
            if bytes == existing {
                return Ok(());
            }
            if bytes < existing {
                self.candidates.insert(i, value.clone());
                return Ok(());
            }
        }
        self.candidates.push(value.clone());
        Ok(())
    }
}
pub fn eligible(s: &Schema) -> Result<()> {
    if !s.series {
        return Err(Error::invalid("observation requires a time-series table"));
    }
    if let Some(reason) = super::owner_only_reason(s) {
        return Err(Error::invalid(reason));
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
                if !s.latest() && fields.contains(&i) && row[i] != value {
                    return Err(Error::invalid(
                        "conflicting field assignments within one observation",
                    ));
                }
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
                if old.fields.contains(&i) {
                    if s.latest() {
                        old.row[i] = std::mem::take(&mut row[i]);
                    } else if old.row[i] != row[i] {
                        return Err(Error::invalid(
                            "conflicting assignments to one field in one batch",
                        ));
                    }
                } else {
                    old.fields.push(i);
                    old.row[i] = std::mem::take(&mut row[i]);
                }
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
    pub fn disputed(&self) -> impl Iterator<Item = (&Cell, &Field)> {
        self.fields
            .iter()
            .filter(|(_, f)| f.disputed())
            .map(|(c, f)| (c, f.as_ref()))
    }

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
        for point in points {
            if point.row.len() != s.columns.len() || point.fields.is_empty() {
                return Err(Error::invalid("incomplete active-active observation"));
            }
            let key = s.key(&point.row)?;
            if t.sealed(&key) {
                return Err(Error::unsupported("overlapping write to sealed history"));
            }
            if range.previous.as_ref().is_some_and(|k| k >= &key) || t.version(&key) == index {
                return Err(Error::invalid("unsorted or duplicate observation"));
            }
            range.previous = Some(key.clone());
            range.days.insert(key.partition);
            if t.exists(&key) {
                keys.push(key);
            }
        }
        let mut existing = BTreeMap::new();
        t.project_keys(&keys, &t.columns(), |key, row| {
            existing.insert(key.clone(), row);
            Ok(())
        })?;
        if s.latest() {
            for point in points {
                self.keep_newest(t, &s, point, &mut existing, incoming, index, range.database)?;
            }
            return Ok(());
        }
        let local = incoming.local;
        for point in points {
            let key = s.key(&point.row)?;
            let previous = existing.remove(&key);
            let fresh = previous.is_none();
            let mut row = previous.unwrap_or_else(|| point.row.clone());
            for &i in &point.fields {
                let col = s
                    .columns
                    .get(i)
                    .ok_or_else(|| Error::invalid("unknown observation column"))?;
                if col.role != Role::Field || col.generated.is_some() {
                    return Err(Error::invalid("invalid observation field mask"));
                }
                let value = &point.row[i];
                if fresh && *value != Value::Null {
                    continue;
                }
                let cell = Cell {
                    database: range.database.to_owned(),
                    table: s.name.clone(),
                    key: key.clone(),
                    column: i,
                };
                let original = self.fields.get(&cell);
                if original.is_none()
                    && *value != Value::Null
                    && (row[i] == Value::Null || row[i] == *value)
                {
                    row[i] = value.clone();
                    continue;
                }
                let mut field = original
                    .map(|f| f.as_ref().clone())
                    .unwrap_or_else(|| Field {
                        revision: 0,
                        candidates: if fresh || row[i] == Value::Null {
                            vec![]
                        } else {
                            vec![row[i].clone()]
                        },
                    });
                let disputed = field.disputed();
                let before = field.candidates.len();
                field.observe(value)?;
                // Reserve room for the other writer's already accepted
                // observations. Replays of known values stay idempotent.
                if local
                    && field.candidates.len() > before
                    && before > 0
                    && (field.candidates.len() > 64
                        || field.candidates.iter().map(Value::bytes).sum::<usize>() > 1 << 20)
                {
                    return Err(Error::limit(
                        "too many alternatives for one field, resolve it before retrying",
                    ));
                }
                if field.disputed() && !disputed {
                    self.meta.conflicts += 1;
                }
                row[i] = if field.disputed() {
                    Value::Null
                } else {
                    field.candidates[0].clone()
                };
                self.meta.fields.insert(cell, field.into());
            }
            s.complete(&mut row)?;
            t.put_observation(&key, row.into(), index, &point.fields);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn keep_newest(
        &mut self,
        t: &mut Table,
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
            previous.as_deref().map(|row| (t.version(&key), row)),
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
        t.put_observation(&key, row.into(), index, &winners);
        Ok(())
    }

    pub(super) fn resolve(&mut self, t: &Table, decision: &Resolution) -> Result<Change> {
        let cell = &decision.cell;
        let f = self
            .fields
            .get(cell)
            .filter(|f| f.disputed())
            .ok_or_else(Error::conflict)?;
        if f.fingerprint(cell)? != decision.expected
            || f.revision + 1 != decision.revision
            || f.candidates != decision.alternatives
            || f.candidates.get(decision.candidate_index) != Some(&decision.chosen)
            || self.decisions.contains_key(&decision.request)
        {
            return Err(Error::conflict());
        }
        let mut row = t.get(&cell.key)?.ok_or_else(Error::conflict)?;
        let col = &t.schema.columns[cell.column];
        row[cell.column] = col.kind.cast(decision.chosen.clone())?;
        t.schema.complete(&mut row)?;
        self.meta.fields.insert(
            cell.clone(),
            Field {
                revision: decision.revision,
                candidates: vec![row[cell.column].clone()],
            }
            .into(),
        );
        self.meta.conflicts -= 1;
        self.meta
            .decisions
            .insert(decision.request.clone(), decision.clone().into());
        Ok(Change::write(
            &t.schema,
            vec![Mutation {
                key: cell.key.clone(),
                row: Some(row.into()),
            }],
        ))
    }
}
