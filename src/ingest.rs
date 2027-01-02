//! Leader-side Line Protocol binding. A packet either yields one complete,
//! typed command (including new columns), or no changes at all.
use crate::{
    engine::{Change, Command, MAX_COMMAND, MAX_MUTATIONS, Mutation, State},
    error::{Error, Result},
    influx::names::{Class, MEASUREMENT, Target, field_name},
    schema::{Column, Key, MAX_COLUMNS, Role, Schema},
    table::Table,
    value::{Kind, Row, Value},
};
use influxdb_line_protocol::{FieldValue, parse_lines};
use std::collections::{BTreeMap, HashSet};

pub fn precision(name: &str) -> Result<i64> {
    Ok(match name {
        "n" | "ns" => 1,
        "u" | "us" | "µs" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        "m" => 60_000_000_000,
        "h" => 3_600_000_000_000,
        _ => return Err(Error::invalid("unknown time precision")),
    })
}

pub type Points = BTreeMap<Key, Row>;

/// Collapse repeated points before any disk reads. Only fields omitted by
/// *every* occurrence of a point can be inherited. An explicit SQL NULL is
/// supplied, even when it replaces a non-null cell on disk.
pub fn merge_batch(
    table: Option<&Table>,
    s: &Schema,
    batch: Vec<Vec<(usize, Value)>>,
) -> Result<Vec<Mutation>> {
    let mut points = Points::new();
    let mut missing = BTreeMap::<Key, Vec<usize>>::new();
    let source_fields = table
        .map(|t| {
            t.schema
                .indices(Role::Field)
                .filter(|&i| t.schema.columns[i].generated.is_none())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut size = 0;
    for values in batch {
        let mut row = vec![Value::Null; s.columns.len()];
        let mut provided = Vec::new();
        for (i, v) in values {
            if s.columns[i].generated.is_some() {
                return Err(Error::new("428C9", "cannot supply a generated value"));
            }
            if s.columns[i].role == Role::Tag && v == Value::Null {
                return Err(Error::invalid(
                    "omit absent tags instead of explicitly supplying NULL",
                ));
            }
            if s.columns[i].role == Role::Field {
                provided.push(i);
            }
            row[i] = v;
        }
        if provided.is_empty() {
            return Err(Error::invalid("point needs at least one field"));
        }
        provided.sort_unstable();
        provided.dedup();
        let key = s.key(&row)?;
        if let Some(old) = points.get_mut(&key) {
            if let Some(cols) = missing.get_mut(&key) {
                cols.retain(|i| provided.binary_search(i).is_err());
            }
            for i in provided {
                size -= old[i].bytes();
                size += row[i].bytes();
                old[i] = std::mem::take(&mut row[i]);
            }
        } else {
            // Points in a time slice are looked up together below.
            if table.is_some_and(|t| t.indexed(&key) != Some(false)) {
                let cols = source_fields
                    .iter()
                    .copied()
                    .filter(|i| provided.binary_search(i).is_err())
                    .collect::<Vec<_>>();
                if !cols.is_empty() {
                    missing.insert(key.clone(), cols);
                }
            }
            size += key.bytes.len() + 32 + row.iter().map(Value::bytes).sum::<usize>();
            points.insert(key, row);
        }
        if size > MAX_COMMAND {
            return Err(Error::limit("commit too large"));
        }
    }
    if let Some(t) = table {
        let prior = t.prior(missing.keys())?;
        missing.retain(|k, _| t.exists_with(&prior, k));
        let mut projections = BTreeMap::<Vec<usize>, Vec<Key>>::new();
        for (k, cols) in missing {
            if !cols.is_empty() {
                projections.entry(cols).or_default().push(k);
            }
        }
        for (cols, keys) in projections {
            t.project_keys(&keys, &cols, |key, cells| {
                let row = points
                    .get_mut(key)
                    .ok_or_else(|| Error::internal("missing batch key"))?;
                for (&i, value) in cols.iter().zip(cells) {
                    size += value.bytes() - row[i].bytes();
                    row[i] = value;
                }
                if size > MAX_COMMAND {
                    return Err(Error::limit("commit too large"));
                }
                Ok(())
            })?;
        }
    }
    mutations(s, points)
}
pub fn mutations(s: &Schema, points: Points) -> Result<Vec<Mutation>> {
    let mut size = 0;
    points
        .into_iter()
        .map(|(key, mut row)| {
            s.complete(&mut row)?;
            let change = Mutation {
                key,
                row: Some(row.into()),
            };
            size += change.bytes();
            if size > MAX_COMMAND {
                return Err(Error::limit("commit too large"));
            }
            Ok(change)
        })
        .collect()
}

struct Packet<'a> {
    original: Option<&'a Table>,
    columns: Vec<Column>,
    points: Vec<Vec<(usize, Value)>>,
}
impl Packet<'_> {
    /// Store a field of a shared table in the column for its kind of value and
    /// clear the others, so that a point holds one value per field.
    fn field(&mut self, name: &str, v: Value, values: &mut Vec<(usize, Value)>) -> Result<()> {
        const LIMIT: u64 = 1 << 53;
        let v = match v {
            Value::Int(n) if n.unsigned_abs() <= LIMIT => Value::Float(n as f64),
            Value::Uint(n) if n <= LIMIT => Value::Float(n as f64),
            Value::Int(_) | Value::Uint(_) => {
                return Err(Error::new(
                    "22003",
                    format!("integer field {name} is not exact as a float"),
                ));
            }
            v => v,
        };
        if let Some(c) = self.columns.iter().find(|c| c.name == name)
            && c.role != Role::Field
        {
            return Err(Error::invalid(format!(
                "{name} is not a field of this table"
            )));
        }
        let class = v
            .kind()
            .and_then(Class::of)
            .ok_or_else(|| Error::invalid("missing field"))?;
        values.push(self.bind(&class.column(name), v, Role::Field)?);
        for other in [Class::Number, Class::Text, Class::Bool] {
            if other != class
                && let Some(i) = self.columns.iter().position(|c| {
                    c.role == Role::Field
                        && c.name == other.column(name)
                        && Class::of(c.kind) == Some(other)
                        && c.nullable
                })
            {
                values.push((i, Value::Null));
            }
        }
        Ok(())
    }
    fn tag(&mut self, name: &str, value: &str) -> Result<(usize, Value)> {
        if name == MEASUREMENT {
            return Err(Error::invalid(
                "the tag measurement is reserved in a shared table",
            ));
        }
        if self
            .columns
            .iter()
            .any(|c| c.role == Role::Field && field_name(c) == name)
        {
            return Err(Error::invalid(format!(
                "{name} is already a field of this table"
            )));
        }
        self.bind(name, Value::Text(value.into()), Role::Tag)
    }
    fn bind(&mut self, name: &str, v: Value, role: Role) -> Result<(usize, Value)> {
        if name == "time" || name.contains('\0') {
            return Err(Error::invalid("reserved or invalid key"));
        }
        let source = v.kind().ok_or_else(|| Error::invalid("missing field"))?;
        let i = if let Some(i) = self.columns.iter().position(|c| c.name == name) {
            i
        } else {
            if self.columns.len() >= MAX_COLUMNS {
                return Err(Error::limit("too many columns"));
            }
            self.columns.push(Column::new(name, source, role));
            self.columns.len() - 1
        };
        let c = &self.columns[i];
        if c.role != role || c.generated.is_some() {
            return Err(Error::invalid(format!("invalid role for {name}")));
        }
        let typed = match (source, c.kind) {
            (a, b) if a == b => b.cast(v)?,
            (Kind::Text, Kind::Json | Kind::Jsonb)
            | (Kind::I64, Kind::I32)
            | (Kind::F64, Kind::F32) => c.kind.cast(v)?,
            _ => {
                return Err(Error::new(
                    "42804",
                    format!("field type conflict for {name}"),
                ));
            }
        };
        Ok((i, typed))
    }
}
pub fn prepare(state: &State, db: &str, body: &str, unit: &str, now: i64) -> Result<Command> {
    let scale = precision(unit)?;
    let (database, target) = state.influx(db)?;
    let shared = match target {
        Target::Database => None,
        Target::Table(t) => Some(database.table(t)?),
        Target::Query(_) => {
            return Err(Error::new(
                "25006",
                format!("Influx database {db} is a read-only query"),
            ));
        }
    };
    let mut packets = BTreeMap::new();
    // The Line Protocol parser splits on LF and treats a preceding CR as data.
    let normalized;
    let body = if body.contains('\r') {
        normalized = body.replace("\r\n", "\n");
        normalized.as_str()
    } else {
        body
    };
    for (n, result) in parse_lines(body).enumerate() {
        if n >= MAX_MUTATIONS {
            return Err(Error::limit("too many points"));
        }
        let line = result
            .map_err(|_| Error::invalid(format!("invalid Line Protocol at point {}", n + 1)))?;
        let measurement = line.series.measurement.as_str();
        let name = shared.map_or(measurement, |t| &t.schema.name);
        if database.external.contains_key(name) {
            return Err(Error::new(
                "25006",
                format!("external table {name} is read-only"),
            ));
        }
        let original = shared.or_else(|| database.tables.get(name));
        if state.dual.is_some() {
            let t = original.ok_or_else(|| {
                Error::invalid("create the time-series table on the catalog owner before ingesting")
            })?;
            if t.schema.series && line.timestamp.is_none() {
                return Err(Error::invalid(
                    "shared measurements require an explicit timestamp",
                ));
            }
        }
        if database.views.get(name).is_some_and(|v| v.read_only)
            || original.is_some_and(|t| !t.schema.series)
            || database.sql_views.contains_key(name)
        {
            return Err(Error::new(
                "25006",
                format!("{name} is not a writable measurement"),
            ));
        }
        let packet = packets.entry(name.to_string()).or_insert_with(|| Packet {
            original,
            columns: original
                .map(|t| t.schema.columns.clone())
                .unwrap_or_else(|| vec![Column::new("time", Kind::Time, Role::Time)]),
            points: vec![],
        });
        let time = match line.timestamp {
            Some(n) => n
                .checked_mul(scale)
                .ok_or_else(|| Error::new("22008", "timestamp out of range"))?,
            None => now,
        };
        let mut values = vec![(
            original.and_then(|t| t.schema.time()).unwrap_or(0),
            Value::Time(time),
        )];
        let mut seen = HashSet::new();
        if shared.is_some() {
            values.push(packet.bind(MEASUREMENT, Value::Text(measurement.into()), Role::Tag)?);
        }
        for (k, v) in line.series.tag_set.unwrap_or_default() {
            let (i, value) = if shared.is_some() {
                packet.tag(k.as_str(), v.as_str())?
            } else {
                packet.bind(k.as_str(), Value::Text(v.as_str().into()), Role::Tag)?
            };
            if !seen.insert(i) {
                return Err(Error::invalid("duplicate tag"));
            }
            values.push((i, value));
        }
        for (k, v) in line.field_set {
            let value = match v {
                FieldValue::I64(n) => Value::Int(n),
                FieldValue::U64(n) => Value::Uint(n),
                FieldValue::Boolean(b) => Value::Bool(b),
                FieldValue::F64(f) => Value::Float(f),
                FieldValue::String(s) => Value::Text(s.as_str().into()),
            };
            if shared.is_some() {
                packet.field(k.as_str(), value, &mut values)?;
            } else {
                values.push(packet.bind(k.as_str(), value, Role::Field)?);
            }
        }
        packet.points.push(values);
    }
    let mut changes = vec![];
    let mut ddl = false;
    let mut bytes = 0;
    for (name, packet) in packets {
        let schema = if let Some(t) = packet.original {
            let mut s = (*t.schema).clone();
            if s.columns.len() != packet.columns.len() {
                if state.dual.is_some() {
                    return Err(Error::invalid(
                        "automatic column creation is disabled in active-active mode",
                    ));
                }
                let expected = Some(s.revision);
                s.columns = packet.columns;
                s.revision += 1;
                s.validate()?;
                changes.push(Change::Schema {
                    schema: s.clone(),
                    expected,
                    guard_data: false,
                });
                ddl = true;
            }
            s
        } else {
            let s = Schema::new(name, true, packet.columns, vec![])?;
            changes.push(Change::Schema {
                schema: s.clone(),
                expected: None,
                guard_data: false,
            });
            ddl = true;
            s
        };
        if state.dual.is_some() {
            changes.push(crate::active::observations(&schema, packet.points)?);
            continue;
        }
        let rows = merge_batch(packet.original, &schema, packet.points)?;
        bytes += rows.iter().map(Mutation::bytes).sum::<usize>();
        if bytes > MAX_COMMAND {
            return Err(Error::limit("commit too large"));
        }
        changes.push(Change::write(&schema, rows));
    }
    if changes.is_empty() {
        return Err(Error::invalid("empty Line Protocol batch"));
    }
    let mut cmd = Command::new(&database.name, state.index, changes);
    cmd.issued = now;
    cmd.catalog = ddl.then_some(database.revision);
    cmd.check_size()?;
    Ok(cmd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{Image, Token},
        schema::Projection,
        table::Filter,
    };

    const LINES: &str = include_str!("../tests/cluster/fixtures/readings.lp");
    fn write(s: &mut State, lp: &str) {
        let command = prepare(s, "lab", lp, "s", 0).unwrap();
        s.apply(&command, s.index + 1).unwrap();
    }
    fn reload(s: &State, path: &std::path::Path, merge: bool) -> State {
        let (snapshot, manifest) = s.checkpoint(path, merge).unwrap();
        let data = rmp_serde::to_vec(&manifest).unwrap();
        let image: Image = rmp_serde::from_slice(&data).unwrap();
        let loaded = image.load(path).unwrap();
        assert_eq!(s.fingerprint().unwrap(), loaded.fingerprint().unwrap());
        assert_eq!(
            snapshot.fingerprint().unwrap(),
            loaded.fingerprint().unwrap()
        );
        loaded
    }
    #[test]
    fn replica_comparison_hashes_only_changed_hours() {
        let scan = |s: &State, reuse| {
            let scan = crate::table::Scan {
                reuse,
                ..Default::default()
            };
            let digest = s.fingerprint_with(&scan).unwrap();
            (digest, scan.rows.into_inner())
        };
        let dir = tempfile::tempdir().unwrap();
        let mut s = State::initial("lab");
        let hour = 3600;
        for h in 0..30 {
            write(
                &mut s,
                &format!("m v=1i {}\nm v=2i {}", h * hour, h * hour + 5),
            );
        }
        let first = scan(&s, true);
        assert_eq!(first, (s.fingerprint().unwrap(), 60));
        assert_eq!(scan(&s, true), (first.0.clone(), 0));
        // Writes racing a checkpoint invalidate just their own hour.
        let (persisted, _) = s.checkpoint(dir.path(), true).unwrap();
        write(&mut s, &format!("m v=9i {}", 3 * hour));
        s.adopt(&persisted, 0);
        assert_eq!(scan(&s, true), (s.fingerprint().unwrap(), 2));
        assert_ne!(scan(&s, true).0, first.0);
        // A restart starts without digests and must read everything again.
        let loaded = reload(&s, dir.path(), false);
        assert_eq!(scan(&loaded, true), (s.fingerprint().unwrap(), 60));
        // A cancelled comparison stores nothing.
        let fresh = reload(&s, dir.path(), false);
        let cancelled = crate::table::Scan {
            reuse: true,
            cancelled: true.into(),
            ..Default::default()
        };
        assert!(fresh.fingerprint_with(&cancelled).is_err());
        assert_eq!(scan(&fresh, true), (s.fingerprint().unwrap(), 60));
    }
    #[test]
    fn windows_line_endings() {
        let mut s = State::initial("lab");
        write(&mut s, "m v=1i 1\r\nm v=2i 2\r\n");
        assert_eq!(s.table("lab", "m").unwrap().rows, 2);
    }

    #[test]
    fn replay_merge_filter_and_compact() {
        let mut s = State::initial("lab");
        let d = tempfile::tempdir().unwrap();
        write(&mut s, LINES);
        s = reload(&s, d.path(), false);
        write(&mut s, LINES);
        let old = s.clone();
        let (snapshot, _) = s.checkpoint(d.path(), false).unwrap();
        let size = s.pending_bytes;
        write(&mut s, "readings,machine=M7 temperature=28.0 1735689630");
        s.adopt(&snapshot, size);
        let filter = Filter {
            start: 1735689630000000000,
            end: 1735689630999999999,
            tags: BTreeMap::from([(1, "M7".into())]),
            patterns: vec![],
            sets: vec![],
            key: None,
            access: None,
            present: Vec::new(),
        };
        for s in [
            &s,
            &reload(&s, d.path(), false),
            &reload(&s, d.path(), true),
        ] {
            let t = s.table("lab", "readings").unwrap();
            assert_eq!(t.rows, 4);
            assert_eq!(
                t.scan(&filter, &[2, 3]).unwrap(),
                vec![vec![Value::Float(28.), Value::Float(4.1)]]
            );
        }
        assert_eq!(
            old.table("lab", "readings")
                .unwrap()
                .scan(&filter, &[2])
                .unwrap()[0][0],
            Value::Float(22.)
        );
    }
    fn files(s: &State, table: &str) -> usize {
        s.table("lab", table).unwrap().files().count()
    }
    #[test]
    fn finished_days_merge_once_quiet() {
        let d = tempfile::tempdir().unwrap();
        let mut s = State::initial("lab");
        let today = crate::value::now() / 1_000_000_000;
        for i in 1..=3 {
            write(&mut s, &format!("m v={i}i {i}\nm,k=late v={i}i 9"));
            write(&mut s, &format!("live v={i}i {}", today + i));
            s = s.checkpoint(d.path(), false).unwrap().0;
        }
        // A deletion must survive the merge, including its version.
        let schema = s.table("lab", "m").unwrap().schema.clone();
        let key = schema
            .key(
                &s.table("lab", "m")
                    .unwrap()
                    .scan(&Filter::default(), &[0, 1, 2])
                    .unwrap()[0],
            )
            .unwrap();
        let delete = Change::write(&schema, vec![Mutation { key, row: None }]);
        s.apply(&Command::new("lab", s.index, vec![delete]), s.index + 1)
            .unwrap();
        s = reload(&s, d.path(), false);
        assert_eq!((files(&s, "m"), files(&s, "live")), (4, 3));

        // Recent files stay. Late data or a backfill may still follow.
        let day = today.div_euclid(86_400);
        let plan = |s: &State| s.plan_merge(std::time::SystemTime::now(), day, &[]);
        assert!(plan(&s).is_none());

        let time = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
        for item in std::fs::read_dir(d.path()).unwrap() {
            let file = std::fs::File::options()
                .write(true)
                .open(item.unwrap().path())
                .unwrap();
            file.set_modified(time).unwrap();
        }
        // Loading reads the changed file times. Late data arriving while the day
        // is merged must win over the merged file.
        s = reload(&s, d.path(), false);
        assert_eq!(files(&s, "m"), 4);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let done = plan(&s).unwrap().run(d.path(), 0, &stop).unwrap();
        let mut merged = s.clone();
        assert!(merged.swap(&done));
        assert!(plan(&merged).is_none(), "the current day stays");
        let (merged, _) = merged.checkpoint(d.path(), false).unwrap();
        assert_eq!((files(&merged, "m"), files(&merged, "live")), (1, 3));
        assert_eq!(s.fingerprint().unwrap(), merged.fingerprint().unwrap());
        write(&mut s, "m,k=late v=10i 9\nm v=4i 4");
        let expected = s.fingerprint().unwrap();
        s.adopt(&merged, 0);
        assert_eq!(s.fingerprint().unwrap(), expected);

        // The late data adds one file and does not rewrite the day at once.
        s = reload(&s, d.path(), false);
        assert_eq!(files(&s, "m"), 2);
        assert_eq!(s.table("lab", "m").unwrap().rows, 4);
        assert!(plan(&s).is_none());
    }
    #[test]
    fn atomic_errors_and_retry() {
        let mut s = State::initial("lab");
        let mut c = prepare(&s, "lab", LINES, "s", 0).unwrap();
        c.token = Some(Token::new("client", "req", LINES.as_bytes()).unwrap());
        let reply = s.apply(&c, 1).unwrap();
        assert!(
            prepare(
                &s,
                "lab",
                "other v=1\nreadings,machine=x temperature=2i",
                "s",
                1
            )
            .is_err()
        );
        assert!(prepare(&s, "lab", "other v=1 9223372036854775807", "s", 0).is_err());
        let d = tempfile::tempdir().unwrap();
        let mut s = reload(&s, d.path(), true);
        assert_eq!(reply, s.apply(&c, 2).unwrap());
        c.token = Some(Token::new("client", "req", b"changed").unwrap());
        assert_eq!(s.apply(&c, 3).unwrap_err().code, "23505");
        assert!(s.table("lab", "other").is_err());
    }
    #[test]
    fn optional_tags_and_time_before_epoch() {
        let mut s = State::initial("lab");
        write(
            &mut s,
            "m,b=b x=10i -1\nm,a=a,b=b x=0i -1\nm,b=b,a=a x=2i -1",
        );
        write(&mut s, "m,b=b z=1i -1\nm,a=a,b=b,c=c x=3i -1");
        let t = s.table("lab", "m").unwrap();
        assert_eq!(t.rows, 3);
        assert_eq!(
            t.scan(
                &Filter {
                    tags: BTreeMap::from([(1, "b".into())]),
                    ..Filter::default()
                },
                &[0]
            )
            .unwrap()
            .len(),
            3
        );
        assert!(prepare(&s, "lab", "m,b= z=2i -1", "s", 0).is_err());
    }
    #[test]
    fn declared_json_fields_only() {
        let mut s = State::initial("lab");
        let mut c = Column::new("degrees", Kind::F64, Role::Field);
        c.generated = Some(Projection {
            source: 1,
            path: "$.t".into(),
            error_on_empty: false,
            error_on_error: false,
        });
        let schema = Schema::new(
            "m",
            true,
            vec![
                Column::new("time", Kind::Time, Role::Time),
                Column::new("payload", Kind::Jsonb, Role::Field),
                c,
            ],
            vec![],
        )
        .unwrap();
        s.apply(
            &Command::new(
                "lab",
                0,
                vec![Change::Schema {
                    schema,
                    expected: None,
                    guard_data: false,
                }],
            ),
            1,
        )
        .unwrap();
        write(&mut s, r#"m payload="{\"t\":22.5}" 1"#);
        write(&mut s, "m count=1i 1");
        assert_eq!(
            s.table("lab", "m")
                .unwrap()
                .scan(&Filter::default(), &[2])
                .unwrap()[0][0],
            Value::Float(22.5)
        );
        assert!(prepare(&s, "lab", r#"m payload="not JSON" 1"#, "s", 0).is_err());
        assert!(prepare(&s, "lab", "m degrees=1.0 1", "s", 0).is_err());
        write(&mut s, "m payload=\"{}\" 1");
        assert_eq!(
            s.table("lab", "m")
                .unwrap()
                .scan(&Filter::default(), &[2])
                .unwrap()[0][0],
            Value::Null
        );
    }
}
