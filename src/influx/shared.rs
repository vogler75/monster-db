//! Measurements inside one shared table or stored query. Each becomes a view of
//! its own rows, with only the tags and fields that it uses.
use super::{
    aggregate, fusion,
    names::{self, Class, MEASUREMENT, Stored, Target},
    parser::{Action, Expr, Item, Name},
    *,
};
use crate::{
    schema::{Column, Mapping, Role, Schema},
    sql::query,
    table::Table,
};
use datafusion::catalog::TableProvider;
use std::sync::Arc;

type Used = BTreeSet<usize>;

/// Group the columns of one field, preferred kind first.
fn mappings(columns: &[Column], keep: impl Fn(usize) -> bool) -> (Vec<Mapping>, Vec<Mapping>) {
    let mut tags = vec![];
    let mut fields = vec![];
    for (idx, c) in columns.iter().enumerate().filter(|(i, _)| keep(*i)) {
        let map = |alias: &str| Mapping {
            idx,
            alias: alias.to_owned(),
        };
        match c.role {
            Role::Tag if c.name != MEASUREMENT => tags.push(map(&c.name)),
            Role::Field if c.kind.scalar() => fields.push(map(names::field_name(c))),
            _ => (),
        }
    }
    fields.sort_by_key(|m| Class::of(columns[m.idx].kind));
    (tags, fields)
}
fn view(name: &str, columns: &[Column], used: Option<&Used>) -> View {
    let (tags, fields) = mappings(columns, |i| used.is_none_or(|u| u.contains(&i)));
    View {
        id: String::new(),
        revision: 0,
        table: String::new(),
        name: name.to_owned(),
        time: columns
            .iter()
            .position(|c| c.role == Role::Time)
            .expect("time column"),
        tags,
        fields,
        read_only: true,
        join: None,
    }
}

struct Shared {
    schema: Arc<Schema>,
    table: Option<Table>,
    provider: Option<Arc<dyn TableProvider>>,
    column: usize,
    all_tags: Vec<String>,
}
impl Shared {
    async fn new(db: &Database, target: &Target) -> Result<Self> {
        let (schema, table, provider) = match target {
            Target::Table(name) => {
                let t = db.table(name)?.clone();
                (t.schema.clone(), Some(t), None)
            }
            Target::Query(q) => {
                let schema = Schema {
                    id: String::new(),
                    name: String::new(),
                    series: false,
                    columns: q.columns.clone(),
                    primary: vec![],
                    revision: 0,
                    extras: Default::default(),
                };
                (Arc::new(schema), None, Some(query::stored(db, q).await?))
            }
            Target::Database => return Err(Error::internal("expected a shared target")),
        };
        Ok(Self {
            column: schema.idx(MEASUREMENT)?,
            all_tags: schema
                .indices(Role::Tag)
                .map(|i| schema.columns[i].name.clone())
                .filter(|n| n != MEASUREMENT)
                .collect(),
            schema,
            table,
            provider,
        })
    }
    fn measurement(&self, name: &str, used: Option<&Used>) -> Measurement {
        Measurement::shared(
            view(name, &self.schema.columns, used),
            self.schema.clone(),
            self.table.clone(),
            self.provider.clone(),
            (self.column, name.to_owned()),
            self.all_tags.clone(),
        )
    }
    fn every(&self) -> Measurement {
        let mut m = self.measurement("", None);
        m.fixed = None;
        m
    }
}

/// Whether the statement needs to know which columns a measurement uses.
fn needs_usage(q: &Query) -> bool {
    let wildcard = |e: &Expr| matches!(e, Expr::Column(_, n, _) if !matches!(n, Name::Literal(_)));
    match &q.action {
        Action::TagKeys | Action::FieldKeys => true,
        Action::Select(items) => items.iter().any(|i| wildcard(&i.expr)),
        _ => false,
    }
}

pub(super) async fn measurements(
    q: &Query,
    db: &Database,
    target: &Target,
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<Vec<Measurement>> {
    let shared = Shared::new(db, target).await?;
    let wanted = |name: &str| q.sources.is_empty() || q.sources.iter().any(|s| s.matches(name));
    if let Some(t) = &shared.table {
        return Ok(t
            .measurements
            .iter()
            .filter(|(name, _)| wanted(name))
            .map(|(name, used)| {
                let used = used.iter().map(|&i| i as usize).collect();
                shared.measurement(name, Some(&used))
            })
            .collect());
    }
    // A query has no statistics. Only scan it for names or used columns if the
    // statement does not already name them.
    let names = q
        .sources
        .iter()
        .map(|s| match s {
            Name::Literal(n) => Some(n.clone()),
            _ => None,
        })
        .collect::<Option<BTreeSet<_>>>()
        .filter(|n| !n.is_empty());
    let usage = needs_usage(q);
    if let Some(names) = &names
        && !usage
        && !matches!(q.action, Action::Measurements)
    {
        return Ok(names.iter().map(|n| shared.measurement(n, None)).collect());
    }
    let columns = if usage {
        (0..shared.schema.columns.len())
            .filter(|&i| {
                i != shared.column
                    && matches!(shared.schema.columns[i].role, Role::Tag | Role::Field)
            })
            .collect()
    } else {
        vec![]
    };
    let found = fusion::usage(
        &shared.every(),
        shared.column,
        names.as_ref(),
        &columns,
        fusion::bounds(q, now),
        budget,
    )
    .await?;
    Ok(found
        .iter()
        .filter(|(name, _)| wanted(name))
        .map(|(name, used)| shared.measurement(name, usage.then_some(used)))
        .collect())
}

/// Choose one column for each field that holds several kinds of value: the first
/// kind with a value in the selected range. Functions over numbers do not depend
/// on this choice.
pub(super) async fn settle(
    q: &Query,
    items: &[Item],
    source: &mut Measurement,
    now: i64,
    budget: &mut Budget<'_>,
) -> Result<()> {
    if source.fixed.is_none() {
        return Ok(());
    }
    let open = |alias: &str| {
        items.iter().any(|i| {
            matches!(&i.expr, Expr::Column(f, n, None)
                if !aggregate::needs_number(*f) && n.matches(alias))
        })
    };
    // The conditions still refer to the original fields.
    let mut fields = source.view.fields.clone();
    let mut kept = vec![];
    while !fields.is_empty() {
        let alias = fields[0].alias.clone();
        let (mut kinds, rest) = fields
            .into_iter()
            .partition::<Vec<_>, _>(|m| m.alias == alias);
        fields = rest;
        if kinds.len() > 1 && open(&alias) {
            for i in 0..kinds.len() - 1 {
                if fusion::present(q, source, kinds[i].idx, now, budget).await? {
                    kinds.swap(0, i);
                    break;
                }
                if i + 2 == kinds.len() {
                    kinds.swap(0, i + 1);
                }
            }
        }
        kept.extend(kinds);
    }
    source.view.fields = kept;
    Ok(())
}

/// The role of each result column of a stored query follows from its name and
/// type, so that the query alone defines the mapping.
pub fn roles(columns: Vec<(String, Option<Kind>)>) -> Result<Vec<Column>> {
    let mut out = vec![];
    let mut names = BTreeSet::new();
    for (name, kind) in columns {
        crate::schema::validate_name(&name)?;
        if !names.insert(name.clone()) {
            return Err(Error::new("42701", format!("duplicate column {name}")));
        }
        let bad = |expected: &str| Error::invalid(format!("column {name} must be {expected}"));
        let role = match (name.as_str(), kind) {
            ("time", Some(Kind::Time)) => Role::Time,
            ("time", _) => return Err(bad("TIMESTAMPTZ")),
            (MEASUREMENT, Some(Kind::Text)) => Role::Tag,
            (MEASUREMENT, _) => return Err(bad("TEXT")),
            (_, Some(k)) if k.numeric() => Role::Field,
            (n, Some(Kind::Bool)) if Class::Bool.field(n).is_some() => Role::Field,
            (n, Some(Kind::Text)) if Class::Text.field(n).is_some() => Role::Field,
            (_, Some(Kind::Text)) => Role::Tag,
            (_, Some(Kind::Bool)) => return Err(bad("named <field>_bool")),
            _ => return Err(bad("a number, TEXT or BOOLEAN, use CAST or leave it out")),
        };
        // Influx reads every number of the shared layout as a float.
        let kind = match kind.expect("checked above") {
            k if k.numeric() => Kind::F64,
            k => k,
        };
        out.push(Column::new(name, kind, role));
    }
    for required in ["time", MEASUREMENT] {
        if !names.contains(required) {
            return Err(Error::invalid(format!(
                "the query needs a column {required}"
            )));
        }
    }
    if !out.iter().any(|c| c.role == Role::Field) {
        return Err(Error::invalid("the query needs at least one field"));
    }
    for c in out.iter().filter(|c| c.role == Role::Field) {
        let field = names::field_name(c);
        if out.iter().any(|t| t.role != Role::Field && t.name == field) {
            return Err(Error::invalid(format!("{field} is both a tag and a field")));
        }
    }
    Ok(out)
}
pub fn check(q: &Stored, columns: Vec<(String, Option<Kind>)>) -> Result<()> {
    if roles(columns)? == q.columns {
        Ok(())
    } else {
        Err(Error::invalid(
            "the columns of this read-only query changed, create the Influx database again",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Access,
        engine::{Applied, Command},
        ingest,
        sql::session::{Backend, Session},
    };
    use parking_lot::Mutex;

    struct Lab(Mutex<State>);
    #[async_trait::async_trait]
    impl Backend for Lab {
        async fn read(&self) -> Result<Arc<State>> {
            Ok(Arc::new(self.0.lock().clone()))
        }
        async fn commit(&self, c: Command) -> Result<Applied> {
            let mut s = self.0.lock();
            let index = s.index + 1;
            s.apply(&c, index)
        }
    }
    impl Lab {
        async fn new(statements: &[&str]) -> Self {
            let lab = Self(Mutex::new(State::initial("lab")));
            for sql in statements {
                lab.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            lab
        }
        async fn sql(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
            let mut s = Session::new("lab", "test");
            Ok(s.simple(self, sql).await?.rows)
        }
        async fn fails(&self, sql: &str, part: &str) {
            let e = self.sql(sql).await.expect_err(sql);
            assert!(e.message.contains(part), "{sql}: {}", e.message);
        }
        fn write(&self, name: &str, lines: &str) -> Result<()> {
            let mut s = self.0.lock();
            let c = ingest::prepare(&s, name, lines, "s", 0)?;
            let index = s.index + 1;
            s.apply(&c, index).map(|_| ())
        }
        async fn ask(&self, name: &str, q: &str) -> Json {
            self.ask_as(name, q, "lab").await.unwrap()
        }
        async fn ask_as(&self, name: &str, q: &str, grant: &str) -> Result<Json> {
            let s = self.0.lock().clone();
            let id = Identity {
                id: "test".into(),
                role: Access::Reader,
                databases: vec![grant.into()],
            };
            let out = execute(&s, &id, name, q, &CancellationToken::new()).await?;
            Ok(response(out, Some(1_000_000)))
        }
        async fn values(&self, name: &str, q: &str) -> Json {
            self.ask(name, q).await["results"][0]["series"][0]["values"].clone()
        }
    }
    const POINTS: &str = "pump,line=a value=1.5 10\npump,line=a value=\"ON\" 20\npump,line=b value=4i 30\nvalve state=true,value=7 10\nmotor,site=x value=\"idle\" 15";

    #[tokio::test]
    async fn one_table_for_all_measurements() {
        let lab = Lab::new(&["CREATE INFLUX DATABASE plant ON TABLE events"]).await;
        lab.write("plant", POINTS).unwrap();
        {
            let s = lab.0.lock();
            let db = s.database("lab").unwrap();
            assert_eq!(db.tables.len(), 1);
            let t = db.table("events").unwrap();
            let names = t.schema.columns.iter().map(|c| c.name.as_str());
            let names = names.collect::<Vec<_>>();
            assert_eq!(names[..4], ["time", "measurement", "value", "value_text"]);
            for c in ["line", "site", "state_bool"] {
                assert!(names.contains(&c), "{c}");
            }
        }
        for (q, want) in [
            ("SHOW MEASUREMENTS", json!([["motor"], ["pump"], ["valve"]])),
            ("SHOW TAG KEYS FROM pump", json!([["line"]])),
            ("SHOW TAG KEYS FROM motor", json!([["site"]])),
            (
                "SHOW TAG VALUES FROM pump WITH KEY = line",
                json!([["line", "a"], ["line", "b"]]),
            ),
            (
                "SHOW FIELD KEYS FROM pump",
                json!([["value", "float"], ["value", "string"]]),
            ),
            ("SHOW FIELD KEYS FROM motor", json!([["value", "string"]])),
            (
                "SELECT value FROM pump",
                json!([[10000, 1.5], [30000, 4.0]]),
            ),
            ("SELECT value::string FROM pump", json!([[20000, "ON"]])),
            (
                "SELECT value FROM pump WHERE value='ON'",
                json!([[20000, "ON"]]),
            ),
            (
                "SELECT value FROM pump WHERE time>=15s AND time<25s",
                json!([[20000, "ON"]]),
            ),
            (
                "SELECT value FROM pump WHERE value>2",
                json!([[30000, 4.0]]),
            ),
            ("SELECT mean(value) FROM pump", json!([[0, 2.75]])),
            ("SELECT value FROM motor", json!([[15000, "idle"]])),
            ("SELECT last(state) FROM valve", json!([[10000, true]])),
        ] {
            assert_eq!(lab.values("plant", q).await, want, "{q}");
        }
        let grouped = lab.ask("plant", "SELECT value FROM pump GROUP BY *").await;
        let series = &grouped["results"][0]["series"];
        assert_eq!(series[0]["tags"], json!({"line": "a"}));
        assert_eq!(series.as_array().unwrap().len(), 2);
        // The real database still works and does not show the table by its name.
        assert_eq!(
            lab.sql("SELECT count(*) FROM events").await.unwrap()[0][0],
            Value::Int(5)
        );
    }

    #[tokio::test]
    async fn writes_keep_one_kind_per_field() {
        let lab = Lab::new(&["CREATE INFLUX DATABASE lab ON TABLE events TAGS (\"Type\")"]).await;
        lab.write("lab", "m,Type=x value=1,other=2 10").unwrap();
        lab.write("lab", "m,Type=x value=\"off\" 10").unwrap();
        let rows = lab
            .sql("SELECT value, value_text, other FROM events")
            .await
            .unwrap();
        assert_eq!(
            rows,
            [[Value::Null, Value::Text("off".into()), Value::Float(2.)]]
        );
        for (line, part) in [
            ("m,measurement=x value=1 1", "reserved"),
            ("m value=9007199254740993i 1", "not exact"),
            ("m Type=1 1", "Type"),
            ("m,other=x value=1 1", "other"),
        ] {
            let e = lab.write("lab", line).expect_err(line);
            assert!(e.message.contains(part), "{line}: {}", e.message);
        }
        // An explicit name wins over the database that owns it.
        assert_eq!(lab.values("lab", "SHOW MEASUREMENTS").await, json!([["m"]]));
    }

    #[tokio::test]
    async fn names_and_dependencies() {
        let lab = Lab::new(&[
            "CREATE DATABASE other",
            "CREATE TABLE plain (id INT PRIMARY KEY)",
            "CREATE INFLUX DATABASE plant ON TABLE events",
            "CREATE INFLUX DATABASE alias ON DATABASE lab",
        ])
        .await;
        lab.fails("CREATE INFLUX DATABASE plant ON TABLE more", "exists")
            .await;
        lab.fails("CREATE INFLUX DATABASE other ON TABLE events", "exists")
            .await;
        lab.fails("CREATE INFLUX DATABASE bad ON TABLE plain", "measurement")
            .await;
        lab.fails("CREATE DATABASE plant", "Influx database").await;
        lab.fails("DROP TABLE events", "plant").await;
        lab.write("alias", "direct value=1 1").unwrap();
        assert_eq!(
            lab.values("lab", "SHOW MEASUREMENTS").await,
            lab.values("alias", "SHOW MEASUREMENTS").await
        );
        assert_eq!(
            lab.values("lab", "SHOW DATABASES").await,
            json!([["alias"], ["lab"], ["plant"]])
        );
        // Permissions follow the MonsterDB database behind the name.
        assert!(
            lab.ask_as("plant", "SHOW MEASUREMENTS", "plant")
                .await
                .is_err()
        );
        lab.sql("DROP INFLUX DATABASE plant").await.unwrap();
        assert!(lab.write("plant", "m value=1 1").is_err());
        lab.sql("DROP TABLE events").await.unwrap();
    }

    #[tokio::test]
    async fn tags_added_with_sql() {
        let lab = Lab::new(&["CREATE INFLUX DATABASE plant ON TABLE events"]).await;
        lab.write("plant", "m value=1 1").unwrap();
        lab.sql("ALTER TABLE events ADD TAG COLUMN \"Type\"")
            .await
            .unwrap();
        lab.fails("ALTER TABLE events ADD TAG COLUMN \"Type\"", "exists")
            .await;
        lab.write("plant", "m value=2 1\nm,Type=x value=3 1")
            .unwrap();
        assert_eq!(
            lab.values("plant", "SELECT sum(value) FROM m").await,
            json!([[0, 5.0]])
        );
    }

    #[tokio::test]
    async fn read_only_query() {
        let lab = Lab::new(&[
            "CREATE TIMESERIES TABLE raw (at TIMESTAMPTZ, tag TEXT, num INT, txt TEXT, ok BOOLEAN) TIME at TAGS (tag)",
            "CREATE TABLE sensors (name TEXT PRIMARY KEY, site TEXT)",
            "INSERT INTO sensors VALUES ('t1', 'north'), ('t2', '')",
            "INSERT INTO raw VALUES ('1970-01-01T00:00:10Z','t1',5,NULL,NULL), ('1970-01-01T00:00:20Z','t1',NULL,'ON',true), ('1970-01-01T00:00:10Z','t2',9,NULL,NULL)",
            "CREATE INFLUX DATABASE old AS SELECT r.at AS time, r.tag AS measurement, s.site AS site, r.num AS value, r.txt AS value_text, r.ok AS ok_bool FROM raw r LEFT JOIN sensors s ON s.name = r.tag",
        ])
        .await;
        for (q, want) in [
            ("SHOW MEASUREMENTS", json!([["t1"], ["t2"]])),
            ("SHOW TAG KEYS FROM t1", json!([["site"]])),
            (
                "SHOW FIELD KEYS FROM t1",
                json!([["ok", "boolean"], ["value", "float"], ["value", "string"]]),
            ),
            (
                "SELECT value FROM t1 WHERE site='north'",
                json!([[10000, 5.0]]),
            ),
            (
                "SELECT value FROM t1 WHERE time > 15s",
                json!([[20000, "ON"]]),
            ),
            ("SELECT ok FROM t1", json!([[20000, true]])),
            ("SELECT max(value) FROM t2", json!([[10000, 9.0]])),
        ] {
            assert_eq!(lab.values("old", q).await, want, "{q}");
        }
        let none = lab.ask("old", "SHOW TAG KEYS FROM t2").await;
        assert!(none["results"][0]["series"].is_null(), "{none}");
        let e = lab.write("old", "t1 value=1 1").unwrap_err();
        assert!(e.message.contains("read-only"));
        lab.fails("DROP TABLE sensors", "old").await;
        for (query, part) in [
            ("SELECT * FROM raw", "SELECT *"),
            ("SELECT at AS time, num AS value FROM raw", "measurement"),
            ("SELECT at AS time, tag AS measurement FROM raw", "field"),
            (
                "SELECT at AS time, tag AS measurement, ok AS good, num AS value FROM raw",
                "good",
            ),
            (
                "SELECT tag AS time, tag AS measurement, num AS value FROM raw",
                "time",
            ),
        ] {
            lab.fails(&format!("CREATE INFLUX DATABASE bad AS {query}"), part)
                .await;
        }
    }

    #[tokio::test]
    async fn columns_added_after_a_bulk_import() {
        use datafusion::arrow::{array::*, datatypes::Schema as ArrowSchema};
        let dir = tempfile::tempdir().unwrap();
        let lab = Lab::new(&["CREATE INFLUX DATABASE plant ON TABLE events"]).await;
        let schema = lab.0.lock().table("lab", "events").unwrap().schema.clone();
        let fields = schema.columns.iter();
        let fields = fields.map(|c| crate::columnar::arrow_field(c, false));
        let fields = Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()));
        let batch = RecordBatch::try_new(
            fields.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![5, 6, 5]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["a", "a", "b"])),
                Arc::new(Float64Array::from(vec![Some(1.), Some(2.), None])),
                Arc::new(StringArray::from(vec![None, None, Some("ON")])),
            ],
        )
        .unwrap();
        let mut bytes = vec![];
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut bytes, fields, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let mut import = crate::bulk::validate(&schema, bytes.into()).unwrap();
        import.meta.version = 1;
        let segment = import.meta.segment.clone();
        std::fs::write(segment.path(dir.path()).unwrap(), &import.data).unwrap();
        let block = crate::storage::Block::open(dir.path(), segment).unwrap();
        {
            let mut s = lab.0.lock();
            let t = s.databases.get_mut("lab").unwrap();
            let t = t.tables.get_mut("events").unwrap();
            t.learn(&import.measurements);
            t.attach(import.meta, block).unwrap();
            t.build_tags(|_| {}).unwrap();
        }
        lab.write("plant", "a,line=x value=3,extra=1 100\nc extra=5 100")
            .unwrap();
        lab.fails("ALTER TABLE events ADD COLUMN bad INT NOT NULL", "")
            .await;
        for rebuilt in [false, true] {
            if rebuilt {
                let s = lab.0.lock();
                let t = s.table("lab", "events").unwrap();
                t.build_tags(|_| {}).unwrap();
            }
            for (q, want) in [
                ("SHOW MEASUREMENTS", json!([["a"], ["b"], ["c"]])),
                ("SELECT count(value) FROM a", json!([[0, 3]])),
                ("SELECT count(value) FROM a WHERE line='x'", json!([[0, 1]])),
                (
                    "SELECT count(value) FROM a WHERE line=~/^$/",
                    json!([[0, 2]]),
                ),
                (
                    "SELECT count(value) FROM a WHERE line!~/x/",
                    json!([[0, 2]]),
                ),
                ("SELECT count(extra) FROM a", json!([[0, 1]])),
                ("SELECT value::string FROM b", json!([[0, "ON"]])),
                (
                    "SHOW TAG VALUES FROM a WITH KEY = line",
                    json!([["line", "x"]]),
                ),
            ] {
                assert_eq!(lab.values("plant", q).await, want, "{q}");
            }
            let rows = lab
                .sql("SELECT DISTINCT line FROM events ORDER BY line NULLS FIRST")
                .await
                .unwrap();
            assert_eq!(rows, [[Value::Null], [Value::Text("x".into())]]);
        }
    }
}
