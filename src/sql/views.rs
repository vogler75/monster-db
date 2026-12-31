//! Named read-only queries. The catalog keeps their text. Each query plans the
//! views it reads against its own snapshot, so filters still reach the storage.
use super::{
    provider::Source,
    query::{self, df_error},
    syntax,
};
use crate::{
    engine::Database,
    error::{Error, Result},
    schema::{Column, Role, Schema, validate_name},
};
use datafusion::{
    catalog::TableProvider,
    common::{TableReference, tree_node::TreeNodeRecursion},
    datasource::ViewTable,
    logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder},
    prelude::SessionContext,
    sql::{parser::Statement as DFStatement, resolve::resolve_table_references},
};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sqlparser::ast::Statement;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Views may read views, up to this depth.
const MAX_DEPTH: usize = 32;
/// Plan nodes of one view with everything it reads. Views that use the same
/// view several times could otherwise grow exponentially.
const MAX_NODES: usize = 20_000;

/// A table, joined measurement or view that a view reads. Columns added later
/// stay hidden from the view, so that `SELECT *` keeps its result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    pub name: String,
    pub columns: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlView {
    pub id: String,
    pub revision: u64,
    pub name: String,
    pub sql: String,
    pub columns: Vec<Column>,
    pub relations: Vec<Relation>,
}
impl SqlView {
    /// The view as the client catalogs describe it.
    pub fn schema(&self) -> Schema {
        Schema {
            id: self.id.clone(),
            name: self.name.clone(),
            series: false,
            columns: self.columns.clone(),
            primary: vec![],
            revision: self.revision,
            extras: Default::default(),
        }
    }
    fn reads(&self, relation: &str) -> bool {
        self.relations.iter().any(|r| r.name == relation)
    }
}

impl Database {
    /// The columns of anything SQL can read by this name.
    fn relation_columns(&self, name: &str) -> Result<Vec<String>> {
        if let Some(graph) = name.strip_prefix("__mdb_graph:") {
            self.graph(graph)?;
            return Ok(vec![]);
        }
        if name
            .strip_prefix("__mdb_relation:")
            .is_some_and(crate::graph::sql::system)
        {
            return Ok(vec![]);
        }
        if name == crate::graph::REGISTRY {
            return Err(Error::forbidden());
        }
        let names = |columns: &[Column]| columns.iter().map(|c| c.name.clone()).collect();
        if let Some(v) = self.sql_views.get(name) {
            return Ok(names(&v.columns));
        }
        if let Some(v) = self.joined().find(|v| v.name == name) {
            return Ok(names(&self.measurement(v)?.schema.columns));
        }
        if let Some(t) = self.external.get(name) {
            return Ok(names(&t.schema.columns));
        }
        Ok(names(&self.table(name)?.schema.columns))
    }
    /// Tables, measurements and views share one namespace.
    pub fn check_no_sql_view(&self, name: &str) -> Result<()> {
        if self.external.contains_key(name) {
            return Err(Error::new(
                "42P07",
                format!("external table {name} already exists"),
            ));
        }
        if self.sql_views.contains_key(name) {
            return Err(Error::new(
                "42P07",
                format!("a view with the name {name} already exists"),
            ));
        }
        Ok(())
    }
    pub fn check_sql_view_unused(&self, relation: &str) -> Result<()> {
        match self.sql_views.values().find(|v| v.reads(relation)) {
            Some(v) => Err(Error::new(
                "2BP01",
                format!("drop the view {} first", v.name),
            )),
            None => Ok(()),
        }
    }
    /// Check everything about a definition that needs no planning. Every
    /// replica does this again when it applies the change.
    pub fn check_sql_view(&self, v: &SqlView) -> Result<()> {
        validate_name(&v.name)?;
        if self.tables.contains_key(&v.name)
            || self.external.contains_key(&v.name)
            || self.views.contains_key(&v.name)
        {
            return Err(Error::new(
                "42P07",
                format!(
                    "a table or measurement with the name {} already exists",
                    v.name
                ),
            ));
        }
        let mut seen = BTreeSet::new();
        for c in &v.columns {
            validate_name(&c.name)?;
            if !seen.insert(&c.name) {
                return Err(Error::new(
                    "42701",
                    format!("the view has two columns with the name {}", c.name),
                ));
            }
        }
        if v.columns.is_empty() {
            return Err(Error::invalid("a view needs at least one column"));
        }
        let mut reached = BTreeSet::new();
        let mut open = v.relations.iter().collect::<Vec<_>>();
        while let Some(r) = open.pop() {
            if r.name == v.name {
                return Err(Error::new(
                    "42P17",
                    format!("the view {} would read itself", v.name),
                ));
            }
            if let Some(inner) = self.sql_views.get(&r.name)
                && reached.insert(&r.name)
            {
                open.extend(&inner.relations);
            }
        }
        for r in &v.relations {
            let columns = self.relation_columns(&r.name)?;
            if let Some(c) = r.columns.iter().find(|c| !columns.contains(c)) {
                return Err(Error::column(&format!("{}.{c}", r.name)));
            }
        }
        Ok(())
    }
    /// Readers of a view rely on its columns, so a new definition may only add
    /// further columns at the end.
    pub fn check_replacement(&self, old: &SqlView, new: &SqlView) -> Result<()> {
        for (i, c) in old.columns.iter().enumerate() {
            let same = new
                .columns
                .get(i)
                .is_some_and(|n| n.name == c.name && n.kind == c.kind);
            if !same {
                return Err(Error::new(
                    "42P16",
                    format!(
                        "cannot remove, rename or change the type of view column {}, drop the view first",
                        c.name
                    ),
                ));
            }
        }
        Ok(())
    }
}

/// Names that a statement reads from the user catalog. Names of common table
/// expressions are already resolved. `None` stands for another schema.
fn references(statement: &Statement) -> Result<BTreeSet<Option<String>>> {
    let dependencies = crate::graph::sql::dependencies(statement)?;
    let statement = DFStatement::Statement(Box::new(statement.clone()));
    let (tables, _) = resolve_table_references(&statement, true).map_err(df_error)?;
    Ok(tables
        .into_iter()
        .filter(|t| {
            t.table() != crate::graph::pattern::MARKER
                && !(t.schema() == Some("monsterdb") && crate::graph::sql::system(t.table()))
        })
        .map(|t| match t {
            TableReference::Bare { table } => Some(table.to_string()),
            TableReference::Partial { schema, table } if &*schema == "public" => {
                Some(table.to_string())
            }
            _ => None,
        })
        .chain(dependencies.into_iter().map(Some))
        .collect())
}
fn check_size(plan: &LogicalPlan) -> Result<()> {
    let mut nodes = 0;
    plan.apply_with_subqueries(|_| {
        nodes += 1;
        Ok(if nodes > MAX_NODES {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })
    .map_err(df_error)?;
    if nodes > MAX_NODES {
        return Err(Error::limit("view reads too many tables and views"));
    }
    Ok(())
}
/// Hide columns that the view did not know when it was created.
fn restrict(
    relation: &Relation,
    provider: Arc<dyn TableProvider>,
) -> Result<Arc<dyn TableProvider>> {
    let schema = provider.schema();
    if schema.fields().len() == relation.columns.len() {
        return Ok(provider);
    }
    let columns = relation
        .columns
        .iter()
        .map(|c| Expr::Column(datafusion::common::Column::from_name(c)))
        .collect::<Vec<_>>();
    let plan = LogicalPlanBuilder::scan(
        TableReference::bare(relation.name.clone()),
        datafusion::datasource::provider_as_source(provider),
        None,
    )
    .and_then(|b| b.project(columns))
    .and_then(LogicalPlanBuilder::build)
    .map_err(df_error)?;
    Ok(Arc::new(ViewTable::new(plan, None)))
}

struct Planner<'a> {
    db: &'a Database,
    done: BTreeMap<String, Arc<dyn TableProvider>>,
    describe: bool,
}
impl<'a> Planner<'a> {
    fn new(db: &'a Database, describe: bool) -> Self {
        Self {
            db,
            describe,
            done: BTreeMap::new(),
        }
    }
    async fn relation(&mut self, name: &str, depth: usize) -> Result<Arc<dyn TableProvider>> {
        if let Some(v) = self.db.sql_views.get(name) {
            return self.view(v, depth + 1).await;
        }
        if let Some(v) = self.db.joined().find(|v| v.name == name) {
            return Ok(self.db.measurement(v)?.provider());
        }
        if let Some(source) = self.db.external_source(name) {
            return Ok(source);
        }
        Ok(Arc::new(Source::new(self.db.table(name)?)))
    }
    fn view<'b>(
        &'b mut self,
        v: &'b SqlView,
        depth: usize,
    ) -> BoxFuture<'b, Result<Arc<dyn TableProvider>>> {
        Box::pin(async move {
            if let Some(ready) = self.done.get(&v.name) {
                return Ok(ready.clone());
            }
            let (plan, _) = self.body(&v.sql, &v.relations, depth).await?;
            let plan = query::typed(plan, &v.columns)?;
            check_size(&plan)?;
            let ready: Arc<dyn TableProvider> = Arc::new(ViewTable::new(plan, None));
            self.done.insert(v.name.clone(), ready.clone());
            Ok(ready)
        })
    }
    async fn body(
        &mut self,
        sql: &str,
        relations: &[Relation],
        depth: usize,
    ) -> Result<(LogicalPlan, Statement)> {
        if depth > MAX_DEPTH {
            return Err(Error::limit("views are nested too deeply"));
        }
        let ctx = query::empty_context()?;
        for r in relations {
            if r.name.starts_with("__mdb_graph:") || r.name.starts_with("__mdb_relation:") {
                continue;
            }
            let provider = restrict(r, self.relation(&r.name, depth).await?)?;
            ctx.register_table(TableReference::bare(r.name.clone()), provider)
                .map_err(df_error)?;
        }
        let parsed = syntax::one(sql)?;
        let Some(mut statement @ Statement::Query(_)) = parsed.statement().cloned() else {
            return Err(Error::syntax("expected SELECT"));
        };
        Box::pin(crate::graph::sql::register(
            &ctx,
            self.db,
            &mut statement,
            self.describe,
            None,
        ))
        .await?;
        Ok((query::plan(&ctx, statement.clone()).await?, statement))
    }
}

/// Make the views that a statement reads available to its session.
pub(super) async fn register(
    ctx: &SessionContext,
    db: &Database,
    statement: &Statement,
    describe: bool,
) -> Result<()> {
    if db.sql_views.is_empty() {
        return Ok(());
    }
    let mut planner = Planner::new(db, describe);
    for name in references(statement)?.into_iter().flatten() {
        if let Some(v) = db.sql_views.get(&name) {
            let provider = planner.view(v, 1).await?;
            ctx.register_table(TableReference::bare(name), provider)
                .map_err(df_error)?;
        }
    }
    Ok(())
}

/// Plan a new definition once to learn its columns and what it reads.
pub async fn define(db: &Database, input: &syntax::NewView) -> Result<SqlView> {
    let parsed = syntax::one(&input.sql)?;
    let Some(statement @ Statement::Query(_)) = parsed.statement() else {
        return Err(Error::syntax("expected a SELECT statement"));
    };
    if !super::params::infer(&parsed, db, &[])?.is_empty() {
        return Err(Error::new("42P02", "a view cannot have parameters"));
    }
    let mut relations = vec![];
    for name in references(statement)? {
        let name = name.ok_or_else(|| {
            Error::unsupported(
                "a view can only read tables, measurements and views of its database",
            )
        })?;
        // Report this before planning, which would follow the old definition.
        if name == input.name && db.sql_views.contains_key(&name) {
            return Err(Error::new(
                "42P17",
                format!("the view {name} would read itself"),
            ));
        }
        relations.push(Relation {
            columns: db.relation_columns(&name)?,
            name,
        });
    }
    let (plan, statement) = Planner::new(db, true)
        .body(&input.sql, &relations, 1)
        .await?;
    let kinds = query::kinds(&plan, &query::hints(&statement, db));
    let fields = plan.schema().fields();
    if input.columns.len() > fields.len() {
        return Err(Error::syntax(
            "the view has more column names than result columns",
        ));
    }
    let columns = fields
        .iter()
        .zip(kinds)
        .enumerate()
        .map(|(i, (f, kind))| {
            let name = input.columns.get(i).unwrap_or(f.name());
            let mut c = Column::new(name.clone(), kind, Role::Attribute);
            c.nullable = f.is_nullable();
            c
        })
        .collect::<Vec<_>>();
    let view = SqlView {
        id: format!("sqlview-{}", uuid::Uuid::new_v4().simple()),
        revision: 1,
        name: input.name.clone(),
        sql: input.sql.clone(),
        columns,
        relations,
    };
    // Duplicate names must fail here, before the projection would report them.
    db.check_sql_view(&view)?;
    check_size(&query::typed(plan, &view.columns)?)?;
    Ok(view)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{Applied, Command, Image, State},
        sql::session::{Backend, Session},
        value::{Kind, Value},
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
        async fn new() -> Self {
            let lab = Self(Mutex::new(State::initial("lab")));
            for sql in [
                "CREATE TIMESERIES TABLE readings(ts TIMESTAMPTZ, machine TEXT, temperature DOUBLE PRECISION) TIME ts TAGS(machine)",
                "CREATE TIMESERIES TABLE energy(ts TIMESTAMPTZ, meter TEXT, power BIGINT) TIME ts TAGS(meter)",
                "INSERT INTO readings VALUES('2025-01-01T00:00:00Z','M7',21.5),('2025-01-02T00:00:00Z','M8',30)",
                "INSERT INTO energy VALUES('2025-01-01T00:00:00Z','E1',7),('2025-01-03T00:00:00Z','E1',9)",
                "CREATE TABLE tags(name TEXT PRIMARY KEY, alias VARCHAR(100), doc JSONB)",
                "INSERT INTO tags VALUES('M7','Press','{\"site\":\"A\"}'),('E1','Main',NULL)",
            ] {
                lab.sql(sql)
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            }
            lab
        }
        async fn sql(&self, sql: &str) -> Result<Vec<Vec<Value>>> {
            let mut s = Session::new("lab", "test");
            Ok(s.simple(self, sql).await?.rows)
        }
        async fn text(&self, sql: &str) -> String {
            let rows = self
                .sql(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            rows.iter()
                .map(|r| {
                    r.iter()
                        .map(|v| match v {
                            Value::Null => "-".into(),
                            v => v.to_string(),
                        })
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect::<Vec<_>>()
                .join("|")
        }
        async fn fails(&self, sql: &str, code: &str) {
            let e = self.sql(sql).await.expect_err(sql);
            assert_eq!(e.code, code, "{sql}: {}", e.message);
        }
        async fn plan(&self, sql: &str) -> LogicalPlan {
            let state = self.read().await.unwrap();
            let db = state.database("lab").unwrap();
            let ctx = query::empty_context().unwrap();
            let parsed = syntax::one(sql).unwrap();
            register(&ctx, db, parsed.statement().unwrap(), false)
                .await
                .unwrap();
            let (plan, _) = query::plan_text(&ctx, sql).await.unwrap();
            ctx.state().optimize(&plan).unwrap()
        }
    }
    const EVENTS: &str = "CREATE VIEW events AS
        SELECT ts, machine AS tag, 'temperature' AS type, temperature AS value FROM readings
        UNION ALL
        SELECT ts, meter, 'power', CAST(power AS DOUBLE PRECISION) FROM energy";
    const NAMED: &str = r#"CREATE OR REPLACE VIEW public.events_view AS
        SELECT events.ts AS "time", tags.name AS tag, events.type, events.value, tags.alias
        FROM events JOIN tags ON events.tag = tags.name"#;

    #[tokio::test]
    async fn unions_and_joins_read_like_tables() {
        let lab = Lab::new().await;
        lab.sql(EVENTS).await.unwrap();
        lab.sql(NAMED).await.unwrap();
        assert_eq!(
            lab.text("SELECT tag, type, value FROM events ORDER BY ts DESC, tag LIMIT 2")
                .await,
            "E1 power 9|M8 temperature 30"
        );
        assert_eq!(
            lab.text(r#"SELECT tag, alias, value FROM public.events_view WHERE "time" < '2025-01-02' ORDER BY tag"#).await,
            "E1 Main 7|M7 Press 21.5"
        );
        // Views follow their sources and work inside other statements.
        lab.sql("INSERT INTO energy VALUES('2025-01-04T00:00:00Z','E1',11)")
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT count(*), sum(value) FROM events_view")
                .await,
            "4 48.5"
        );
        lab.sql("CREATE TABLE copy(tag TEXT PRIMARY KEY, total DOUBLE PRECISION)")
            .await
            .unwrap();
        lab.sql("INSERT INTO copy SELECT tag, sum(value) FROM events GROUP BY tag")
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT * FROM copy ORDER BY tag").await,
            "E1 27|M7 21.5|M8 30"
        );
        lab.sql("CREATE VIEW renamed(a, b) AS SELECT count(*), max(value), 1 AS c FROM events")
            .await
            .unwrap();
        assert_eq!(lab.text("SELECT c, b, a FROM renamed").await, "1 30 5");
        // EXPLAIN stays usable on a union.
        let plan = lab
            .text("EXPLAIN SELECT * FROM events WHERE ts > '2025-01-02' LIMIT 3")
            .await;
        assert!(plan.contains("Union"), "{plan}");
        assert_eq!(lab.text("SHOW TABLES").await, "copy|energy|readings|tags");
    }

    #[tokio::test]
    async fn filters_and_columns_reach_every_branch() {
        let lab = Lab::new().await;
        lab.sql(EVENTS).await.unwrap();
        lab.sql("CREATE VIEW outer_events AS SELECT * FROM events")
            .await
            .unwrap();
        for view in ["events", "outer_events"] {
            let plan = lab
                .plan(&format!(
                    "SELECT ts FROM {view} WHERE ts >= '2025-01-02T00:00:00Z' AND tag = 'E1'"
                ))
                .await;
            let mut scans = vec![];
            plan.apply_with_subqueries(|p| {
                if let LogicalPlan::TableScan(s) = p {
                    scans.push((s.filters.len(), s.projected_schema.fields().len()));
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(scans, [(2, 2), (2, 2)], "{}", plan.display_indent());
        }
    }

    #[tokio::test]
    async fn columns_are_fixed_and_dependencies_protected() {
        let lab = Lab::new().await;
        lab.sql("CREATE VIEW machines AS SELECT * FROM tags")
            .await
            .unwrap();
        lab.sql("CREATE VIEW twice AS SELECT * FROM tags UNION ALL SELECT name, alias, doc FROM machines").await.unwrap();
        lab.sql("ALTER TABLE tags ADD COLUMN extra INTEGER")
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT * FROM machines WHERE name='E1'").await,
            "E1 Main -"
        );
        assert_eq!(lab.text("SELECT count(*) FROM twice").await, "4");
        lab.fails("SELECT extra FROM machines", "42703").await;
        lab.fails("DROP TABLE tags", "2BP01").await;
        lab.fails("DROP VIEW machines", "2BP01").await;
        // A replacement can only add columns, and readers do not see them.
        lab.fails("CREATE VIEW machines AS SELECT 1 AS a", "42P07")
            .await;
        lab.fails(
            "CREATE OR REPLACE VIEW machines AS SELECT name FROM tags",
            "42P16",
        )
        .await;
        lab.fails(
            "CREATE OR REPLACE VIEW machines AS SELECT name, 1 AS alias, doc FROM tags",
            "42P16",
        )
        .await;
        lab.sql("CREATE OR REPLACE VIEW machines AS SELECT * FROM tags WHERE name <> 'E1'")
            .await
            .unwrap();
        assert_eq!(
            lab.text("SELECT * FROM machines").await,
            "M7 Press {\"site\":\"A\"} -"
        );
        assert_eq!(lab.text("SELECT count(*) FROM twice").await, "3");
        lab.fails("DROP VIEW twice CASCADE", "0A000").await;
        lab.sql("DROP VIEW twice").await.unwrap();
        lab.sql("DROP VIEW IF EXISTS twice").await.unwrap();
        lab.fails("DROP VIEW twice", "42P01").await;
        lab.sql("DROP VIEW public.machines").await.unwrap();
        lab.sql("DROP TABLE tags").await.unwrap();
    }

    #[tokio::test]
    async fn invalid_definitions_are_rejected() {
        let lab = Lab::new().await;
        lab.sql("CREATE VIEW a AS SELECT name FROM tags")
            .await
            .unwrap();
        lab.sql("CREATE VIEW b AS SELECT name FROM a")
            .await
            .unwrap();
        lab.fails("CREATE OR REPLACE VIEW a AS SELECT name FROM b", "42P17")
            .await;
        lab.fails("CREATE OR REPLACE VIEW a AS SELECT name FROM a", "42P17")
            .await;
        lab.fails("CREATE VIEW c AS SELECT name FROM c", "42P01")
            .await;
        // The name of a common table expression is no reference to the view.
        let own =
            "CREATE OR REPLACE VIEW a AS WITH a AS (SELECT name FROM tags) SELECT name FROM a";
        lab.sql(own).await.unwrap();
        assert_eq!(lab.text("SELECT * FROM b ORDER BY name").await, "E1|M7");
        lab.sql("CREATE TABLE log(at TIMESTAMPTZ PRIMARY KEY, v BIGINT)")
            .await
            .unwrap();
        for (sql, code) in [
            ("CREATE VIEW tags AS SELECT 1 AS x", "42P07"),
            ("CREATE VIEW readings AS SELECT 1 AS x", "42P07"),
            ("CREATE TABLE a(id INTEGER PRIMARY KEY)", "42P07"),
            (
                "CREATE TIMESERIES TABLE a(ts TIMESTAMPTZ, v BIGINT) TIME ts",
                "42P07",
            ),
            ("CREATE MEASUREMENT a ON log TIME at FIELDS(v)", "42P07"),
            (
                "CREATE VIEW c AS SELECT name, alias AS name FROM tags",
                "42701",
            ),
            (
                "CREATE VIEW c AS SELECT name FROM tags WHERE name = $1",
                "42P02",
            ),
            (
                "CREATE VIEW c AS SELECT relname FROM pg_catalog.pg_class",
                "0A000",
            ),
            ("CREATE VIEW c AS SELECT nothing FROM tags", "42703"),
            ("CREATE VIEW c(a, b) AS SELECT name FROM tags", "42601"),
            (
                "CREATE MATERIALIZED VIEW c AS SELECT name FROM tags",
                "0A000",
            ),
            ("CREATE TEMPORARY VIEW c AS SELECT name FROM tags", "0A000"),
            ("INSERT INTO a VALUES('x')", "42809"),
            ("UPDATE a SET name = 'x'", "42809"),
            ("DELETE FROM a", "42809"),
            ("DROP TABLE a", "42809"),
            ("DROP TABLE IF EXISTS a", "42809"),
            ("DROP VIEW tags", "42809"),
            ("DROP VIEW readings", "42809"),
        ] {
            lab.fails(sql, code).await;
        }
        let state = lab.read().await.unwrap();
        let e = crate::ingest::prepare(&state, "lab", "a,tag=x value=1 0", "s", 0);
        assert_eq!(e.err().unwrap().code, "25006");
        // Roles that cannot change the catalog can still read.
        let mut reader = Session::new("lab", "reader");
        (reader.catalog, reader.drop_objects, reader.write) = (false, false, false);
        assert_eq!(
            reader
                .simple(&lab, "SELECT * FROM a")
                .await
                .unwrap()
                .rows
                .len(),
            2
        );
        for sql in [
            "CREATE VIEW c AS SELECT 1 AS x",
            "CREATE OR REPLACE VIEW a AS SELECT name FROM tags",
            "DROP VIEW b",
        ] {
            assert_eq!(
                reader.simple(&lab, sql).await.err().unwrap().code,
                "42501",
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn catalogs_describe_views() {
        let lab = Lab::new().await;
        lab.sql(EVENTS).await.unwrap();
        lab.sql("CREATE VIEW docs AS SELECT name, doc, doc->>'site' AS site, JSON_VALUE(doc, '$.site') AS place FROM tags").await.unwrap();
        assert_eq!(
            lab.text("SELECT name, site, place FROM docs ORDER BY name")
                .await,
            "E1 - -|M7 A A"
        );
        let mut s = Session::new("lab", "test");
        let fields = s.simple(&lab, "SELECT * FROM docs").await.unwrap().fields;
        let kinds = fields.iter().map(|f| f.kind).collect::<Vec<_>>();
        assert_eq!(kinds, [Kind::Text, Kind::Jsonb, Kind::Text, Kind::Text]);
        assert_eq!(
            lab.text(
                "SELECT table_name, table_type FROM information_schema.tables ORDER BY table_name"
            )
            .await,
            "docs VIEW|energy BASE TABLE|events VIEW|readings BASE TABLE|tags BASE TABLE"
        );
        assert_eq!(
            lab.text("SELECT column_name, data_type FROM information_schema.columns WHERE table_name='events' ORDER BY ordinal_position").await,
            "ts timestamp with time zone|tag text|type text|value double precision"
        );
        assert_eq!(
            lab.text("SELECT relname FROM pg_catalog.pg_class WHERE relkind='v' ORDER BY relname")
                .await,
            "docs|events"
        );
        for sql in [
            "SELECT definition FROM pg_catalog.pg_views WHERE viewname='events'",
            "SELECT view_definition FROM information_schema.views WHERE table_name='events'",
            "SELECT pg_catalog.pg_get_viewdef(c.oid, true) FROM pg_catalog.pg_class c WHERE c.relname='events'",
            "SELECT pg_get_viewdef('events'::regclass)",
        ] {
            assert!(
                lab.text(sql).await.starts_with("SELECT ts, machine AS tag"),
                "{sql}"
            );
        }
        // Nothing is on disk yet. Views and indexes have no files.
        assert_eq!(
            lab.text("SELECT relname, pg_relation_size(oid), pg_total_relation_size(oid) FROM pg_class ORDER BY relname LIMIT 2")
                .await,
            "docs 0 0|energy 0 0"
        );
        assert_eq!(
            lab.text("SELECT pg_table_size('public.tags'), pg_relation_size('tags'::regclass, 'fsm'), pg_indexes_size('tags'), pg_relation_size('missing'), pg_relation_size(1), pg_database_size('lab'), pg_database_size('x')")
                .await,
            "0 0 0 - - 0 -"
        );
        // The published definition can be used again.
        let text = lab
            .text("SELECT definition FROM pg_views WHERE viewname='docs'")
            .await;
        lab.sql(&format!("CREATE OR REPLACE VIEW docs AS {text}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn influx_queries_can_read_views() {
        let lab = Lab::new().await;
        lab.sql("CREATE VIEW points AS SELECT ts AS time, machine AS measurement, temperature AS value FROM readings").await.unwrap();
        lab.sql("CREATE INFLUX DATABASE plant AS SELECT time, measurement, value FROM points")
            .await
            .unwrap();
        lab.fails("DROP VIEW points", "2BP01").await;
        let state = lab.read().await.unwrap();
        let db = state.database("lab").unwrap();
        let (_, target) = state.influx("plant").unwrap();
        let crate::influx::names::Target::Query(q) = target else {
            panic!("expected a stored query")
        };
        query::stored(db, q).await.unwrap();
        lab.sql("DROP INFLUX DATABASE plant").await.unwrap();
        lab.sql("DROP VIEW points").await.unwrap();
    }

    #[tokio::test]
    async fn definitions_survive_a_checkpoint() {
        let lab = Lab::new().await;
        let before = lab.0.lock().fingerprint().unwrap();
        lab.sql(EVENTS).await.unwrap();
        lab.sql(NAMED).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let state = lab.0.lock().clone();
        let (_, image) = state.checkpoint(dir.path(), false).unwrap();
        let bytes = rmp_serde::to_vec(&image).unwrap();
        let image: Image = rmp_serde::from_slice(&bytes).unwrap();
        let loaded = image.load(dir.path()).unwrap();
        let print = state.fingerprint().unwrap();
        assert_eq!(loaded.fingerprint().unwrap(), print);
        assert_ne!(print, before);
        for v in loaded.database("lab").unwrap().sql_views.values() {
            loaded.database("lab").unwrap().check_sql_view(v).unwrap();
        }
        let lab = Lab(Mutex::new(loaded));
        assert_eq!(lab.text("SELECT count(*) FROM events_view").await, "3");
        lab.sql("DROP DATABASE IF EXISTS other").await.unwrap();
    }

    #[tokio::test]
    async fn large_unions_and_repeated_views_stay_bounded() {
        let lab = Lab::new().await;
        let branch = "SELECT ts, machine AS tag, temperature AS value FROM readings";
        let sql = vec![branch; 500].join(" UNION ALL ");
        lab.sql(&format!("CREATE VIEW wide AS {sql}"))
            .await
            .unwrap();
        assert_eq!(lab.text("SELECT count(*) FROM wide").await, "1000");
        // Doubling at each level must fail early instead of exhausting memory.
        lab.sql("CREATE VIEW v0 AS SELECT name FROM tags")
            .await
            .unwrap();
        let mut failed = None;
        for i in 1..40 {
            let sql = format!(
                "CREATE VIEW v{i} AS SELECT name FROM v{0} UNION ALL SELECT name FROM v{0}",
                i - 1
            );
            if let Err(e) = lab.sql(&sql).await {
                failed = Some((i, e.code));
                break;
            }
        }
        let (level, code) = failed.unwrap();
        assert!(level < 16, "{level}");
        assert_eq!(code, "54000");
    }
}
