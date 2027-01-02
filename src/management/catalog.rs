use super::{
    Error, Identity, J, Result, State, database, items, json, pagination, str_field, uint,
};
use crate::{
    engine::{Change, Command, Database},
    influx::names::{InfluxName, Target},
    schema::{Column, Join, Mapping, Projection, Role, Schema, View},
    sql::ddl,
    table::Table,
    value::Kind,
};

fn role(role: Role) -> &'static str {
    match role {
        Role::Attribute => "ATTRIBUTE",
        Role::Time => "TIME",
        Role::Tag => "TAG",
        Role::Field => "FIELD",
    }
}
pub(crate) fn col(s: &Schema, i: usize) -> J {
    let c = &s.columns[i];
    let policy = |b: bool| if b { "ERROR" } else { "NULL_VALUE" };
    let (precision, scale) = match c.kind {
        Kind::Decimal(p, s) => (Some(p), Some(s)),
        _ => (None, None),
    };
    json!({"id":s.column_id(i),"name":c.name,"role":role(c.role),"dataType":c.kind.api(),"nullable":c.nullable,
        "decimalPrecision":precision,"decimalScale":scale,
        "generatedJson":c.generated.as_ref().map(|p|json!({
            "sourceColumnId":s.column_id(p.source),"path":p.path,"onEmpty":policy(p.error_on_empty),"onError":policy(p.error_on_error)
        }))
    })
}
pub(crate) fn external(db: &Database, t: &crate::external::Definition) -> J {
    let s = &t.schema;
    json!({
        "id":s.id,"databaseId":db.id(),"name":s.name,"kind":"EXTERNAL",
        "revision":s.revision.to_string(),"primaryKey":[],"indexes":[],
        "columns":(0..s.columns.len()).map(|i|col(s,i)).collect::<Vec<_>>(),
        "estimatedRows":t.rows.to_string(),"parquetBytes":t.identity.bytes.to_string(),
        "partitionCount":"1","readOnly":true,"externalLocation":t.location
    })
}

pub(super) fn find_external<'a>(
    s: &'a State,
    id: &Identity,
    raw: &str,
) -> Option<(
    &'a Database,
    &'a std::sync::Arc<crate::external::Definition>,
)> {
    if !raw.starts_with("ext-") || !id.can_read() {
        return None;
    }
    s.databases
        .values()
        .filter(|d| id.visible(&d.name))
        .find_map(|d| {
            d.external
                .values()
                .find(|t| t.schema.id == raw)
                .map(|t| (d, t))
        })
}

pub(crate) fn table(db: &Database, t: &Table, dual: bool) -> J {
    let s = &t.schema;
    let archived = crate::archive::mounted(db).filter(|a| a.catalog.schema.id == s.id);
    let primary = s
        .primary
        .iter()
        .map(|&i| s.column_id(i))
        .collect::<Vec<_>>();
    let mut result = json!({
        "id":s.id,"databaseId":db.id(),"name":s.name,"kind":if s.series{"TIME_SERIES"}else{"RELATIONAL"},
        "revision":s.revision.to_string(),"primaryKey":primary,
        "columns":(0..s.columns.len()).map(|i|col(s,i)).collect::<Vec<_>>(),
        "indexes":[{"name":format!("{}_{}",s.name,if s.series{"series_time"}else{"pkey"}),
            "kind":if s.series{"SERIES_TIME"}else{"PRIMARY_KEY"},"columnIds":primary,"state":"READY"}],
        "estimatedRows":t.rows.to_string(),"parquetBytes":t.bytes().to_string(),"partitionCount":t.partitions().to_string(),
    });
    if s.series {
        result["mergePeriod"] = json!(if s.extras.monthly { "MONTH" } else { "DAY" });
        result["mergeAfterDays"] = json!(s.extras.merge_after_days);
    }
    if dual {
        result["sharedWrites"] = json!(true);
        result["mergePolicy"] = json!(if s.series {
            "NEWEST_FIELD_WINS"
        } else {
            "LAST_WRITE_WINS"
        });
    }
    if let Some(a) = archived {
        result["indexes"] = json!([]);
        result["parquetBytes"] = json!(a.bytes.to_string());
        result["partitionCount"] = json!(a.files.to_string());
    }
    result
}
pub(crate) fn view(db: &Database, v: &View) -> Result<J> {
    let s = &db.table(&v.table)?.schema;
    let map = |m: &Mapping| json!({"columnId":s.column_id(m.idx),"alias":m.alias});
    let lookup = match &v.join {
        Some(j) => {
            let t = &db.table(&j.table)?.schema;
            json!({"tableId":t.id,"keepUnmatched":!j.inner,
                "keys":j.on.iter().map(|&(a,b)|json!({"columnId":s.column_id(a),"lookupColumnId":t.column_id(b)})).collect::<Vec<_>>(),
                "tags":j.tags.iter().map(|m|json!({"columnId":t.column_id(m.idx),"alias":m.alias})).collect::<Vec<_>>()})
        }
        None => J::Null,
    };
    Ok(json!({
        "id":v.id,"revision":v.revision.to_string(),"tableId":s.id,"databaseId":db.id(),"measurement":v.name,
        "retentionPolicy":"autogen","readOnly":v.read_only,"timeColumnId":s.column_id(v.time),
        "tags":v.source_tags(s).iter().map(map).collect::<Vec<_>>(),"fields":v.fields.iter().map(map).collect::<Vec<_>>(),
        "lookup":lookup
    }))
}
fn influx_name(db: &Database, n: &InfluxName) -> Result<J> {
    let mut out = json!({
        "id":n.id,"databaseId":db.id(),"name":n.name,"target":"DATABASE","readOnly":false,
        "tableId":J::Null,"statement":J::Null,"relations":[],"columns":[],
    });
    match &n.target {
        Target::Database => (),
        Target::Table(t) => {
            out["target"] = json!("TABLE");
            out["tableId"] = json!(db.table(t)?.schema.id);
            out["relations"] = json!([t]);
        }
        Target::Query(q) => {
            out["target"] = json!("QUERY");
            out["readOnly"] = json!(true);
            out["statement"] = json!(q.sql);
            out["relations"] = json!(q.relations);
            out["columns"] = q
                .columns
                .iter()
                .map(|c| json!({"name":c.name,"role":role(c.role),"dataType":c.kind.api()}))
                .collect();
        }
    }
    Ok(out)
}
pub(super) fn find_table<'a>(
    s: &'a State,
    id: &Identity,
    raw: &str,
) -> Result<(&'a Database, &'a Table)> {
    s.databases
        .values()
        .filter(|d| id.visible(&d.name))
        .find_map(|d| {
            d.tables
                .values()
                .chain(crate::archive::mounted(d).map(|a| &a.catalog))
                .find(|t| t.schema.id == raw && !crate::graph::internal(&t.schema))
                .map(|t| (d, t))
        })
        .ok_or_else(|| Error::missing(raw))
}
pub(super) fn query(s: &State, id: &Identity, op: &str, args: &J) -> Result<J> {
    if !id.can_read() {
        return Err(Error::forbidden());
    }
    match op {
        "databases" => {
            let list=s.databases.values().filter(|d|id.visible(&d.name)).map(|d|json!({
                "id":d.id(),"name":d.name,"catalogRevision":d.revision.to_string(),"defaultRetentionPolicy":"autogen"
            })).collect::<Vec<_>>();
            pagination::list(id, &format!("databases/{}", list.len()), args, list)
        }
        "segmentPeriods" => super::files::periods(s, id, args),
        "segments" => super::files::list(s, id, args),
        "segmentGroups" => super::files::groups(s, id, args),
        "table" => {
            let raw = str_field(args, "id")?;
            if let Some((db, t)) = find_external(s, id, raw) {
                return Ok(external(db, t));
            }
            Ok(find_table(s, id, raw).map_or(J::Null, |(d, t)| table(d, t, s.dual.is_some())))
        }
        "tables" | "measurements" => {
            let d = database(s, id, str_field(args, "databaseId")?)?;
            let scope = format!("{op}/{}/{}", d.id(), d.revision);
            let len = if op == "tables" {
                d.tables
                    .values()
                    .filter(|t| !crate::graph::internal(&t.schema))
                    .count()
                    + usize::from(crate::archive::mounted(d).is_some())
                    + d.external.len()
            } else {
                d.views.len()
            };
            let (r, info) = pagination::page(id, &scope, len, args, None)?;
            let list = if op == "tables" {
                d.tables
                    .values()
                    .filter(|t| !crate::graph::internal(&t.schema))
                    .chain(crate::archive::mounted(d).map(|a| &a.catalog))
                    .map(|t| table(d, t, s.dual.is_some()))
                    .chain(d.external.values().map(|t| external(d, t)))
                    .skip(r.start)
                    .take(r.len())
                    .collect::<Vec<_>>()
            } else {
                d.views
                    .values()
                    .skip(r.start)
                    .take(r.len())
                    .map(|v| view(d, v))
                    .collect::<Result<Vec<_>>>()?
            };
            Ok(json!({"items":list,"pageInfo":info}))
        }
        "influxDatabases" => {
            let d = database(s, id, str_field(args, "databaseId")?)?;
            let scope = format!("{op}/{}/{}", d.id(), d.revision);
            let (r, info) = pagination::page(id, &scope, d.influx.len(), args, None)?;
            let list = d
                .influx
                .values()
                .skip(r.start)
                .take(r.len())
                .map(|n| influx_name(d, n))
                .collect::<Result<Vec<_>>>()?;
            Ok(json!({"items":list,"pageInfo":info}))
        }
        _ => Err(Error::unsupported("unknown catalog query")),
    }
}
fn column(spec: &J, names: &[&str]) -> Result<Column> {
    let role = match spec["role"].as_str().unwrap_or("ATTRIBUTE") {
        "ATTRIBUTE" => Role::Attribute,
        "TIME" => Role::Time,
        "TAG" => Role::Tag,
        "FIELD" => Role::Field,
        _ => return Err(Error::invalid("invalid column role")),
    };
    let mut c = Column::new(
        str_field(spec, "name")?,
        Kind::from_name(str_field(spec, "dataType")?)?,
        role,
    );
    c.nullable = spec["nullable"].as_bool().unwrap_or(true);
    let g = &spec["generatedJson"];
    if !g.is_null() {
        let src = str_field(g, "sourceColumn")?;
        c.generated = Some(Projection {
            source: names
                .iter()
                .position(|&n| n == src)
                .ok_or_else(|| Error::column(src))?,
            path: str_field(g, "path")?.to_owned(),
            error_on_empty: g["onEmpty"] == "ERROR",
            error_on_error: g["onError"] == "ERROR",
        });
    }
    Ok(c)
}
fn make_schema(input: &J) -> Result<Schema> {
    let series = match str_field(input, "kind")? {
        "TIME_SERIES" => true,
        "RELATIONAL" => false,
        "EXTERNAL" => {
            return Err(Error::unsupported(
                "use CREATE EXTERNAL TABLE in SQL to register a Parquet file",
            ));
        }
        _ => return Err(Error::invalid("unknown table kind")),
    };
    let specs = items(input, "columns")?;
    let names = specs
        .iter()
        .map(|v| str_field(v, "name"))
        .collect::<Result<Vec<_>>>()?;
    let cols = specs
        .iter()
        .map(|v| column(v, &names))
        .collect::<Result<Vec<_>>>()?;
    let pk = items(input, "primaryKey")?
        .iter()
        .map(|v| {
            let name = v
                .as_str()
                .ok_or_else(|| Error::invalid("expected primary key name"))?;
            let i = names
                .iter()
                .position(|&n| n == name)
                .ok_or_else(|| Error::column(name))?;
            if cols[i].nullable {
                return Err(Error::invalid("primary keys must be non-null"));
            }
            Ok(i)
        })
        .collect::<Result<Vec<_>>>()?;
    if series && !pk.is_empty() {
        return Err(Error::invalid(
            "time-series keys are derived from tags and time",
        ));
    }
    Schema::new(str_field(input, "name")?, series, cols, pk)
}
fn confirm(input: &J, name: &str, rev: u64) -> Result<()> {
    if uint(input, "expectedRevision")? != rev {
        return Err(Error::conflict());
    }
    if str_field(input, "confirmName")? != name {
        return Err(Error::invalid("name confirmation does not match"));
    }
    Ok(())
}
pub(super) fn command(s: &State, id: &Identity, op: &str, input: &J) -> Result<Command> {
    if !id.admin() {
        return Err(Error::forbidden());
    }
    match op {
        "createDatabase" => {
            let name = str_field(input, "name")?;
            if !id.visible(name) {
                return Err(Error::forbidden());
            }
            Ok(Command::new(name, s.index, vec![Change::CreateDatabase]))
        }
        "createTable" => {
            let db = database(s, id, str_field(input, "databaseId")?)?;
            if db.revision != uint(input, "expectedCatalogRevision")? {
                return Err(Error::conflict());
            }
            ddl::create(s, &db.name, make_schema(input)?)
        }
        "addColumn" | "createMeasurement" => {
            let raw = str_field(input, "tableId")?;
            if let Some((_, t)) = find_external(s, id, raw) {
                return Err(Error::new(
                    "25006",
                    format!("external table {} is read-only", t.schema.name),
                ));
            }
            let (db, t) = find_table(s, id, raw)?;
            let sc = &t.schema;
            if sc.revision != uint(input, "expectedTableRevision")? {
                return Err(Error::conflict());
            }
            if op == "addColumn" {
                let names = sc
                    .columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>();
                return ddl::add_column(s, &db.name, &sc.name, column(&input["column"], &names)?);
            }
            if input["retentionPolicy"]
                .as_str()
                .is_some_and(|s| s != "autogen")
            {
                return Err(Error::invalid("unknown retention policy"));
            }
            let map = |from: &J, key, s: &Schema| {
                items(from, key)?
                    .iter()
                    .map(|m| {
                        Ok(Mapping {
                            idx: s.index_id(str_field(m, "columnId")?)?,
                            alias: str_field(m, "alias")?.into(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            };
            let join = &input["lookup"];
            let join = if join.is_null() {
                None
            } else {
                let (other, t) = find_table(s, id, str_field(join, "tableId")?)?;
                if other.name != db.name {
                    return Err(Error::invalid("both tables must be in the same database"));
                }
                let lookup = &t.schema;
                if lookup.revision != uint(join, "expectedTableRevision")? {
                    return Err(Error::conflict());
                }
                Some(Join {
                    table: lookup.name.clone(),
                    on: items(join, "keys")?
                        .iter()
                        .map(|k| {
                            Ok((
                                sc.index_id(str_field(k, "columnId")?)?,
                                lookup.index_id(str_field(k, "lookupColumnId")?)?,
                            ))
                        })
                        .collect::<Result<_>>()?,
                    inner: !join["keepUnmatched"].as_bool().unwrap_or(true),
                    tags: map(join, "tags", lookup)?,
                })
            };
            ddl::create_view(
                s,
                &db.name,
                View {
                    id: format!("view-{}", uuid::Uuid::new_v4().simple()),
                    revision: 1,
                    table: sc.name.clone(),
                    name: str_field(input, "measurement")?.into(),
                    time: sc.index_id(str_field(input, "timeColumnId")?)?,
                    tags: map(input, "tags", sc)?,
                    fields: map(input, "fields", sc)?,
                    read_only: true,
                    join,
                },
            )
        }
        "dropDatabase" => {
            let db = database(s, id, str_field(input, "id")?)?;
            confirm(input, &db.name, db.revision)?;
            ddl::drop_database(s, &db.name)
        }
        "dropTable" => {
            let raw = str_field(input, "id")?;
            let (db, schema) = match find_external(s, id, raw) {
                Some((db, t)) => (db, &t.schema),
                None => {
                    let (db, t) = find_table(s, id, raw)?;
                    (db, &t.schema)
                }
            };
            confirm(input, &schema.name, schema.revision)?;
            ddl::drop_table(s, &db.name, &schema.name)
        }
        "dropMeasurement" => {
            let raw = str_field(input, "id")?;
            let (d, v) = s
                .databases
                .values()
                .filter(|d| id.visible(&d.name))
                .find_map(|d| d.views.values().find(|v| v.id == raw).map(|v| (d, v)))
                .ok_or_else(|| Error::missing(raw))?;
            confirm(input, &v.name, v.revision)?;
            ddl::drop_view(s, &d.name, &v.name)
        }
        _ => Err(Error::unsupported("unknown catalog command")),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Access;
    #[test]
    fn segment_pages_follow_table_visibility() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::initial("lab");
        let mut user = Identity {
            id: "reader".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        let cmd = crate::ingest::prepare(&state, "lab", "sensor v=1 0\nsensor v=2 86400", "s", 0)?;
        state.apply(&cmd, 1)?;
        let args = json!({"tableId": state.table("lab", "sensor")?.schema.id, "first": 1});
        assert_eq!(query(&state, &user, "segments", &args)?["totalCount"], "0");
        let (snapshot, _) = state.checkpoint(dir.path(), false)?;
        let page = query(&snapshot, &user, "segments", &args)?;
        assert_eq!(page["totalCount"], "2");
        assert_eq!(page["items"][0]["minTime"], crate::value::timestamp(0));
        assert_eq!(page["pageInfo"]["hasNextPage"], true);
        let mut next = args.clone();
        next["after"] = page["pageInfo"]["endCursor"].clone();
        let last = query(&snapshot, &user, "segments", &next)?;
        assert_eq!(last["pageInfo"]["hasNextPage"], false);
        assert_ne!(last["items"][0]["fileName"], page["items"][0]["fileName"]);
        assert_eq!(
            page["totalBytes"],
            snapshot.table("lab", "sensor")?.bytes().to_string()
        );
        // A cursor stays valid when the files change, but only for its own list.
        let gone = query(&state, &user, "segments", &next)?;
        assert_eq!(gone["items"], json!([]));
        assert_eq!(gone["pageInfo"]["hasNextPage"], false);
        for (op, within) in [("segments", json!("1970")), ("segmentGroups", J::Null)] {
            let mut other = next.clone();
            other["within"] = within;
            assert_eq!(
                query(&snapshot, &user, op, &other).unwrap_err().code,
                "STALE_CURSOR"
            );
        }
        // Both files are from January 1970, on different days.
        let mut within = args.clone();
        for (period, files) in [("1970", "2"), ("1970-01-02", "1"), ("1970-02", "0")] {
            within["within"] = json!(period);
            let page = query(&snapshot, &user, "segments", &within)?;
            assert_eq!(page["totalCount"], files, "{period}");
        }
        within["within"] = J::Null;
        for (period, name, files) in [
            (json!(null), "1970", "2"),
            (json!("1970"), "1970-01", "2"),
            (json!("1970-01"), "1970-01-01", "1"),
        ] {
            within["within"] = period;
            let found = query(&snapshot, &user, "segmentPeriods", &within)?;
            assert_eq!(found["periods"][0]["period"], name);
            assert_eq!(found["periods"][0]["fileCount"], files);
        }
        within["within"] = json!("1970-1");
        assert!(query(&snapshot, &user, "segments", &within).is_err());
        user.databases.clear();
        assert!(query(&snapshot, &user, "segments", &args).is_err());
        assert!(query(&snapshot, &user, "segmentPeriods", &args).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn influx_names_show_their_targets() -> Result<()> {
        use crate::sql::syntax::{self, Influx, Sql};
        let mut state = State::initial("lab");
        let mut user = Identity {
            id: "reader".into(),
            role: Access::Reader,
            databases: vec!["lab".into()],
        };
        for (i, sql) in [
            "CREATE INFLUX DATABASE a_alias ON DATABASE lab",
            "CREATE INFLUX DATABASE b_table ON TABLE plant_data",
            "CREATE INFLUX DATABASE c_query AS SELECT time, measurement, value FROM plant_data",
        ]
        .into_iter()
        .enumerate()
        {
            let Sql::CreateInflux(name, target) = syntax::one(sql)? else {
                panic!("{sql}");
            };
            assert_eq!(matches!(target, Influx::Query(_)), i == 2);
            let cmd = ddl::create_influx(&state, "lab", &name, &target).await?;
            state.apply(&cmd, i as u64 + 1)?;
        }
        let args = json!({"databaseId": "db-lab", "first": 2});
        let page = query(&state, &user, "influxDatabases", &args)?;
        let (alias, shared) = (&page["items"][0], &page["items"][1]);
        assert_eq!(alias["target"], "DATABASE");
        assert_eq!(alias["tableId"], J::Null);
        assert_eq!(shared["name"], "b_table");
        assert_eq!(shared["target"], "TABLE");
        assert_eq!(shared["readOnly"], false);
        assert_eq!(
            shared["tableId"],
            state.table("lab", "plant_data")?.schema.id
        );
        let mut next = args.clone();
        next["after"] = page["pageInfo"]["endCursor"].clone();
        let last = query(&state, &user, "influxDatabases", &next)?;
        assert_eq!(last["pageInfo"]["hasNextPage"], false);
        let mapped = &last["items"][0];
        assert_eq!(mapped["target"], "QUERY");
        assert_eq!(mapped["readOnly"], true);
        assert_eq!(mapped["relations"], json!(["plant_data"]));
        assert_eq!(mapped["columns"][0]["role"], "TIME");
        assert_eq!(mapped["columns"][2]["dataType"], "FLOAT64");
        user.databases = vec!["other".into()];
        assert!(query(&state, &user, "influxDatabases", &args).is_err());
        Ok(())
    }

    #[test]
    fn contract_examples() -> Result<()> {
        for spec in [
            include_str!("../../api/examples/telemetry.json"),
            include_str!("../../api/examples/series.json"),
        ] {
            let v: J = serde_json::from_str(spec).unwrap();
            let id = Identity {
                id: "lab".into(),
                role: Access::Admin,
                databases: vec![],
            };
            let mut s = State::initial("lab");
            let input = &v["input"];
            let cmd = command(&s, &id, "createTable", input)?;
            let info = s.apply(&cmd, 1)?;
            let entry = query(&s, &id, "table", &json!({"id":info.resource}))?;
            assert_eq!(entry["name"], input["name"]);
            assert_eq!(entry["columns"][3]["dataType"], "FLOAT64");
            if entry["kind"] == "RELATIONAL" {
                assert_eq!(
                    entry["columns"][3]["generatedJson"]["sourceColumnId"],
                    entry["columns"][2]["id"]
                )
            }
            assert_eq!(
                command(&s, &id, "createTable", input).unwrap_err().code,
                "40001"
            );
        }
        Ok(())
    }
}
