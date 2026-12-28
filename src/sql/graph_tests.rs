use super::*;
use crate::{
    graph::edits::Edit,
    value::{self, Row},
};
use serde_json::{Value as J, json};

macro_rules! fixture {
    ($s:literal) => {
        include_str!(concat!("../../tests/graph/fixtures/", $s))
    };
}
async fn script(s: &mut Session, b: &Local, input: &str) -> Result<()> {
    for stmt in syntax::parse(input)? {
        s.execute(b, &stmt, &[]).await?;
    }
    Ok(())
}
async fn apply(b: &Local, mut edit: J) -> Result<J> {
    edit.as_object_mut().unwrap().remove("database");
    edit.as_object_mut().unwrap().remove("requestId");
    let e: Edit = serde_json::from_value(edit).unwrap();
    let state = b.read().await?;
    let (cmd, result) = e.plan(state.database("lab")?, state.index, value::now())?;
    b.commit(cmd).await?;
    Ok(result)
}
async fn home(b: &Local, s: &mut Session) -> Result<()> {
    script(s, b, fixture!("sources.sql")).await?;
    let mut first: J = serde_json::from_str(fixture!("home.json")).unwrap();
    first["signals"] = serde_json::from_str(fixture!("signals.json")).unwrap();
    apply(b, first).await?;
    apply(b, serde_json::from_str(fixture!("functions.json")).unwrap()).await?;
    apply(b, serde_json::from_str(fixture!("move.json")).unwrap()).await?;
    Ok(())
}
async fn query(s: &mut Session, b: &Local, statement: &str, p: &[&str]) -> Result<Vec<Row>> {
    let sql = syntax::one(statement)?;
    let (types, _) = s.describe(b, &sql, &[]).await?;
    assert_eq!(types.len(), p.len());
    let bound = p
        .iter()
        .zip(types)
        .map(|(value, k)| Ok((k, k.parse(value)?)))
        .collect::<Result<Vec<_>>>()?;
    Ok(s.execute(b, &sql, &bound).await?.rows)
}
#[tokio::test]
async fn mapped_plant() -> Result<()> {
    let (b, mut s, _) = setup();
    script(&mut s, &b, fixture!("plant.sql")).await?;
    script(&mut s, &b, fixture!("plant-data.sql")).await?;
    let depth = s.simple(&b, fixture!("depth.sql")).await?;
    assert_eq!(
        depth.rows,
        vec![vec![Value::Text("M".into()), Value::Int(2)]]
    );
    let power = s.simple(&b, fixture!("power.sql")).await?;
    assert_eq!(power.rows.len(), 1);
    assert_eq!(power.rows[0][3..], [Value::Int(1), Value::Float(10.)]);
    assert_eq!(
        s.simple(&b, "DROP TABLE links").await.unwrap_err().code,
        "2BP01"
    );
    for (a, e, n) in [
        ("T1", "-[e IS plant_link]->", 2),
        ("B", "<-[e]-", 1),
        ("B", "-[e]-", 2),
    ] {
        let text = format!(
            "SELECT * FROM GRAPH_TABLE (plant MATCH (a){e}(b) WHERE a.id='{a}' COLUMNS (b.id AS dst)) p"
        );
        assert_eq!(s.simple(&b, &text).await?.rows.len(), n);
    }
    let body = "SELECT * FROM GRAPH_TABLE (plant MATCH (a)-[e]->(b)-[f]->(c) WHERE a.id='T1' COLUMNS (c.id AS endpoint)) p";
    s.simple(&b, &format!("CREATE VIEW consumers AS {body}"))
        .await?;
    assert_eq!(s.simple(&b, "SELECT * FROM consumers").await?.rows.len(), 1);
    assert_eq!(
        s.simple(&b, "DROP PROPERTY GRAPH plant")
            .await
            .unwrap_err()
            .code,
        "2BP01"
    );
    s.simple(&b, "DROP VIEW consumers").await?;
    s.simple(&b, "DROP PROPERTY GRAPH plant").await?;
    assert_eq!(s.simple(&b, "SELECT * FROM assets").await?.rows.len(), 3);
    Ok(())
}
#[tokio::test]
async fn inventory_and_combined_samples() -> Result<()> {
    let (b, mut s, _) = setup();
    home(&b, &mut s).await?;
    for (ts, count) in [("2026-01-01T12:00:29Z", 3), ("2026-01-01T12:00:30Z", 1)] {
        let tags = query(&mut s, &b, fixture!("inventory.sql"), &["living", ts]).await?;
        assert_eq!(tags.len(), count);
        let devices = query(&mut s, &b, fixture!("devices.sql"), &["temp", ts]).await?;
        assert_eq!(devices.len(), 3);
    }
    let avg = query(
        &mut s,
        &b,
        fixture!("minute.sql"),
        &[
            "living",
            "temp",
            "2026-01-01T12:00:00Z",
            "2026-01-01T12:01:00Z",
        ],
    )
    .await?;
    assert_eq!(avg.len(), 1);
    assert_eq!(avg[0][1], Value::Text("t1".into()));
    assert_eq!(avg[0][4..], [Value::Int(1), Value::Float(20.)]);
    Ok(())
}
#[tokio::test]
async fn edit_persistence_and_conflicts() -> Result<()> {
    let (b, mut s, _) = setup();
    home(&b, &mut s).await?;
    let rev = |state: &State| {
        let db = state.database("lab").unwrap();
        crate::graph::edits::Registry::load(db)
            .unwrap()
            .graph_revision(db.graph("home").unwrap())
            .unwrap()
    };
    let snapshot = b.read().await?;
    let cycle = json!({"graphId":"home","expectedRevision":rev(&snapshot),
        "nodes":[{"id":"orphan","name":"Must roll back"}],"edges":[{"from":"kitchen","to":"house"}]});
    assert!(apply(&b, cycle).await.is_err());
    assert_eq!(snapshot.index, b.read().await?.index);
    assert!(
        apply(&b, serde_json::from_str(fixture!("move.json")).unwrap())
            .await
            .is_err()
    );
    let tmp = tempfile::tempdir().unwrap();
    let (_, image) = snapshot.checkpoint(tmp.path(), true)?;
    let restored = image.load(tmp.path())?;
    assert_eq!(rev(&restored), rev(&snapshot));
    *b.0.lock() = restored;
    assert_eq!(
        s.simple(&b, "SELECT * FROM monsterdb.signals")
            .await?
            .rows
            .len(),
        5
    );
    assert!(
        s.simple(&b, "DELETE FROM __mdb_graph_registry")
            .await
            .is_err()
    );
    s.simple(&b, "DROP PROPERTY GRAPH home").await?;
    assert_eq!(
        s.simple(&b, "SELECT * FROM monsterdb.signals")
            .await?
            .rows
            .len(),
        5
    );
    assert_eq!(s.simple(&b, "SELECT * FROM climate").await?.rows.len(), 4);
    Ok(())
}

fn reader() -> crate::auth::Identity {
    crate::auth::Identity {
        id: "tests".into(),
        role: crate::config::Access::Reader,
        databases: vec!["lab".into()],
    }
}
async fn template(s: &mut Session, b: &Local, t: &J) -> Result<Vec<Row>> {
    let sql = syntax::one(t["statement"].as_str().unwrap())?;
    let p = t["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            let k = Kind::from_name(v["dataType"].as_str().unwrap())?;
            Ok((k, k.parse(v["value"].as_str().unwrap())?))
        })
        .collect::<Result<Vec<_>>>()?;
    let hints = p.iter().map(|(k, _)| Some(*k)).collect::<Vec<_>>();
    assert!(
        crate::graph::optimize::detect(
            b.read().await?.database("lab")?,
            sql.statement().unwrap(),
            &p
        )
        .is_some(),
        "did not recognize {}",
        t["statement"]
    );
    s.describe(b, &sql, &hints).await?;
    Ok(s.execute(b, &sql, &p).await?.rows)
}
#[tokio::test]
async fn resolver_and_sql_agree() -> Result<()> {
    use crate::graph::resolve::read;
    let (b, mut s, _) = setup();
    home(&b, &mut s).await?;
    let state = b.read().await?;
    let resolve = |op: &str, a: &J| read(state.database("lab")?, &reader(), op, a, None);
    let mut args: J = serde_json::from_str(fixture!("resolve.json")).unwrap();
    let r = resolve("resolveGraphMeasurements", &args)?;
    assert_eq!(r["signalCount"], 1);
    assert_eq!(r["items"][0]["id"], "t1");
    assert_eq!(r["items"][0]["paths"].as_array().unwrap().len(), 2);
    for t in r["templates"].as_array().unwrap() {
        let rows = template(&mut s, &b, t).await?;
        assert_eq!(rows.len(), 1);
        if t["kind"] == "SAMPLES" {
            assert_eq!(rows[0][5], Value::Float(20.))
        } else {
            assert_eq!(rows[0][0], Value::Text("t1".into()))
        }
    }
    args["freezeAt"] = json!("2026-01-01T12:00:29Z");
    let r = resolve("resolveGraphMeasurements", &args)?;
    let rows = template(&mut s, &b, &r["templates"][1]).await?;
    assert_eq!(rows[0][5], Value::Float(21.));
    args["resultKind"] = json!("DEVICE");
    args["combine"] = json!("ANY");
    args["pageSize"] = json!(1);
    let r = resolve("resolveGraphMeasurements", &args)?;
    assert_eq!(r["deviceCount"], 4);
    assert_eq!(r["items"].as_array().unwrap().len(), 1);
    assert_eq!(template(&mut s, &b, &r["templates"][0]).await?.len(), 4);
    args["cursor"] = r["nextCursor"].clone();
    assert_ne!(
        resolve("resolveGraphMeasurements", &args)?["items"],
        r["items"]
    );
    args["combine"] = json!("ALL");
    assert!(resolve("resolveGraphMeasurements", &args).is_err());
    let find = resolve("graphNodes", &json!({"search":"temp sensors"}))?;
    assert_eq!(find["items"][0]["nodeId"], "temp");
    Ok(())
}

#[tokio::test]
async fn wire_types_and_invalid_patterns() -> Result<()> {
    let (b, mut s, _) = setup();
    script(&mut s, &b, fixture!("plant.sql")).await?;
    script(&mut s, &b, fixture!("plant-data.sql")).await?;
    let text = "SELECT * FROM GRAPH_TABLE(plant MATCH (a)-[e WHERE e.valid_from <= $1]->(b) WHERE a.id = $2 COLUMNS(e.valid_from AS began, b.id AS endpoint)) AS walk WHERE began <= $3";
    let (args, fields) = s.describe(&b, &syntax::one(text)?, &[]).await?;
    assert_eq!(args, [Kind::Time, Kind::Text, Kind::Time]);
    assert_eq!(
        fields.iter().map(|c| c.kind).collect::<Vec<_>>(),
        [Kind::Time, Kind::Text]
    );
    let instant = "2026-12-24T12:00:00Z";
    assert_eq!(
        query(&mut s, &b, text, &[instant, "T1", instant])
            .await?
            .len(),
        2
    );
    assert!(
        query(&mut s, &b, text, &[instant, "T1' OR true --", instant])
            .await?
            .is_empty()
    );
    assert!(
        query(&mut s, &b, text, &[instant, "missing", instant])
            .await?
            .is_empty()
    );
    let base = "SELECT * FROM GRAPH_TABLE(plant MATCH (a IS asset)-[e IS plant_link]->{1,2}(b) WHERE a.id='T1' COLUMNS(b.id AS endpoint, count(e.id) AS hops)) AS p";
    for (from, to) in [
        ("asset", "bad"),
        ("plant_link", "SUPPLIES"),
        ("b.id", "b.properties"),
        ("b.id", "unknown.id"),
        ("b.id", "e.id"),
        ("count(e.id)", "avg(e.id)"),
        ("count(e.id)", "count(b.id)"),
        ("{1,2}", "{0,2}"),
        ("{1,2}", "{1,33}"),
        ("{1,2}", "{3,2}"),
        ("{1,2}", "{2,}"),
        ("{1,2}", "+"),
        ("{1,2}", "*"),
        ("plant MATCH", "other MATCH"),
        ("a.id='T1'", "a.id=1"),
        ("a.id='T1'", "a.id='T1' OR a.id='B'"),
        ("AS hops", "AS endpoint"),
        ("b.id", "b.secret"),
        ("a.id", "a.hidden"),
        ("a IS asset", "a IS $1"),
    ] {
        let invalid = base.replace(from, to);
        assert!(s.simple(&b, &invalid).await.is_err(), "{invalid}");
    }
    for test in [
        base.replace("{1,2}", "*"),
        base.replace("b.id", "b.not_a_property"),
    ] {
        let text = test.replace("FROM GRAPH", "FROM\n   GRAPH");
        let err = s.simple(&b, &text).await.unwrap_err();
        assert!(
            err.message.contains("GRAPH_TABLE at line 2, column 4"),
            "{}",
            err.message
        );
    }
    let syntax::Sql::CreateSqlView(v) = syntax::one(&format!("CREATE VIEW x AS {base}"))? else {
        panic!("view")
    };
    assert!(v.sql.contains("GRAPH_TABLE") && !v.sql.contains("__mdb_pgq"));
    assert_eq!(
        s.simple(&b, &v.sql).await?.rows,
        s.simple(&b, base).await?.rows
    );
    let (_, suffix) = fixture!("plant.sql")
        .split_once("CREATE PROPERTY GRAPH plant")
        .unwrap();
    let ddl = format!("CREATE PROPERTY GRAPH invalid{suffix}");
    for (a, e) in [
        ("assets KEY (id)", "assets KEY (name)"),
        ("links KEY (id)", "links KEY (src)"),
        ("SOURCE KEY (src)", "SOURCE KEY (valid_to)"),
        ("REFERENCES assets (id)", "REFERENCES assets (kind)"),
        ("valid_from, valid_to", "valid_to"),
        ("kind, name", "kind, missing"),
        ("src) REFERENCES", "not_there) REFERENCES"),
    ] {
        assert!(s.simple(&b, &ddl.replace(a, e)).await.is_err(), "{e}");
    }
    let mut ro = Session::for_identity("lab", &reader());
    assert!(ro.simple(&b, &ddl).await.is_err());
    assert!(ro.simple(&b, "DROP PROPERTY GRAPH plant").await.is_err());
    let actual = ro
        .simple(&b, "SELECT name FROM monsterdb.property_graphs")
        .await?;
    assert_eq!(actual.rows, vec![vec![Value::Text("plant".into())]]);
    Ok(())
}

#[tokio::test]
async fn mapped_trees_and_catalog_guards() -> Result<()> {
    let (b, mut s, _) = setup();
    for prefix in ["home", "function"] {
        script(&mut s,&b,&format!("CREATE TABLE {prefix}_nodes(id TEXT PRIMARY KEY, name TEXT, kind TEXT, signal_id TEXT);
             CREATE TABLE {prefix}_links(id TEXT PRIMARY KEY, src TEXT,dst TEXT,valid_from TIMESTAMPTZ,valid_to TIMESTAMPTZ);
             INSERT INTO {prefix}_nodes VALUES ('r','Group','ROOM',NULL),('n','Thermometer','SIGNAL','s');
             INSERT INTO {prefix}_links VALUES ('x','r','n','2026-01-01T00:00:00Z',NULL);")).await?;
    }
    script(&mut s, &b, fixture!("trees.sql")).await?;
    for (graph, label) in [("home", "placement"), ("functions", "classification")] {
        let sql = format!(
            "SELECT * FROM GRAPH_TABLE(\"{graph}\" MATCH (a IS entity)-[l IS {label}]->(z) WHERE a.id = 'r' COLUMNS(z.signal_id AS \"Power.kW\")) alias"
        );
        assert_eq!(
            s.simple(&b, &sql).await?.rows,
            vec![vec![Value::Text("s".into())]]
        );
        s.simple(&b, &format!("DROP PROPERTY GRAPH \"{graph}\""))
            .await?;
    }
    home(&b, &mut s).await?;
    for q in [
        "SELECT * FROM __mdb_graph_registry",
        "SELECT * FROM public.__mdb_graph_registry",
        "CREATE VIEW leak AS SELECT * FROM __mdb_graph_registry",
        "DELETE FROM __mdb_graph_registry",
        "UPDATE __mdb_graph_registry SET record = 'no'",
        "DROP TABLE __mdb_graph_registry",
    ] {
        assert!(s.simple(&b, q).await.is_err(), "{q}");
    }
    let q = "SELECT table_name FROM information_schema.tables WHERE table_name = '__mdb_graph_registry'";
    assert!(s.simple(&b, q).await?.rows.is_empty());
    let rev =
        |state: &State| crate::graph::resolve::revision(state.database("lab").unwrap()).unwrap();
    let before = rev(b.read().await?.as_ref());
    s.simple(
        &b,
        "INSERT INTO climate VALUES ('2026-01-01T13:00:00Z','D1',30,20)",
    )
    .await?;
    assert_eq!(
        rev(b.read().await?.as_ref()),
        before,
        "a sample does not change topology"
    );
    Ok(())
}

#[test]
fn legacy_checkpoint_and_receipt_arrays() {
    use crate::engine::DatabaseImage;
    let old = (1_u64, Some("t".to_string()), Some(3_u64), 7_u64);
    let bytes = rmp_serde::to_vec(&old).unwrap();
    let legacy: Applied = rmp_serde::from_slice(&bytes).unwrap();
    assert_eq!(legacy.graph, None);
    assert_eq!(rmp_serde::to_vec(&legacy).unwrap(), bytes);
    let batch = crate::active::BatchId {
        writer: 1,
        sequence: 20,
        digest: "old-batch".into(),
        copies: 1,
    };
    let old_batch = rmp_serde::to_vec(&(old.0, old.1, old.2, old.3, Some(&batch))).unwrap();
    let dual: Applied = rmp_serde::from_slice(&old_batch).unwrap();
    assert_eq!(dual.batch.as_ref(), Some(&batch));
    assert_eq!(rmp_serde::to_vec(&dual).unwrap(), old_batch);
    for base in [legacy, dual] {
        let report = Applied {
            graph: Some("graph".into()),
            ..base
        };
        let encoded = rmp_serde::to_vec(&report).unwrap();
        assert_eq!(rmp_serde::from_slice::<Applied>(&encoded).unwrap(), report);
    }
    let dir = tempfile::tempdir().unwrap();
    let (_, mut image) = State::initial("lab").checkpoint(dir.path(), false).unwrap();
    let d = image.databases.pop().unwrap();
    let original = (d.name, d.revision, d.tables, d.views, d.influx, d.sql_views);
    let old = rmp_serde::to_vec(&original).unwrap();
    let db: DatabaseImage = rmp_serde::from_slice(&old).unwrap();
    assert!(db.graphs.is_empty());
    assert_eq!(rmp_serde::to_vec(&db).unwrap(), old);
}
