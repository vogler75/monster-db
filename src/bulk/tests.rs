use super::*;
use crate::{engine::State, schema::Column, sql::query::select, value::Value as V};
use crate::{schema::Role, value::Kind};
use datafusion::arrow::array::Float64Array;
use parquet::arrow::ArrowWriter;

#[test]
fn generated_fields_are_verified_without_rewriting_history() {
    let mut field = Column::new("observed", Kind::I64, Role::Field);
    field.generated = Some(crate::schema::Projection {
        source: 0,
        path: "$.v".into(),
        error_on_empty: false,
        error_on_error: true,
    });
    let schema = Schema::new(
        "samples",
        true,
        vec![
            Column::new("doc", Kind::Jsonb, Role::Field),
            field,
            Column::new("received", Kind::Time, Role::Field),
            Column::new("at", Kind::Time, Role::Time),
        ],
        vec![],
    )
    .unwrap();
    let encode = |doc: &str, observed: Option<i64>| {
        let fields = Arc::new(arrow_schema::Schema::new(
            schema
                .columns
                .iter()
                .map(|c| columnar::arrow_field(c, false))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(vec![None, Some(doc)])),
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    None, observed,
                ])),
                Arc::new(TimestampNanosecondArray::from(vec![-100, 800]).with_timezone("UTC")),
                Arc::new(TimestampNanosecondArray::from(vec![4, 2]).with_timezone("UTC")),
            ],
        )
        .unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, fields, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(bytes)
    };
    let good = encode(r#"{"v":7}"#, Some(7));
    let upload = validate(&schema, good.clone()).unwrap();
    assert_eq!(upload.data, good);
    assert_eq!((upload.meta.start, upload.meta.end), (2, 4));
    validate(&schema, encode("{}", None)).unwrap();
    for (doc, value, column) in [
        ("{}", Some(1), "observed"),
        (r#"{"v":7}"#, None, "observed"),
        (r#"{"v":7}"#, Some(8), "observed"),
        (r#"{ "v":7 }"#, Some(7), "doc"),
        ("{", None, "doc"),
    ] {
        let err = validate(&schema, encode(doc, value)).unwrap_err();
        assert!(
            err.message.contains("row 2") && err.message.contains(column),
            "{}",
            err.message
        );
    }
}

#[tokio::test]
async fn arbitrary_column_order_and_nullable_tags() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(
        "other",
        true,
        vec![
            Column::new("volts", Kind::I64, Role::Field),
            Column::new("stamp", Kind::Time, Role::Time),
            Column::new("device", Kind::Text, Role::Tag),
        ],
        vec![],
    )
    .unwrap();
    let encode = |labels: Vec<Option<&str>>| {
        let fields = Arc::new(arrow_schema::Schema::new(
            schema
                .columns
                .iter()
                .map(|c| columnar::arrow_field(c, false))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            fields.clone(),
            vec![
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![12, 13, 14])),
                Arc::new(TimestampNanosecondArray::from(vec![9, 1, 1]).with_timezone("UTC")),
                Arc::new(StringArray::from(labels)),
            ],
        )
        .unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, fields, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        validate(&schema, bytes.into())
    };
    assert!(encode(vec![None, Some("a"), Some("a")]).is_err());
    let mut m = encode(vec![Some("a"), Some("b"), None]).unwrap();
    m.meta.version = 1;
    let mut t = Table::new(schema);
    std::fs::write(m.meta.segment.path(dir.path()).unwrap(), m.data).unwrap();
    let block = Block::open(dir.path(), m.meta.segment.clone()).unwrap();
    t.attach(m.meta, block).unwrap();
    t.build_tags(|_| {}).unwrap();
    let mut tags = vec![];
    t.visit_tags(&Filter::default(), &[2], |rows| {
        tags.extend(rows);
        Ok(true)
    })
    .unwrap();
    assert_eq!(tags.len(), 3);
    assert!(tags.contains(&vec![V::Null]));
    let mut found = vec![];
    t.visit(
        &Filter {
            start: 2,
            ..Default::default()
        },
        &[0],
        |rows| {
            found.extend(rows);
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(found, vec![vec![V::Int(12)]]);
}

fn fixture() -> (tempfile::TempDir, State) {
    tagged([["A", "A", "B", "B"]; 3])
}
/// Three sealed files, each with four rows of the given tags.
fn tagged(tags: [[&str; 4]; 3]) -> (tempfile::TempDir, State) {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(
        "readings",
        true,
        vec![
            Column::new("time", Kind::Time, Role::Time),
            Column::new("tag", Kind::Text, Role::Tag).required(),
            Column::new("type", Kind::Text, Role::Tag).required(),
            Column::new("occurrence", Kind::Text, Role::Tag).required(),
            Column::new("value", Kind::F64, Role::Field),
        ],
        vec![],
    )
    .unwrap();
    let mut t = Table::new(schema);
    let fields = Arc::new(arrow_schema::Schema::new(
        t.schema
            .columns
            .iter()
            .map(|c| columnar::arrow_field(c, false))
            .collect::<Vec<_>>(),
    ));
    for (start, tags) in [0, 100, 200].into_iter().zip(tags) {
        let batch = RecordBatch::try_new(
            fields.clone(),
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(vec![
                        start + 1,
                        start + 9,
                        start + 3,
                        start + 9,
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(StringArray::from(tags.to_vec())),
                Arc::new(StringArray::from(vec!["x"; 4])),
                Arc::new(StringArray::from(vec!["1"; 4])),
                Arc::new(Float64Array::from(vec![1., 2., 3., 4.])),
            ],
        )
        .unwrap();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, fields.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut m = validate(&t.schema, bytes.into()).unwrap();
        m.meta.version = start as u64 + 1;
        std::fs::write(m.meta.segment.path(dir.path()).unwrap(), m.data).unwrap();
        let block = Block::open(dir.path(), m.meta.segment.clone()).unwrap();
        t.attach(m.meta, block).unwrap();
    }
    let mut state = State::initial("lab");
    let db = state.databases.get_mut("lab").unwrap();
    db.views
        .insert("readings".into(), crate::schema::View::native(&t.schema));
    db.tables.insert("readings".into(), t);
    (dir, state)
}

#[tokio::test]
async fn count_includes_bulk_and_live_points_after_restore() {
    let (dir, mut state) = fixture();
    state.index = 201;
    let db = state.databases.get_mut("lab").unwrap();
    let table = db.tables.get_mut("readings").unwrap();
    let row = vec![
        V::Time(400),
        V::Text("A".into()),
        V::Text("x".into()),
        V::Text("1".into()),
        V::Float(5.),
    ];
    let key = table.schema.key(&row).unwrap();
    table.put(&key, Some(Arc::new(row.clone())), 202).unwrap();
    table.put(&key, Some(Arc::new(row)), 203).unwrap();
    state.index = 203;
    let restored = state
        .checkpoint(dir.path(), true)
        .unwrap()
        .1
        .load(dir.path())
        .unwrap();
    for s in [&state, &restored] {
        let db = s.database("lab").unwrap();
        assert_eq!(
            select(db, "select count(*) from readings", 1)
                .await
                .unwrap()
                .rows[0],
            [V::Int(13)]
        );
        assert_eq!(
            select(db, "select count(*) from readings where tag='B'", 1)
                .await
                .unwrap()
                .rows[0],
            [V::Int(6)]
        );
    }
}
#[tokio::test]
async fn discovery_uses_persisted_series_and_keeps_real_time_boundaries() {
    let (_dir, mut state) = fixture();
    let table = state
        .databases
        .get_mut("lab")
        .unwrap()
        .tables
        .get_mut("readings")
        .unwrap();
    let mut progress = Vec::new();
    table.build_tags(|done| progress.push(done)).unwrap();
    assert_eq!(progress, [0, 1, 2, 3]);
    table.directory = Default::default();
    std::fs::remove_file(&table.runs.values().next().unwrap().block.path).unwrap();
    table
        .build_tags(|_| panic!("a cache hit must not report a rebuild"))
        .unwrap();
    let db = state.database("lab").unwrap();
    let rows = select(db, "select distinct tag from readings", 10)
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
    // The SCADA source picker labels the result "name". The missing first
    // file proves that table discovery still uses only the tag directory.
    let alias = select(
        db,
        "select distinct tag as name from readings order by 1 limit 1000",
        1000,
    )
    .await
    .unwrap();
    assert_eq!(alias.fields[0].name, "name");
    assert_eq!(
        alias.rows,
        vec![vec![V::Text("A".into())], vec![V::Text("B".into())]]
    );
    // Aliasing an actual field to the name of a tag must not enable the shortcut.
    assert!(
        select(db, "select distinct value as tag from readings", 10)
            .await
            .is_err()
    );
    let rows = select(
        db,
        "select distinct tag, occurrence from readings r order by tag limit 1",
        10,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(rows[0][0].text(), Some("A"));
    let id = crate::auth::Identity {
        id: "test".into(),
        role: crate::config::Access::Reader,
        databases: vec!["lab".into()],
    };
    let query = async |q: &str| {
        crate::influx::execute(
            &state,
            &id,
            "lab",
            q,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
    };
    let values =
        query(r#"SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE "type" = 'x'"#).await;
    assert_eq!(values[0][0].data.rows.len(), 2);
    let values = query(
        r#"SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE time >= 200 AND time < 203"#,
    )
    .await;
    assert_eq!(values[0][0].data.rows.len(), 1);
    assert_eq!(values[0][0].data.rows[0][1].text(), Some("A"));
    assert!(
        select(db, "select distinct value from readings", 10)
            .await
            .is_err()
    );
}

/// Tag filters open only the files that the directory lists for their series.
#[tokio::test]
async fn tag_filters_skip_files_without_the_tag() {
    let (_dir, mut state) = tagged([
        ["A", "A", "B", "B"],
        ["A", "A", "C", "C"],
        ["A", "A", "C", "C"],
    ]);
    let id = crate::auth::Identity {
        id: "test".into(),
        role: crate::config::Access::Reader,
        databases: vec!["lab".into()],
    };
    // Only the first file has the tag B, and none has Z.
    let sql = [
        "select time, value from readings where tag='B' order by time desc limit 1",
        "select time, value from readings where tag='B' order by time desc limit 9",
        "select time, value from readings where tag='B' order by time limit 1 offset 1",
        "select time, value from readings where tag='B' and type='x' order by time",
        "select count(*), sum(value) from readings where tag='B' and value > 3",
        "select count(*), sum(value) from readings where tag in ('B','Z')",
        "select count(*), sum(value) from readings where tag like 'B%'",
        "select time from readings where tag='Z' order by time desc limit 1",
        "select time from readings where tag='A' and type='missing'",
        "select time, value from readings where tag='B' and value is not null order by time desc limit 1",
        "select time, value from readings where tag='B' and value < 4 order by time desc limit 1",
        "select time, value from readings where tag in ('B','Z') order by time desc limit 2",
        "select time from readings where tag='Z' and value is not null order by time desc limit 1",
    ];
    let influx = [
        r#"SELECT last(value) FROM readings WHERE "tag" = 'B'"#,
        r#"SELECT count(value) FROM readings WHERE "tag" =~ /^B/"#,
    ];
    let ask = async |state: &State| {
        let db = state.database("lab").unwrap();
        let mut out = vec![];
        for text in sql {
            out.push(select(db, text, 100).await.map(|o| o.rows));
        }
        for text in influx {
            let cancel = tokio_util::sync::CancellationToken::new();
            out.push(
                crate::influx::execute(state, &id, "lab", text, &cancel)
                    .await
                    .map(|r| r[0].iter().flat_map(|s| s.data.rows.clone()).collect()),
            );
        }
        out
    };
    let readings = |state: &mut State| {
        let db = state.databases.get_mut("lab").unwrap();
        db.tables.get("readings").unwrap().clone()
    };
    // A live row of the same tag is newer than all files.
    let db = state.databases.get_mut("lab").unwrap();
    let table = db.tables.get_mut("readings").unwrap();
    let row = [V::Time(400), V::Text("B".into()), V::Text("x".into())]
        .into_iter()
        .chain([V::Text("1".into()), V::Float(5.)])
        .collect::<Vec<_>>();
    let key = table.schema.key(&row).unwrap();
    table.put(&key, Some(Arc::new(row)), 1000).unwrap();

    let expected = ask(&state)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(expected[0], [[V::Time(400), V::Float(5.)]]);
    assert_eq!(expected[1].len(), 3);
    assert_eq!(expected[5], [[V::Int(3), V::Float(12.)]]);
    assert!(expected[7].is_empty() && expected[8].is_empty());

    let table = readings(&mut state);
    table.build_tags(|_| {}).unwrap();
    let holding = |re: &str, positive| {
        let f = Filter {
            patterns: vec![(1, regex::Regex::new(re).unwrap(), positive)],
            ..Filter::default()
        };
        let mut runs = Vec::from_iter(table.runs_holding(&f).unwrap());
        runs.sort_unstable();
        runs
    };
    assert_eq!(holding("B", true), [1]);
    assert_eq!(holding("A|C", false), [1]);
    assert_eq!(holding("A|B", false), [101, 201]);
    assert!(holding("A|B|C", false).is_empty());
    for run in table.runs.values().skip(1) {
        std::fs::remove_file(&run.block.path).unwrap();
    }
    let found = ask(&state).await;
    let failed = found
        .iter()
        .enumerate()
        .filter_map(|(i, r)| r.as_ref().err().map(|e| (i, e)))
        .collect::<Vec<_>>();
    assert!(
        failed.is_empty(),
        "opened a file without the tag: {failed:?}"
    );
    for (i, rows) in found.into_iter().enumerate() {
        assert_eq!(rows.unwrap(), expected[i], "query {i}");
    }
    for (query, read, skipped) in [
        ("where tag='B'", 1, 2),
        ("where tag='B' order by time limit 1 offset 1", 1, 2),
        ("where tag='B' order by time desc limit 1", 0, 3),
        ("where tag='Z'", 0, 3),
    ] {
        let db = state.database("lab").unwrap();
        let sql = format!("explain analyze select time, value from readings {query}");
        let rows = select(db, &sql, 10).await.unwrap().rows;
        let plan = rows[0][1].text().unwrap();
        for metric in [
            format!("imported_files_read={read}"),
            format!("imported_files_skipped={skipped}"),
        ] {
            assert!(plan.contains(&metric), "{query}: {plan}");
        }
    }
    // Without a directory every file counts, so the missing ones are noticed.
    let db = state.databases.get_mut("lab").unwrap();
    db.tables.get_mut("readings").unwrap().directory = Default::default();
    // Two queries need none of them. A live row answers the first one, and the
    // oldest file has enough rows for the ascending one.
    let found = ask(&state).await;
    let answered = (0..found.len())
        .filter(|&i| found[i].is_ok())
        .collect::<Vec<_>>();
    assert_eq!(answered, [0, 2]);
    for i in answered {
        assert_eq!(found[i].as_ref().unwrap(), &expected[i]);
    }
}

/// Files from before a tag was added hold none of its values.
#[tokio::test]
async fn a_later_tag_skips_older_files() {
    use crate::sql::{ddl, syntax};
    let (_dir, mut state) = tagged([
        ["A", "A", "B", "B"],
        ["A", "A", "C", "C"],
        ["A", "A", "C", "C"],
    ]);
    let sql = syntax::one("ALTER TABLE readings ADD TAG COLUMN area").unwrap();
    let cmd = ddl::prepare(&state, "lab", &sql).unwrap().1.unwrap();
    let index = state.index + 1;
    state.apply(&cmd, index).unwrap();
    let table = &state.databases["lab"].tables["readings"];
    table.build_tags(|_| {}).unwrap();
    for run in table.runs.values().skip(1) {
        std::fs::remove_file(&run.block.path).unwrap();
    }
    let db = state.database("lab").unwrap();
    for (filter, times) in [
        ("area='north'", vec![]),
        ("area in ('north','south')", vec![]),
        ("area='north' and value is not null", vec![]),
        ("tag='B'", vec![9]),
        ("tag='B' and area is null", vec![9]),
    ] {
        let sql = format!("select time from readings where {filter} order by time desc limit 1");
        let rows = select(db, &sql, 10).await.unwrap().rows;
        let times = times
            .into_iter()
            .map(|t| vec![V::Time(t)])
            .collect::<Vec<_>>();
        assert_eq!(rows, times, "{filter}");
    }
}

#[tokio::test]
async fn time_limit_skips_unrelated_segments_and_preserves_ties() {
    let (_dir, state) = fixture();
    let db = state.database("lab").unwrap();
    let rows = select(
        db,
        "select * from readings order by time asc limit 2 offset 3",
        10,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(
        (rows[0][0].clone(), rows[1][0].clone()),
        (V::Time(9), V::Time(101))
    );
    let old = db.table("readings").unwrap().runs.values().next().unwrap();
    std::fs::remove_file(&old.block.path).unwrap();
    let rows = select(
        db,
        "select * from readings r order by time desc limit 5",
        10,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(
        rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        [209, 209, 203, 201, 109].map(V::Time)
    );
    let rows = select(
        db,
        "select * from readings where tag='B' order by time desc limit 2",
        10,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(rows[1][0], V::Time(203));
    let rows = select(
        db,
        "select * from readings order by time desc, tag desc limit 1",
        10,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(rows[0][1].text(), Some("B"));
    // A window over other plans does not open the missing old file either.
    for text in [
        "select r.time as t from readings r order by t desc limit 2",
        "select r.time from readings r join (select distinct tag from readings \
         where time > timestamp '1970-01-01T00:00:00.000000200Z') g on g.tag = r.tag \
         order by r.time desc limit 2",
    ] {
        let rows = select(db, text, 10).await.unwrap().rows;
        assert_eq!(rows, [[V::Time(209)], [V::Time(209)]], "{text}");
    }
    assert!(
        select(db, "select * from readings order by value desc limit 1", 10)
            .await
            .is_err()
    );
}

/// The same questions over sealed files, answered by the joined measurement
/// and by a join written out in SQL.
#[tokio::test]
async fn joined_measurement_reads_sealed_files() {
    use crate::sql::{ddl, syntax};
    let (_dir, mut state) = fixture();
    let table = &state.databases["lab"].tables["readings"];
    table.build_tags(|_| {}).unwrap();
    for sql in [
        "CREATE TABLE sensors(name TEXT PRIMARY KEY, site TEXT)",
        "CREATE MEASUREMENT plant ON readings LEFT JOIN sensors ON name=tag TAGS(site) FIELDS(value)",
    ] {
        let sql = syntax::one(sql).unwrap();
        let cmd = ddl::prepare(&state, "lab", &sql).unwrap().1.unwrap();
        let index = state.index + 1;
        state.apply(&cmd, index).unwrap();
    }
    let sensors = state
        .databases
        .get_mut("lab")
        .unwrap()
        .tables
        .get_mut("sensors")
        .unwrap();
    let row = vec![V::Text("B".into()), V::Text("north".into())];
    let key = sensors.schema.key(&row).unwrap();
    sensors.put(&key, Some(Arc::new(row)), 1000).unwrap();
    let db = state.database("lab").unwrap();
    // The scan reads only the listed tags. A computed tag hides them from it.
    for list in ["'A','B'", "'B','missing'", "'A','B','C','D','E'"] {
        let ask = async |tag: &str| {
            let sql = format!(
                "SELECT count(*), sum(value) FROM readings WHERE {tag} IN ({list}) AND time > '1970-01-01T00:00:00.000000002Z'"
            );
            select(db, &sql, 10).await.unwrap().rows
        };
        let rows = ask("tag").await;
        assert_eq!(rows, ask("concat(tag, '')").await, "{list}");
        assert_ne!(rows[0][0], V::Int(0), "{list}");
    }
    let join = "(SELECT r.*, s.site FROM readings r LEFT JOIN sensors s ON s.name=r.tag) q";
    for (columns, rest) in [
        ("count(*)", ""),
        ("count(*), sum(value)", "WHERE site='north'"),
        ("count(*), sum(value)", "WHERE site='south'"),
        ("count(*), sum(value)", "WHERE site IS NULL AND tag<>'B'"),
        (
            "site, count(*), sum(value)",
            "GROUP BY site ORDER BY site NULLS LAST",
        ),
        ("DISTINCT site", "ORDER BY site NULLS LAST"),
        ("DISTINCT tag, site", "ORDER BY tag"),
        ("DISTINCT tag", "ORDER BY tag"),
        (
            "time, tag, site, value",
            "WHERE tag='B' ORDER BY time DESC, value LIMIT 3",
        ),
        (
            "time, tag, site, value",
            "WHERE site='north' ORDER BY time DESC, value LIMIT 3",
        ),
        (
            "time, tag, site, value",
            "ORDER BY time, value LIMIT 5 OFFSET 2",
        ),
    ] {
        let ask = async |from: &str| {
            select(db, &format!("SELECT {columns} FROM {from} {rest}"), 100)
                .await
                .unwrap()
                .rows
        };
        assert_eq!(ask("plant").await, ask(join).await, "{columns} {rest}");
    }
    let id = crate::auth::Identity {
        id: "test".into(),
        role: crate::config::Access::Reader,
        databases: vec!["lab".into()],
    };
    let query = async |q: &str| {
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut out = crate::influx::execute(&state, &id, "lab", q, &cancel)
            .await
            .unwrap();
        out.remove(0)
            .into_iter()
            .flat_map(|s| s.data.rows)
            .collect::<Vec<_>>()
    };
    // The first file ends at 9, so the range cuts through the second one.
    let site = r#"SHOW TAG VALUES FROM "plant" WITH KEY = "site""#;
    assert_eq!(query(site).await.len(), 1);
    assert_eq!(
        query(&format!("{site} WHERE time < 103")).await.len(),
        1,
        "B has points in the first file"
    );
    assert!(
        query(&format!("{site} WHERE time >= 101 AND time < 103"))
            .await
            .is_empty()
    );
    let tag = r#"SHOW TAG VALUES FROM "plant" WITH KEY = "tag" WHERE "site"='north'"#;
    assert_eq!(query(tag).await[0][1], V::Text("B".into()));
    // Newest rows never open an older file, as on the time series itself.
    let old = &db.table("readings").unwrap().runs.values().next().unwrap();
    std::fs::remove_file(&old.block.path).unwrap();
    let rows = select(
        db,
        "SELECT time, tag, site FROM plant ORDER BY time DESC LIMIT 2",
        9,
    )
    .await
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 2);
}
