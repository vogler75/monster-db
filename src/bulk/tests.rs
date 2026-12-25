use super::*;
use crate::{engine::State, schema::Column, sql::query::select, value::Value as V};
use parquet::arrow::ArrowWriter;

fn fixture() -> (tempfile::TempDir, State) {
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
    for start in [0, 100, 200] {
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
                Arc::new(StringArray::from(vec!["A", "A", "B", "B"])),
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
async fn discovery_uses_persisted_series_and_keeps_real_time_boundaries() {
    let (_dir, mut state) = fixture();
    let table = state
        .databases
        .get_mut("lab")
        .unwrap()
        .tables
        .get_mut("readings")
        .unwrap();
    table.build_tags().unwrap();
    table.directory = Default::default();
    std::fs::remove_file(&table.runs.values().next().unwrap().block.path).unwrap();
    table.build_tags().unwrap();
    let db = state.database("lab").unwrap();
    let rows = select(db, "select distinct tag from readings", 10)
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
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
    let query = |q| {
        crate::influx::execute(
            &state,
            &id,
            "lab",
            q,
            &tokio_util::sync::CancellationToken::new(),
        )
        .unwrap()
    };
    let values = query(r#"SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE "type" = 'x'"#);
    assert_eq!(values[0][0].data.rows.len(), 2);
    let values = query(
        r#"SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE time >= 200 AND time < 203"#,
    );
    assert_eq!(values[0][0].data.rows.len(), 1);
    assert_eq!(values[0][0].data.rows[0][1].text(), Some("A"));
    assert!(
        select(db, "select distinct value from readings", 10)
            .await
            .is_err()
    );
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
    assert!(
        select(db, "select * from readings order by value desc limit 1", 10)
            .await
            .is_err()
    );
}
