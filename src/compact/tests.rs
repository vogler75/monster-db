//! Fewer files must never change a stored row, an upload or a later write.
use super::*;
use crate::{
    engine::{Change, Command, Mutation},
    ingest,
    replication::machine::tests::manifest,
    schema::{Column, Role, Schema},
    table::Filter,
    value::{Kind, Value},
};
use datafusion::arrow::{
    array::{Float64Array, RecordBatch, StringArray, TimestampNanosecondArray},
    datatypes::Schema as ArrowSchema,
};
use parquet::arrow::ArrowWriter;

const SECOND: i64 = 1_000_000_000;

fn table(s: &State) -> &Table {
    s.table("lab", "m").unwrap()
}
fn write(s: &mut State, lines: &str) {
    let cmd = ingest::prepare(s, "lab", lines, "s", 0).unwrap();
    s.apply(&cmd, s.index + 1).unwrap();
}
fn save(s: &mut State, dir: &Path) {
    *s = s.checkpoint(dir, false).unwrap().0;
}
fn change(s: &mut State, change: Change) -> Result<u64> {
    let cmd = Command::new("lab", s.index, vec![change]);
    s.apply(&cmd, s.index + 1).map(|a| a.affected)
}
fn rows(s: &State) -> Vec<Vec<Value>> {
    let t = table(s);
    t.scan(&Filter::default(), &t.columns()).unwrap()
}
fn delete(s: &mut State, row: &[Value]) {
    let schema = &table(s).schema;
    let key = schema.key(row).unwrap();
    let write = Change::write(schema, vec![Mutation { key, row: None }]);
    change(s, write).unwrap();
}
fn purge(s: &mut State, before: i64) -> u64 {
    let schema = &table(s).schema;
    let purge = Change::Purge {
        table: "m".into(),
        id: schema.id.clone(),
        revision: schema.revision,
        before,
    };
    change(s, purge).unwrap()
}
fn choose(s: &State, mode: Mode) -> Plan {
    plan(s, table(s), mode, None, 100).unwrap()
}
/// Write the file of one group, as a job does beside other work.
fn work(s: &State, group: &Group, dir: &Path) -> Done {
    let order = Order {
        database: "lab".into(),
        table: "m".into(),
        id: table(s).schema.id.clone(),
        installed: 0,
        groups: vec![],
    };
    let step = |_, _| Ok(());
    let output = match pin(s, &order, group).unwrap().0 {
        Pinned::Runs(job) => Output::Runs(job.run(dir, &step).unwrap()),
        Pinned::Files(job) => Output::Files(job.run(dir, &step).unwrap().ok().unwrap()),
    };
    Done {
        database: order.database,
        table: order.table,
        installed: 0,
        output,
        settled: AtomicU8::new(0),
    }
}
fn paths(s: &State) -> std::collections::BTreeSet<PathBuf> {
    s.files().map(|b| b.path.clone()).collect()
}
/// What a restart reads from this checkpoint.
fn reopen(s: &State, dir: &Path) -> State {
    let (_, image) = s.checkpoint(dir, false).unwrap();
    let record = manifest("test", image).encode().unwrap();
    let manifest = crate::replication::machine::Manifest::decode(&record).unwrap();
    manifest.image.load(dir).unwrap()
}

/// Five checkpoints of one day with replaced and deleted points.
fn fragmented(dir: &Path) -> State {
    let mut s = State::initial("lab");
    for i in 0..5 {
        write(
            &mut s,
            &format!("m,a=x v={i} 1\nm,a=x v={i} {}\nm,a=y w={i} 7", 10 + i),
        );
        if i == 3 {
            let row = rows(&s).pop().unwrap();
            delete(&mut s, &row);
        }
        save(&mut s, dir);
    }
    s
}

#[test]
fn five_files_become_one_with_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = fragmented(dir.path());
    let (before, dump) = (s.fingerprint().unwrap(), table(&s).dump());
    let plan = choose(&s, Mode::MergeCheckpoints);
    assert_eq!((plan.groups.len(), plan.files()), (1, 5));
    assert!(plan.skipped.is_empty());

    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(table(&s).fragments().next().unwrap().hashes.len(), 1);
    assert!(paths(&s).contains(done.path()));
    for s in [&s, &reopen(&s, dir.path())] {
        assert_eq!(s.fingerprint().unwrap(), before);
        assert_eq!(table(s).dump(), dump);
    }
    // The same file cannot replace its inputs twice, and nothing is left to do.
    assert!(!s.compact(&done));
    let plan = choose(&s, Mode::MergeCheckpoints);
    assert_eq!(plan.skipped, BTreeMap::from([("SINGLE", 1)]));
}

#[test]
fn writes_during_a_merge_win() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = fragmented(dir.path());
    let plan = choose(&s, Mode::MergeCheckpoints);
    // A write that no checkpoint has yet, before and after the job begins.
    write(&mut s, "m,a=x v=100 10");
    let done = work(&s, &plan.groups[0], dir.path());
    write(&mut s, "m,a=x v=200 11\nm,a=late v=1 5\nm,a=x v=300 90000");
    let row = rows(&s).swap_remove(0);
    delete(&mut s, &row);
    save(&mut s, dir.path());
    write(&mut s, "m,a=x v=400 12");

    let mut plain = s.clone();
    assert!(s.compact(&done));
    // The file of the later checkpoint stays behind the merged one.
    assert_eq!(table(&s).fragments().next().unwrap().hashes.len(), 2);
    assert_eq!(rows(&s), rows(&plain));
    save(&mut s, dir.path());
    save(&mut plain, dir.path());
    for s in [&s, &reopen(&s, dir.path())] {
        assert_eq!(s.fingerprint().unwrap(), plain.fingerprint().unwrap());
        assert_eq!(table(s).dump(), table(&plain).dump());
    }
}

/// The checkpoint takes the file while the active state is already ahead.
#[test]
fn the_active_state_takes_merged_rows_from_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut active = fragmented(dir.path());
    let plan = choose(&active, Mode::MergeCheckpoints);
    let done = work(&active, &plan.groups[0], dir.path());
    let mut pinned = active.clone();
    write(&mut active, "m,a=x v=7 10\nm,a=new v=7 3");
    let plain = active.clone();
    assert!(pinned.compact(&done));
    save(&mut pinned, dir.path());
    active.adopt(&pinned, 0);
    assert_eq!(paths(&active), paths(&pinned));
    assert_eq!(active.fingerprint().unwrap(), plain.fingerprint().unwrap());
    assert_eq!(rows(&active), rows(&plain));
}

#[test]
fn a_merge_gives_way_to_other_changes_of_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = fragmented(dir.path());
    let plan = choose(&s, Mode::MergeCheckpoints);
    let done = work(&s, &plan.groups[0], dir.path());

    let mut purged = s.clone();
    assert!(purge(&mut purged, 11 * SECOND) > 0);
    let left = rows(&purged);
    assert!(!purged.compact(&done));
    assert_eq!(rows(&purged), left);

    let mut merged = s.checkpoint(dir.path(), true).unwrap().0;
    assert!(!merged.compact(&done));

    let mut dropped = s.clone();
    dropped.databases.get_mut("lab").unwrap().tables.clear();
    assert!(!dropped.compact(&done));
}

#[test]
fn only_past_days_in_the_chosen_period_are_merged() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = State::initial("lab");
    for i in 0..3 {
        let days = (0..4).map(|d| format!("m,a=x v={i} {}\n", d * 86_400 + i));
        write(&mut s, &days.collect::<String>());
        save(&mut s, dir.path());
    }
    let groups = |within: Option<RangeInclusive<i64>>, today| {
        let t = table(&s);
        let plan = plan(&s, t, Mode::MergeCheckpoints, within.as_ref(), today).unwrap();
        (plan.groups.len(), plan.files(), plan.skipped)
    };
    assert_eq!(groups(None, 9), (4, 12, BTreeMap::new()));
    let today = BTreeMap::from([("CURRENT_DAY", 3)]);
    assert_eq!(groups(None, 3), (3, 9, today));
    assert_eq!(groups(Some(1..=2), 3), (2, 6, BTreeMap::new()));
    assert_eq!(groups(Some(8..=9), 9), (0, 0, BTreeMap::new()));
}

/// An ordinary table is one partition without a period.
#[test]
fn ordinary_tables_merge_as_a_whole() {
    let dir = tempfile::tempdir().unwrap();
    let columns = vec![
        Column::new("id", Kind::I64, Role::Attribute),
        Column::new("v", Kind::Text, Role::Attribute),
    ];
    let schema = Schema::new("m", false, columns, vec![0]).unwrap();
    let mut s = State::initial("lab");
    let db = s.databases.get_mut("lab").unwrap();
    db.tables.insert("m".into(), Table::new(schema));
    for i in 0..4 {
        let schema = &table(&s).schema;
        let row = |id| vec![Value::Int(id), Value::Text(format!("v{i}"))];
        let put = |id| Mutation {
            key: schema.key(&row(id)).unwrap(),
            row: Some(Arc::new(row(id))),
        };
        let rows = Change::write(schema, vec![put(0), put(i + 1)]);
        change(&mut s, rows).unwrap();
        save(&mut s, dir.path());
    }
    let first = rows(&s).swap_remove(1);
    delete(&mut s, &first);
    save(&mut s, dir.path());
    let t = table(&s);
    assert!(plan(&s, t, Mode::MergeCheckpoints, Some(&(0..=1)), 9).is_err());
    let plan = choose(&s, Mode::MergeCheckpoints);
    assert_eq!(plan.files(), 5);
    let before = rows(&s);
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(rows(&s), before);
    assert_eq!(rows(&reopen(&s, dir.path())), before);
}

/// Uploads of two points each, `gap` seconds apart.
fn uploaded(dir: &Path, count: i64, gap: i64) -> State {
    let columns = vec![
        Column::new("time", Kind::Time, Role::Time),
        Column::new("tag", Kind::Text, Role::Tag).required(),
        Column::new("v", Kind::F64, Role::Field),
    ];
    let schema = Schema::new("m", true, columns, vec![]).unwrap();
    let mut s = State::initial("lab");
    let db = s.databases.get_mut("lab").unwrap();
    db.views
        .insert("m".into(), crate::schema::View::native(&schema));
    db.tables.insert("m".into(), Table::new(schema));
    for i in 0..count {
        assert_eq!(upload(&mut s, dir, i * gap).unwrap(), 2);
    }
    s
}
fn upload(s: &mut State, dir: &Path, at: i64) -> Result<u64> {
    let schema = &table(s).schema;
    let fields = schema.columns.iter().take(3);
    let fields = fields.map(|c| crate::columnar::arrow_field(c, false));
    let fields = Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()));
    let times = vec![at * SECOND, (at + 2) * SECOND];
    let batch = RecordBatch::try_new(
        fields.clone(),
        vec![
            Arc::new(TimestampNanosecondArray::from(times).with_timezone("UTC")),
            Arc::new(StringArray::from(vec!["A".into(), format!("t{at}")])),
            Arc::new(Float64Array::from(vec![at as f64, 1.])),
        ],
    )
    .unwrap();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, fields, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut import = crate::bulk::validate(schema, bytes.into())?;
    let segment = import.meta.segment.clone();
    std::fs::write(segment.path(dir)?, &import.data).unwrap();
    import.block = Some(crate::storage::Block::open(dir, segment)?);
    change(s, Change::Bulk(import))
}
fn inventory(s: &State) -> Vec<(i64, i64, String, u64)> {
    let runs = table(s).runs.values().map(|r| &r.meta);
    runs.map(|m| (m.start, m.end, m.segment.hash.clone(), m.version))
        .collect()
}

#[test]
fn packed_uploads_keep_their_identity() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 6, 10);
    table(&s).build_tags(|_| {}).unwrap();
    let (before, print, listed) = (rows(&s), s.fingerprint().unwrap(), inventory(&s));
    let loose = paths(&s);
    let plan = choose(&s, Mode::PackBulk);
    assert_eq!((plan.groups.len(), plan.files()), (1, 6));
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(paths(&s), [done.path().to_owned()].into());
    // No reader needs the loose files any more.
    for path in loose {
        std::fs::remove_file(path).unwrap();
    }
    let mut reopened = reopen(&s, dir.path());
    for s in [&mut s, &mut reopened] {
        assert_eq!(rows(s), before);
        assert_eq!(s.fingerprint().unwrap(), print);
        assert_eq!(inventory(s), listed);
        for file in s.files() {
            file.scrub().unwrap();
        }
        let filter = Filter {
            tags: [(1, "t20".to_owned())].into(),
            ..Default::default()
        };
        assert_eq!(table(s).scan(&filter, &[2]).unwrap().len(), 1);
        // Repeated uploads add nothing. Their time ranges remain closed, the
        // gaps between them open.
        assert_eq!(upload(s, dir.path(), 20).unwrap(), 0);
        assert!(upload(s, dir.path(), 21).is_err());
        let sealed = ingest::prepare(s, "lab", "m,tag=A v=9 21", "s", 0);
        assert!(sealed.and_then(|c| s.apply(&c, s.index + 1)).is_err());
        write(s, "m,tag=A v=9 25");
        assert_eq!(rows(s).len(), before.len() + 1);
    }
    let plan = choose(&s, Mode::PackBulk);
    assert!(plan.groups.is_empty());
    assert_eq!(plan.skipped, BTreeMap::from([("PACKED", 6)]));
}

#[test]
fn a_pack_stays_until_its_last_upload_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 4, 10);
    let plan = choose(&s, Mode::PackBulk);
    let done = work(&s, &plan.groups[0], dir.path());
    // One upload disappears while the pack is written.
    assert_eq!(purge(&mut s, 5 * SECOND), 2);
    assert!(s.compact(&done));
    assert_eq!(table(&s).runs.len(), 3);
    for (before, left) in [(15, 2), (25, 1)] {
        assert_eq!(purge(&mut s, before * SECOND), 2);
        let s = reopen(&s, dir.path());
        assert_eq!(table(&s).runs.len(), left);
        assert_eq!(rows(&s).len(), 2 * left);
        assert!(paths(&s).contains(done.path()));
    }
    assert_eq!(purge(&mut s, 99 * SECOND), 2);
    assert!(!paths(&s).contains(done.path()));
}

#[test]
fn a_pack_of_changed_uploads_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 2, 10);
    let plan = choose(&s, Mode::PackBulk);
    let done = work(&s, &plan.groups[0], dir.path());
    purge(&mut s, 5 * SECOND);
    let before = paths(&s);
    assert!(!s.compact(&done), "one upload would not save a file");
    assert_eq!(paths(&s), before);
}

#[test]
fn a_damaged_upload_is_never_packed_or_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 3, 10);
    let plan = choose(&s, Mode::PackBulk);
    let done = work(&s, &plan.groups[0], dir.path());
    let damage = |path: &Path| {
        let mut data = std::fs::read(path).unwrap();
        let name = b"parquet-rs";
        let at = data.windows(name.len()).rposition(|w| w == name).unwrap();
        data[at] ^= 1;
        std::fs::write(path, data).unwrap();
    };
    let loose = paths(&s).into_iter().next().unwrap();
    let Pinned::Runs(job) = pin(
        &s,
        &Order {
            database: "lab".into(),
            table: "m".into(),
            id: table(&s).schema.id.clone(),
            installed: 0,
            groups: vec![],
        },
        &plan.groups[0],
    )
    .unwrap()
    .0
    else {
        panic!("expected uploads")
    };
    damage(&loose);
    assert!(job.run(dir.path(), &|_, _| Ok(())).is_err());

    assert!(s.compact(&done));
    let (_, image) = s.checkpoint(dir.path(), false).unwrap();
    let record = manifest("test", image).encode().unwrap();
    damage(done.path());
    let manifest = crate::replication::machine::Manifest::decode(&record).unwrap();
    assert!(manifest.image.load(dir.path()).is_err());
}

/// Names only, a plan never opens a file.
#[test]
fn packs_are_bounded_by_size_and_count() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 130, 10);
    let sizes = |s: &State| {
        let groups = choose(s, Mode::PackBulk).groups;
        groups.iter().map(|g| g.files).collect::<Vec<_>>()
    };
    assert_eq!(sizes(&s), [128, 2]);
    let t = s.databases.get_mut("lab").unwrap();
    let t = t.tables.get_mut("m").unwrap();
    let runs = t.runs.clone();
    for (start, run) in runs.iter().take(128) {
        let mut meta = run.meta.clone();
        meta.segment.size = 3 << 20;
        let run = crate::bulk::Run {
            meta,
            block: run.block.clone(),
            days: Default::default(),
        };
        t.runs.insert(*start, Arc::new(run));
    }
    for (start, _) in runs.iter().skip(128) {
        t.runs.remove(start);
    }
    // 21 files of 3 MiB fit into 64 MiB.
    assert_eq!(sizes(&s), [21, 21, 21, 21, 21, 21, 2]);
    // The last second of a day and the first one of the next.
    let s = uploaded(dir.path(), 3, 86_399);
    let day = plan(&s, table(&s), Mode::PackBulk, Some(&(0..=0)), 100).unwrap();
    assert!(day.groups.is_empty());
    let skipped = BTreeMap::from([("CROSSES_PERIOD", 1), ("SINGLE", 1)]);
    assert_eq!(day.skipped, skipped);
}

#[test]
fn one_job_is_limited() {
    let mut plan = Plan::default();
    for i in 0..300 {
        plan.add(Group {
            source: Source::Files(i, vec![]),
            files: 2,
            bytes: 1,
        });
    }
    assert_eq!((plan.groups.len(), plan.left), (256, (44, 88)));
    let mut plan = Plan::default();
    for bytes in [MAX_BYTES - 10, 11, 1] {
        plan.add(Group {
            source: Source::Files(0, vec![]),
            files: 2,
            bytes,
        });
    }
    // Later groups wait too, so that the next preview continues in order.
    assert_eq!((plan.groups.len(), plan.left), (1, (2, 4)));
}

#[test]
fn earlier_versions_and_damaged_maps_are_refused() {
    use crate::replication::machine::Manifest;
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 3, 10);
    let record = |s: &State| {
        let (_, image) = s.checkpoint(dir.path(), false).unwrap();
        manifest("test", image).encode().unwrap()
    };
    let plain = |record: &[u8]| crate::replication::log::decode::<Manifest>(record);
    plain(&record(&s)).unwrap();
    let plan = choose(&s, Mode::PackBulk);
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    let packed = record(&s);
    assert!(plain(&packed).is_err());
    Manifest::decode(&packed).unwrap();

    let (_, image) = s.checkpoint(dir.path(), false).unwrap();
    let edited = |edit: &dyn Fn(&mut serde_json::Value)| {
        let mut map = serde_json::to_value(pack::Map::of(&image)).unwrap();
        edit(&mut map);
        let map: pack::Map = serde_json::from_value(map).unwrap();
        map.apply(&mut image.clone())
    };
    edited(&|_| {}).unwrap();
    for (field, value) in [
        ("offset", 0.into()),
        ("offset", u64::MAX.into()),
        ("offset", 9.into()),
        ("length", 1.into()),
        ("pack", 1.into()),
        ("start", 5.into()),
        ("hash", "0".repeat(64).into()),
        ("table", "other".into()),
    ] {
        let value: serde_json::Value = value;
        let result = edited(&|map| map["members"][1][field] = value.clone());
        assert!(result.is_err(), "{field} {value}");
    }
    assert!(edited(&|map| map["packs"][0][0] = "../x".into()).is_err());
}
