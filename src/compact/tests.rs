//! Fewer files must never change a stored row, an upload or a later write.
use super::*;
use crate::{
    engine::{Change, Command, Mutation},
    ingest,
    replication::{
        log,
        machine::{Manifest, tests::manifest},
    },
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
    plan(s, table(s), mode, Target::default(), None).unwrap()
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
        Pinned::Slice(job) => Output::Slice(job.run(dir, &|_| Ok(())).unwrap()),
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
    let record = log::encode(&manifest("test", image)).unwrap();
    let manifest = log::decode::<Manifest>(&record).unwrap();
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
    let plan = choose(&s, Mode::Live);
    assert_eq!((plan.groups.len(), plan.files()), (1, 5));
    assert!(plan.skipped.is_empty());

    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(
        (s.slice_totals().0, s.index_size(), paths(&s).len()),
        (1, 0, 1)
    );
    assert!(paths(&s).contains(done.paths().next().unwrap()));
    for s in [&s, &reopen(&s, dir.path())] {
        assert_eq!(s.fingerprint().unwrap(), before);
        assert_eq!(table(s).dump(), dump);
    }
    // The same file cannot replace its inputs twice, and nothing is left to do.
    assert!(!s.compact(&done));
    let plan = choose(&s, Mode::Live);
    assert_eq!(plan.skipped, BTreeMap::from([("SINGLE", 1)]));
}

#[test]
fn writes_during_a_merge_win() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = fragmented(dir.path());
    let plan = choose(&s, Mode::Live);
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
    // The file of the later checkpoint stays beside the slice.
    assert_eq!(table(&s).fragments().next().unwrap().hashes.len(), 1);
    assert_eq!(ordered(&s), ordered(&plain));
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
    let plan = choose(&active, Mode::Live);
    let done = work(&active, &plan.groups[0], dir.path());
    let mut pinned = active.clone();
    write(&mut active, "m,a=x v=7 10\nm,a=new v=7 3");
    let plain = active.clone();
    assert!(pinned.compact(&done));
    save(&mut pinned, dir.path());
    active.adopt(&pinned, 0);
    assert_eq!(paths(&active), paths(&pinned));
    assert_eq!(active.fingerprint().unwrap(), plain.fingerprint().unwrap());
    assert_eq!(ordered(&active), ordered(&plain));
}

#[test]
fn a_merge_gives_way_to_other_changes_of_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = fragmented(dir.path());
    let plan = choose(&s, Mode::Live);
    let done = work(&s, &plan.groups[0], dir.path());

    let mut purged = s.clone();
    assert!(purge(&mut purged, 11 * SECOND) > 0);
    let left = rows(&purged);
    assert!(!purged.compact(&done));
    assert_eq!(rows(&purged), left);

    // Other checkpoint files with the same rows do not matter.
    let mut merged = s.checkpoint(dir.path(), true).unwrap().0;
    assert!(merged.compact(&done));
    assert_eq!(merged.fingerprint().unwrap(), s.fingerprint().unwrap());

    let mut dropped = s.clone();
    dropped.databases.get_mut("lab").unwrap().tables.clear();
    assert!(!dropped.compact(&done));
}

#[test]
fn days_in_the_chosen_period_become_one_slice_each() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = State::initial("lab");
    for i in 0..3 {
        let days = (0..4).map(|d| format!("m,a=x v={i} {}\n", d * 86_400 + i));
        write(&mut s, &days.collect::<String>());
        save(&mut s, dir.path());
    }
    let groups = |within: Option<RangeInclusive<i64>>| {
        let plan = plan(
            &s,
            table(&s),
            Mode::Live,
            Target::default(),
            within.as_ref(),
        )
        .unwrap();
        (plan.groups.len(), plan.files(), plan.skipped)
    };
    assert_eq!(groups(None), (4, 12, BTreeMap::new()));
    assert_eq!(groups(Some(1..=2)), (2, 6, BTreeMap::new()));
    assert_eq!(groups(Some(8..=9)), (0, 0, BTreeMap::new()));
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
    assert!(plan(&s, t, Mode::Live, Target::default(), Some(&(0..=1)),).is_err());
    let plan = choose(&s, Mode::Live);
    assert_eq!(plan.files(), 5);
    let before = rows(&s);
    let done = work(&s, &plan.groups[0], dir.path());
    let mut merged = s.clone();
    assert!(merged.compact(&done));
    assert_eq!(rows(&merged), before);
    assert_eq!(rows(&reopen(&merged, dir.path())), before);
    assert!(!merged.compact(&done), "the inputs are gone");

    // Rows that change while the file is written keep their new values.
    let schema = table(&s).schema.clone();
    let row = vec![Value::Int(0), Value::Text("late".into())];
    let put = Mutation {
        key: schema.key(&row).unwrap(),
        row: Some(Arc::new(row)),
    };
    change(&mut s, Change::write(&schema, vec![put])).unwrap();
    let last = rows(&s).pop().unwrap();
    delete(&mut s, &last);
    save(&mut s, dir.path());
    let plain = s.clone();
    assert!(s.compact(&done));
    assert_eq!(table(&s).fragments().next().unwrap().hashes.len(), 2);
    for s in [&s, &reopen(&s, dir.path())] {
        assert_eq!(rows(s), rows(&plain));
        assert_eq!(s.fingerprint().unwrap(), plain.fingerprint().unwrap());
    }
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
    let import = import(s, dir, at)?;
    change(s, Change::Bulk(import))
}
fn import(s: &State, dir: &Path, at: i64) -> Result<crate::bulk::Import> {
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
    Ok(import)
}
fn inventory(s: &State) -> Vec<(i64, i64, String, u64)> {
    let runs = table(s).runs.values().flat_map(|r| r.uploads());
    runs.map(|m| (m.start, m.end, m.segment.hash.clone(), m.version))
        .collect()
}

/// Tests compare rows without an order, each file has its own.
fn ordered(s: &State) -> Vec<String> {
    let mut rows = rows(s).iter().map(|r| format!("{r:?}")).collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}
fn tagged(s: &State, tag: &str) -> usize {
    let filter = Filter {
        tags: [(1, tag.to_owned())].into(),
        ..Default::default()
    };
    table(s).scan(&filter, &[2]).unwrap().len()
}

#[test]
fn merged_uploads_keep_their_identity() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 6, 10);
    table(&s).build_tags(|_| {}).unwrap();
    let (before, print, listed) = (ordered(&s), s.fingerprint().unwrap(), inventory(&s));
    let old = paths(&s);
    let plan = choose(&s, Mode::Bulk);
    assert_eq!((plan.groups.len(), plan.files()), (1, 6));
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(paths(&s), [done.paths().next().unwrap().to_owned()].into());
    // The tag index stays complete, so no query falls back to a full read.
    let filter = Filter {
        tags: [(1, "t20".to_owned())].into(),
        ..Default::default()
    };
    assert_eq!(table(&s).runs_holding(&filter).unwrap().len(), 1);
    // No reader needs the earlier files any more.
    for path in old {
        std::fs::remove_file(path).unwrap();
    }
    // Any Parquet reader gets the columns of the table and nothing else.
    let file = std::fs::File::open(done.paths().next().unwrap()).unwrap();
    let file = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file);
    let file = file.unwrap();
    let names = file.schema().fields().iter().map(|f| f.name().as_str());
    assert_eq!(names.collect::<Vec<_>>(), ["time", "tag", "v"]);
    assert_eq!(file.metadata().file_metadata().num_rows(), 12);
    assert!(crate::storage::is_segment(done.paths().next().unwrap()));

    let mut reopened = reopen(&s, dir.path());
    table(&reopened).build_tags(|_| {}).unwrap();
    for s in [&mut s, &mut reopened] {
        assert_eq!(ordered(s), before);
        assert_eq!(s.fingerprint().unwrap(), print);
        assert_eq!(inventory(s), listed);
        for file in s.files() {
            file.scrub().unwrap();
        }
        assert_eq!((tagged(s, "t20"), tagged(s, "A")), (1, 6));
        // Repeated uploads add nothing. Their time ranges remain closed, the
        // gaps between them open.
        assert_eq!(upload(s, dir.path(), 20).unwrap(), 0);
        assert!(upload(s, dir.path(), 21).is_err());
        let sealed = ingest::prepare(s, "lab", "m,tag=A v=9 21", "s", 0);
        assert!(sealed.and_then(|c| s.apply(&c, s.index + 1)).is_err());
        write(s, "m,tag=A v=9 25");
        assert_eq!(rows(s).len(), before.len() + 1);
    }
    let plan = choose(&s, Mode::Bulk);
    assert!(plan.groups.is_empty());
    assert_eq!(plan.skipped, BTreeMap::from([("MERGED", 1)]));
}

/// Every node has to decide the same about later commands, whatever its files.
#[test]
fn merged_and_separate_uploads_accept_the_same_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut plain = uploaded(dir.path(), 6, 10);
    let mut s = plain.clone();
    let plan = choose(&s, Mode::Bulk);
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    let same = |a: &State, b: &State| {
        assert_eq!(a.fingerprint().unwrap(), b.fingerprint().unwrap());
        assert_eq!(ordered(a), ordered(b));
        assert_eq!(table(a).rows, table(b).rows);
        assert_eq!(table(a).rows as usize, rows(a).len());
        assert_eq!(inventory(a), inventory(b));
        for tag in ["A", "t4", "t20", "t40"] {
            assert_eq!(tagged(a, tag), tagged(b, tag), "{tag}");
        }
        for (start, end) in [(0, 1), (2, 12), (4, 6), (25, 99), (33, 45)] {
            let f = Filter {
                start: start * SECOND,
                end: end * SECOND,
                ..Default::default()
            };
            let scan = |s: &State| table(s).scan(&f, &[2]).unwrap().len();
            assert_eq!(scan(a), scan(b), "{start}..{end}");
            let days = |s: &State| table(s).rows_per(0..=0, |d| d, || false).unwrap();
            assert_eq!(days(a), days(b));
        }
        for asc in [true, false] {
            for need in [1, 2, 3, 7, 99] {
                let bound = |s: &State| {
                    let mut f = Filter::default();
                    let t = table(s);
                    t.bound_time_scan(&mut f, need, asc, || false, |_| ())
                        .unwrap();
                    t.scan(&f, &[0]).unwrap().len() >= need.min(t.rows as usize)
                };
                assert!(bound(a) && bound(b), "{need} {asc}");
            }
        }
    };
    // Nodes apply the same command, and its ID is part of the comparison.
    let both = |a: &mut State, b: &mut State, change: Change| {
        let cmd = Command::new("lab", a.index, vec![change]);
        let apply = |s: &mut State| s.apply(&cmd, s.index + 1).map(|a| a.affected).ok();
        let affected = apply(a);
        assert_eq!(affected, apply(b));
        affected
    };
    // An upload between two others of the same file.
    for s in [&plain, &s] {
        table(s).build_tags(|_| {}).unwrap();
    }
    let between = Change::Bulk(import(&plain, dir.path(), 4).unwrap());
    assert_eq!(both(&mut plain, &mut s, between), Some(2));
    assert_eq!(table(&s).runs.len(), 3);
    same(&s, &plain);
    table(&s).build_tags(|_| {}).unwrap();
    same(&s, &plain);
    same(&reopen(&s, dir.path()), &plain);
    // A deletion only ends between uploads.
    for (before, gone) in [(21, None), (15, Some(6)), (35, Some(4))] {
        let schema = &table(&s).schema;
        let purge = Change::Purge {
            table: "m".into(),
            id: schema.id.clone(),
            revision: schema.revision,
            before: before * SECOND,
        };
        assert_eq!(both(&mut plain, &mut s, purge), gone);
        same(&s, &plain);
        let reopened = reopen(&s, dir.path());
        table(&reopened).build_tags(|_| {}).unwrap();
        same(&reopened, &plain);
    }
    assert!(paths(&s).contains(done.paths().next().unwrap()));
    assert_eq!(purge(&mut s, 99 * SECOND), 4);
    assert!(paths(&s).is_empty());
}

/// The active state can have changed since the checkpoint took the file.
#[test]
fn the_active_state_takes_merged_uploads_from_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut active = uploaded(dir.path(), 5, 10);
    let plan = choose(&active, Mode::Bulk);
    let done = work(&active, &plan.groups[0], dir.path());
    let mut pinned = active.clone();
    assert_eq!(upload(&mut active, dir.path(), 14).unwrap(), 2);
    assert_eq!(purge(&mut active, 5 * SECOND), 2);
    let (before, print) = (ordered(&active), active.fingerprint().unwrap());
    assert!(pinned.compact(&done));
    save(&mut pinned, dir.path());
    active.adopt(&pinned, 0);
    // The file, and the upload that has come between two others.
    assert_eq!(paths(&active).len(), 2);
    assert_eq!(table(&active).runs.len(), 3);
    assert_eq!(ordered(&active), before);
    assert_eq!(active.fingerprint().unwrap(), print);
    assert_eq!(ordered(&reopen(&active, dir.path())), before);
    // Later checkpoints change nothing more.
    let runs = table(&active).runs.clone();
    active.adopt(&pinned, 0);
    assert!(table(&active).runs.ptr_eq(&runs));
}

#[test]
fn merged_files_grow_with_later_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 3, 10);
    for at in [30, 40] {
        let plan = choose(&s, Mode::Bulk);
        let done = work(&s, &plan.groups[0], dir.path());
        assert!(s.compact(&done));
        assert_eq!(table(&s).runs.len(), 1);
        upload(&mut s, dir.path(), at).unwrap();
    }
    let plan = choose(&s, Mode::Bulk);
    assert_eq!(plan.files(), 2);
    let (before, print) = (ordered(&s), s.fingerprint().unwrap());
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(paths(&s).len(), 1);
    assert_eq!((ordered(&s), s.fingerprint().unwrap()), (before, print));
}

/// Columns added between two uploads are empty in the rows of the first one.
#[test]
fn uploads_with_different_columns_become_one_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 2, 10);
    let mut schema = (*table(&s).schema).clone();
    schema
        .columns
        .push(Column::new("note", Kind::Text, Role::Tag));
    schema.revision += 1;
    change(
        &mut s,
        Change::Schema {
            schema,
            expected: Some(1),
            guard_data: false,
        },
    )
    .unwrap();
    let (before, print) = (ordered(&s), s.fingerprint().unwrap());
    let plan = choose(&s, Mode::Bulk);
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    for s in [&s, &reopen(&s, dir.path())] {
        assert_eq!(
            (ordered(s), s.fingerprint().unwrap()),
            (before.clone(), print.clone())
        );
    }
}

#[test]
fn a_merge_of_changed_uploads_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 2, 10);
    let plan = choose(&s, Mode::Bulk);
    let done = work(&s, &plan.groups[0], dir.path());
    purge(&mut s, 5 * SECOND);
    let before = paths(&s);
    assert!(!s.compact(&done), "one upload would not save a file");
    assert_eq!(paths(&s), before);
}

#[test]
fn a_damaged_upload_is_never_merged() {
    let dir = tempfile::tempdir().unwrap();
    let s = uploaded(dir.path(), 3, 10);
    let plan = choose(&s, Mode::Bulk);
    let (_, image) = s.checkpoint(dir.path(), false).unwrap();
    // A quick start has not verified the checksums yet.
    let quick = image
        .load_with(dir.path(), usize::MAX, &|f| f.check_size(dir.path()))
        .unwrap();
    for file in quick.files() {
        file.defer();
    }
    let path = paths(&s).into_iter().next().unwrap();
    let mut data = std::fs::read(&path).unwrap();
    let name = b"parquet-rs";
    let at = data.windows(name.len()).rposition(|w| w == name).unwrap();
    data[at] ^= 1;
    std::fs::write(&path, data).unwrap();
    let Source::Runs(files) = &plan.groups[0].source else {
        panic!("expected uploads")
    };
    for s in [&s, &quick] {
        let job = table(s).merging_runs(files).unwrap();
        let result = job.run(dir.path(), &|_, _| Ok(()));
        assert!(result.is_err());
    }
}

/// Names only, a plan never opens a file.
#[test]
fn merged_files_are_bounded_by_the_size_of_their_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 130, 10);
    let split = |s: &State, mib: u64, period| {
        let bytes = mib << 20;
        let target = Target { bytes, period };
        let groups = plan(s, table(s), Mode::Bulk, target, None).unwrap().groups;
        groups.iter().map(|g| g.files).collect::<Vec<_>>()
    };
    assert_eq!(split(&s, 64, None), [130]);
    let t = s.databases.get_mut("lab").unwrap();
    let t = t.tables.get_mut("m").unwrap();
    let runs = t.runs.clone();
    for (start, run) in &runs {
        let mut meta = run.meta.clone();
        meta.segment.size = 3 << 20;
        let run = crate::bulk::Run::new(meta, run.block.clone());
        t.runs.insert(*start, Arc::new(run));
    }
    // 21 files of 3 MiB fit into 64 MiB.
    assert_eq!(split(&s, 64, None), [21, 21, 21, 21, 21, 21, 4]);
    assert_eq!(split(&s, 256, Some(Period::Year)), [85, 45]);
    // Uploads at 1970-01-01, and at noon of every 20th day after it.
    let s = uploaded(dir.path(), 40, 20 * 86_400 + 43_200);
    assert_eq!(split(&s, 64, None), [40]);
    assert_eq!(split(&s, 64, Some(Period::Year)), [18, 18, 4]);
    // A month with a single upload has no other one to combine with.
    let months = split(&s, 64, Some(Period::Month));
    assert!(months.len() > 10 && months.iter().all(|n| *n == 2));
    assert!(split(&s, 64, Some(Period::Day)).is_empty());
    // The last second of a day and the first one of the next.
    let s = uploaded(dir.path(), 3, 86_399);
    let day = plan(&s, table(&s), Mode::Bulk, Target::default(), Some(&(0..=0))).unwrap();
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
            after: 1,
            bytes: 1,
        });
    }
    assert_eq!((plan.groups.len(), plan.left), (256, (44, 88)));
    let mut plan = Plan::default();
    for bytes in [MAX_BYTES - 10, 11, 1] {
        plan.add(Group {
            source: Source::Files(0, vec![]),
            files: 2,
            after: 1,
            bytes,
        });
    }
    // Later groups wait too, so that the next preview continues in order.
    assert_eq!((plan.groups.len(), plan.left), (1, (2, 4)));
}

/// An earlier version has to refuse a checkpoint with merged uploads. It knows
/// eight fields of a table, and rejects any other number.
#[test]
fn only_checkpoints_with_merged_uploads_have_the_new_field() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = uploaded(dir.path(), 3, 10);
    let fields = |s: &State| {
        let (_, image) = s.checkpoint(dir.path(), false).unwrap();
        let table = rmp_serde::to_vec(&image.databases[0].tables[0]).unwrap();
        // The header of a short MessagePack array.
        table[0] & 0x0f
    };
    assert_eq!(fields(&s), 6);
    let plan = choose(&s, Mode::Bulk);
    let done = work(&s, &plan.groups[0], dir.path());
    assert!(s.compact(&done));
    assert_eq!(fields(&s), 9);

    let (_, image) = s.checkpoint(dir.path(), false).unwrap();
    type Edit = fn(&mut crate::bulk::Merged);
    let edits: [Edit; 5] = [
        |m| m.uploads.clear(),
        |m| m.uploads.swap(0, 1),
        |m| m.uploads[1].end = m.uploads[2].start,
        |m| m.uploads[0].segment.rows += 1,
        |m| m.uploads[0].version = u64::MAX,
    ];
    for edit in edits {
        let mut image = image.clone();
        edit(&mut image.databases[0].tables[0].merged[0]);
        assert!(image.load(dir.path()).is_err());
    }
}

/// Two slices, a checkpoint file and a row that is only in the index.
fn sliced(dir: &Path) -> State {
    let mut s = State::initial("lab");
    for minutes in [0..20, 20..22] {
        for minute in minutes {
            write(&mut s, &format!("m,tag=A v={minute} {}", minute * 60));
            write(&mut s, &format!("m,tag=B v={minute} {}", minute * 60 + 1));
        }
        let (jobs, _) = s.plan_moves(crate::slices::Limit(1), &[]);
        for job in jobs {
            let done = job.run(dir, 0, &AtomicBool::new(false)).unwrap();
            assert!(s.swap(&done));
        }
        // Small moves of this tiny limit first become one slice.
        while s.slice_totals().0 > 1 && s.slice_totals().1 == 40 {
            let all = table(&s).fragments().next().unwrap().cold;
            let job = table(&s).rewrite_day(0, &all, s.index).unwrap();
            let done = job.run(dir, &|_| Ok(())).unwrap();
            let t = s.databases.get_mut("lab").unwrap().tables.get_mut("m");
            assert!(t.unwrap().swap(&done));
        }
        save(&mut s, dir);
    }
    write(&mut s, "m,tag=A v=7 3000");
    save(&mut s, dir);
    write(&mut s, "m,tag=A v=8 3060");
    let row = rows(&s)[3].clone();
    delete(&mut s, &row);
    assert!(s.slice_totals().0 > 1 && s.index_size() > 0);
    s
}

#[test]
fn slices_and_checkpoint_files_of_a_day_become_one_slice() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sliced(dir.path());
    let old = paths(&s);
    let (before, print) = (ordered(&s), s.fingerprint().unwrap());
    let plan = choose(&s, Mode::Live);
    assert_eq!(
        (plan.groups.len(), plan.files(), plan.after()),
        (1, old.len(), 1)
    );
    let pinned = s.clone();
    let done = work(&pinned, &plan.groups[0], dir.path());
    // A point and a correction arrive while the new slice is written.
    write(&mut s, "m,tag=A v=9 3120\nm,tag=B v=99 1");
    let changed = ordered(&s);
    let mut saved = pinned.clone();
    assert!(saved.compact(&done));
    assert_eq!((saved.slice_totals().0, saved.index_size()), (1, 0));
    assert_eq!(paths(&saved).len(), 1);
    save(&mut saved, dir.path());
    s.adopt(&saved, 0);
    assert_eq!(ordered(&s), changed);
    for path in old {
        std::fs::remove_file(path).unwrap();
    }
    for s in [&saved, &reopen(&saved, dir.path())] {
        assert_eq!(
            (ordered(s), s.fingerprint().unwrap()),
            (before.clone(), print.clone())
        );
    }
    let plan = choose(&saved, Mode::Live);
    assert_eq!(plan.skipped, BTreeMap::from([("SINGLE", 1)]));
    // The same result does not fit a state that already has it.
    assert!(!saved.compact(&done));
    save(&mut s, dir.path());
    assert_eq!(ordered(&reopen(&s, dir.path())), changed);
}

#[test]
fn leftover_slices_join_a_large_one_after_a_quiet_day() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sliced(dir.path());
    save(&mut s, dir.path());
    let later = |hours: u64| std::time::SystemTime::now() + Duration::from_secs(hours * 3600);
    let before = ordered(&s);
    assert!(
        s.plan_merge(later(2), 5, &[]).is_none(),
        "one slice has most rows"
    );
    assert!(
        s.plan_merge(later(25), 0, &[]).is_none(),
        "the day is not over"
    );
    let job = s.plan_merge(later(25), 5, &[]).unwrap();
    let done = job.run(dir.path(), 0, &AtomicBool::new(false)).unwrap();
    assert!(s.swap(&done));
    save(&mut s, dir.path());
    assert_eq!((paths(&s).len(), s.slice_totals().0), (1, 1));
    assert_eq!(ordered(&s), before);
    assert!(s.plan_merge(later(99), 5, &[]).is_none(), "merged again");
}

#[test]
fn a_day_in_the_fewest_files_is_already_merged() {
    assert_eq!(oversize(37, 1), None);
    assert_eq!(oversize(2, 2), Some("MERGED"));
    assert_eq!(oversize(5, 2), Some("TOO_LARGE"));
}
