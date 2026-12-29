use super::*;
use crate::{
    engine::{REQUEST_RETENTION, Token},
    ingest,
    schema::{Column, Role, Schema},
    value::{Kind, Value},
};
use std::sync::Arc;

fn pair() -> (State, State) {
    let schema = Schema::new(
        "sensor",
        true,
        vec![
            Column::new("time", Kind::Time, Role::Time),
            Column::new("tag", Kind::Text, Role::Tag).required(),
            Column::new("occurrence", Kind::Text, Role::Tag),
            Column::new("value", Kind::F64, Role::Field),
            Column::new("other", Kind::I64, Role::Field),
            Column::new("doc", Kind::Jsonb, Role::Field),
            Column::new("raw", Kind::Json, Role::Field),
        ],
        vec![],
    )
    .unwrap();
    let mut state = State::initial("plant");
    state
        .apply(
            &Command::new(
                "plant",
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
    let make = |writer| {
        let mut s = state.clone();
        s.dual = Some(Journal::new(Policy { writer, owner: 1 }, "seed".into()));
        s
    };
    (make(1), make(2))
}
fn j(s: &State) -> &Journal {
    s.dual.as_ref().unwrap()
}
fn proposal(s: &State, body: &str) -> Command {
    ingest::prepare(s, "plant", body, "ns", 100).unwrap()
}
fn publish(s: &mut State, cmd: Command) -> Result<Applied> {
    s.apply(&Action::publish(cmd, u64::MAX).unwrap(), s.index + 1)
}
fn put(s: &mut State, body: &str) {
    publish(s, proposal(s, body)).unwrap();
}
fn deliver(s: &mut State, f: &Frame) -> Result<Applied> {
    s.apply(&Action::Receive(f.clone()).command("plant"), s.index + 1)
}
fn ack(s: &mut State, pos: Position) -> Result<Applied> {
    s.apply(&Action::Acknowledge(pos).command("plant"), s.index + 1)
}
fn exchange(a: &mut State, b: &mut State) {
    for f in j(a).window(j(a).ack.sequence + 1).unwrap() {
        deliver(b, &f).unwrap();
    }
    ack(a, j(b).head(j(a).policy.writer).clone()).unwrap();
}
fn read(s: &State) -> Vec<Value> {
    let t = s.table("plant", "sensor").unwrap();
    let k = t
        .schema
        .key(&[Value::Time(1), Value::Text("x".into())])
        .unwrap();
    t.get(&k).unwrap().unwrap()
}
fn sql_pair() -> (State, State) {
    let (mut a, mut b) = pair();
    let schema = Schema::new(
        "assets",
        false,
        vec![
            Column::new("id", Kind::I64, Role::Attribute),
            Column::new("value", Kind::I64, Role::Attribute).required(),
        ],
        vec![0],
    )
    .unwrap();
    let mut cmd = Command::new(
        "plant",
        a.index,
        vec![Change::Schema {
            schema,
            expected: None,
            guard_data: false,
        }],
    );
    cmd.issued = 10;
    assert_eq!(publish(&mut b, cmd.clone()).unwrap_err().code, "25006");
    publish(&mut a, cmd).unwrap();
    exchange(&mut a, &mut b);
    (a, b)
}

fn sql_write(s: &State, nanos: i64, changes: &[(i64, Option<i64>)]) -> Command {
    let t = s.table("plant", "assets").unwrap();
    let rows = changes
        .iter()
        .map(|&(id, v)| {
            let row = vec![Value::Int(id), Value::Int(v.unwrap_or(0))];
            crate::engine::Mutation {
                key: t.schema.key(&row).unwrap(),
                row: v.map(|_| Arc::new(row)),
            }
        })
        .collect();
    let mut cmd = Command::new("plant", s.index, vec![Change::write(&t.schema, rows)]);
    cmd.issued = nanos;
    cmd
}
fn scalar(s: &State, id: i64) -> Option<Value> {
    let t = s.table("plant", "assets").unwrap();
    t.get(&t.schema.key(&[Value::Int(id), Value::Null]).unwrap())
        .unwrap()
        .map(|row| row[1].clone())
}

#[test]
fn sql_equal_clocks_per_key_winners_and_clock_rollback() {
    for reverse in [false, true] {
        let (mut a, mut b) = sql_pair();
        let x = sql_write(&a, 100, &[(1, Some(11)), (2, Some(12)), (3, Some(13))]);
        let y = sql_write(&b, 100, &[(1, Some(21)), (2, None), (4, Some(24))]);
        publish(&mut a, x).unwrap();
        publish(&mut b, y).unwrap();
        // Both received independent transactions at exactly the same physical time.
        // The second origin wins keys 1 and 2, both keep their unique keys.
        if reverse {
            exchange(&mut a, &mut b);
            exchange(&mut b, &mut a);
        } else {
            exchange(&mut b, &mut a);
            exchange(&mut a, &mut b);
        }
        for s in [&a, &b] {
            assert_eq!(scalar(s, 1), Some(Value::Int(21)));
            assert_eq!(scalar(s, 2), None);
            assert_eq!(scalar(s, 3), Some(Value::Int(13)));
            assert_eq!(scalar(s, 4), Some(Value::Int(24)));
            assert!(j(s).sql.is_empty());
        }
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
        // A subsequent causally newer local write wins despite clock rollback.
        let z = sql_write(&a, 5, &[(1, Some(31)), (2, Some(32))]);
        publish(&mut a, z).unwrap();
        assert!(j(&a).local().clock > j(&b).local().clock);
        exchange(&mut a, &mut b);
        assert_eq!(scalar(&b, 2), Some(Value::Int(32)));
        assert_eq!(scalar(&b, 1), Some(Value::Int(31)));
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    }
}

#[test]
fn sql_mixed_delivery_and_compaction_match_a_full_history_oracle() {
    // The oracle never discards a key's stamp. Exercise the compact journal
    // with intermittent one-way links, physical ties and backwards clocks.
    let (mut a, mut b) = sql_pair();
    let mut expected = std::collections::BTreeMap::new();
    let mut rnd = 12345u64;
    let mut rand = || {
        rnd = rnd.wrapping_mul(6364136223846793005).wrapping_add(1);
        rnd >> 32
    };
    let dir = tempfile::tempdir().unwrap();
    for i in 1..=450 {
        let s = if rand() % 2 == 0 { &mut a } else { &mut b };
        let change = (0..3)
            .map(|p| {
                (
                    ((rand() % 11) + 11 * p) as i64,
                    (rand() % 5 != 0).then_some(i),
                )
            })
            .collect::<Vec<_>>();
        let cmd = sql_write(s, (rand() % 40) as i64 + 10, &change);
        publish(s, cmd).unwrap();
        let stamp = (j(s).local().clock, j(s).policy.writer);
        for (key, value) in change {
            if expected.get(&key).is_none_or(|(old, _)| *old < stamp) {
                expected.insert(key, (stamp, value));
            }
        }
        match rand() % 13 {
            0 | 1 => exchange(&mut a, &mut b),
            2 => exchange(&mut b, &mut a),
            _ => {}
        }
        if i % 90 == 0 {
            let (_, image) = b.checkpoint(dir.path(), true).unwrap();
            b = image.load(dir.path()).unwrap();
            j(&b).validate_catalog(&b).unwrap();
        }
        if i % 75 == 0 {
            exchange(&mut a, &mut b);
            exchange(&mut b, &mut a);
            assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
            for (&key, (_, v)) in &expected {
                for s in [&a, &b] {
                    assert_eq!(scalar(s, key), v.map(Value::Int));
                }
            }
        }
    }
}

#[test]
fn sql_tombstones_survive_checkpoint_partial_delivery_and_stale_transactions() {
    let (mut a, mut b) = sql_pair();
    let dir = tempfile::tempdir().unwrap();
    let initial = sql_write(&a, 20, &[(1, Some(100)), (2, Some(200))]);
    publish(&mut a, initial).unwrap();
    exchange(&mut a, &mut b);
    let stale = sql_write(&b, 120, &[(1, Some(42)), (9, Some(9))]);
    let older = sql_write(&b, 40, &[(1, Some(110)), (2, Some(210)), (3, Some(310))]);
    publish(&mut b, older).unwrap();
    let newer = sql_write(&b, 60, &[(2, Some(220))]);
    publish(&mut b, newer).unwrap();
    let delete = sql_write(&a, 50, &[(1, None), (2, None)]);
    publish(&mut a, delete).unwrap();
    let (_, image) = a.checkpoint(dir.path(), true).unwrap();
    let mut a = image.load(dir.path()).unwrap();
    let frames = j(&b).window(1).unwrap();
    deliver(&mut a, &frames[0]).unwrap();
    assert_eq!(scalar(&a, 1), None);
    assert_eq!(scalar(&a, 2), None);
    assert_eq!(scalar(&a, 3), Some(Value::Int(310)));
    exchange(&mut a, &mut b);
    let before = j(&b).local().clone();
    assert_eq!(publish(&mut b, stale).unwrap_err().code, "40001");
    assert_eq!(j(&b).local(), &before);
    assert_eq!(scalar(&b, 9), None);
    deliver(&mut a, &frames[1]).unwrap();
    assert_eq!(scalar(&a, 2), Some(Value::Int(220)));
    assert_eq!(scalar(&b, 1), None);
    assert_eq!(j(&a).sql.skipped, 2);
    assert_eq!(j(&b).sql.skipped, 1);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    let mut forged = frames[1].clone();
    forged.end.clock.logical += 1;
    assert!(deliver(&mut a, &forged).is_err());
}
#[test]
fn last_commit_wins_at_equal_clocks_and_late_duplicates_are_rejected() {
    for order in [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ] {
        let (mut a, mut b) = pair();
        for v in order {
            put(&mut a, &format!("sensor,tag=x value={v}.0 1"));
        }
        put(&mut b, "sensor,tag=x value=2.0,other=17i 1");
        put(&mut b, "sensor,tag=x,occurrence=1 value=3.0 1");
        let before = j(&a).window(1).unwrap();
        exchange(&mut b, &mut a);
        exchange(&mut a, &mut b);
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
        // All clocks are equal, so the writer with more commits is newer.
        assert_eq!(
            read(&a)[3..5],
            [Value::Float(order[2] as f64), Value::Int(17)]
        );
        assert_eq!(a.table("plant", "sensor").unwrap().rows, 2);
        put(&mut b, "sensor,tag=x value=3.0 1");
        exchange(&mut a, &mut b);
        exchange(&mut b, &mut a);
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
        assert_eq!(read(&a)[3], Value::Float(3.));
        assert!(deliver(&mut b, &before[0]).is_err());
    }
}

#[test]
fn explicit_null_json_null_raw_text_and_generated_identity() {
    let (mut a, mut b) = pair();
    let s = &a.table("plant", "sensor").unwrap().schema;
    let obs = observations(
        s,
        vec![vec![
            (0, Value::Time(1)),
            (1, Value::Text("x".into())),
            (3, Value::Null),
            (5, Value::Null),
            (6, Value::Json(" null ".into())),
        ]],
    )
    .unwrap();
    let mut cmd = Command::new("plant", a.index, vec![obs]);
    cmd.issued = 50;
    publish(&mut a, cmd).unwrap();
    put(
        &mut b,
        r#"sensor,tag=x value=1.0,other=7i,doc="null",raw="null" 1"#,
    );
    exchange(&mut a, &mut b);
    exchange(&mut b, &mut a);
    // Node 2 committed last, so its values replace both kinds of null.
    assert_eq!(read(&a)[3..5], [Value::Float(1.), Value::Int(7)]);
    assert_eq!(read(&a)[6].text(), Some("null"));
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
}

#[test]
fn delivery_rejects_gaps_changed_bytes_and_forged_acknowledgements() {
    let (mut a, mut b) = pair();
    put(&mut a, "sensor,tag=x value=1.0 1");
    put(&mut a, "sensor,tag=x other=2i 2");
    let frames = j(&a).window(1).unwrap();
    assert!(deliver(&mut b, &frames[1]).is_err());
    assert_eq!(j(&b).head(1).sequence, 0);
    deliver(&mut b, &frames[0]).unwrap();
    deliver(&mut b, &frames[0]).unwrap();
    let mut bad = frames[0].clone();
    bad.payload = Bytes::from_static(b"changed content");
    assert!(deliver(&mut b, &bad).is_err());
    let mut pos = bad.end.clone();
    pos.digest.push('1');
    assert!(ack(&mut a, pos).is_err());
    assert_eq!(j(&a).ack.sequence, 0);
    assert_eq!(j(&b).head(1).sequence, 1);
    exchange(&mut a, &mut b);
    assert_eq!(j(&a).queued(), 0);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
}

#[test]
fn packs_survive_partial_delivery_crash_checkpoint_races_and_corruption() {
    let path = tempfile::tempdir().unwrap();
    let dir = path.path();
    let (mut a, mut b) = pair();
    for t in 0..310 {
        put(&mut a, &format!("sensor,tag=x value=0.0 {t}"));
    }
    let (saved, image) = a.checkpoint(dir, true).unwrap();
    assert_eq!(j(&saved).files().count(), 2);
    let first = j(&a).window(1).unwrap();
    for f in &first[..73] {
        deliver(&mut b, f).unwrap();
    }
    ack(&mut a, j(&b).head(1).clone()).unwrap();
    put(&mut a, "sensor,tag=x other=5i -1000");
    a.adopt(&saved, saved.pending_bytes);
    assert_eq!(j(&a).ack.sequence, 73);
    assert_eq!(j(&a).local().sequence, 311);
    let (_, mid) = a.checkpoint(dir, true).unwrap();
    let mut restart = mid.load(dir).unwrap();
    while j(&restart).queued() > 0 {
        exchange(&mut restart, &mut b);
    }
    assert_eq!(j(&restart).files().count(), 0);
    assert_eq!(restart.active_digest().unwrap(), b.active_digest().unwrap());
    // Simulate the original sender crashing before persisting the first ACK.
    let mut older = image.load(dir).unwrap();
    assert_eq!(j(&older).window(74).unwrap()[0].end.sequence, 74);
    ack(&mut older, first[72].end.clone()).unwrap();
    let segment = j(&older).files().next().unwrap().path.clone();
    let mut bytes = std::fs::read(&segment).unwrap();
    bytes[10] ^= 1;
    std::fs::write(segment, bytes).unwrap();
    assert!(image.load(dir).is_err());
}

#[test]
fn overflow_is_atomic_and_receipt_expiry_does_not_drop_delivery_obligations() {
    let (mut a, mut b) = pair();
    let mut cmd = proposal(&a, "sensor,tag=x value=0.0 1");
    cmd.issued = crate::value::now();
    let token = Token::new("sensor", "request", b"sample").unwrap();
    cmd.token = Some(token.clone());
    let tiny = Action::publish(cmd.clone(), 1).unwrap();
    assert!(a.apply(&tiny, a.index + 1).is_err());
    assert_eq!(j(&a).local().sequence, 0);
    assert_eq!(a.table("plant", "sensor").unwrap().rows, 0);
    assert!(a.receipt(&token, cmd.issued).is_none());
    publish(&mut a, cmd.clone()).unwrap();
    let earlier = cmd.issued;
    cmd.issued += (REQUEST_RETENTION + 2) * 1_000_000_000;
    assert!(a.receipt(&token, cmd.issued).is_none());
    publish(&mut a, cmd).unwrap();
    assert_eq!(j(&a).oldest, Some(earlier));
    assert_eq!(j(&a).local().sequence, 2);
    exchange(&mut a, &mut b);
    assert_eq!(j(&a).oldest, None);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    assert_eq!(b.table("plant", "sensor").unwrap().rows, 1);
}

#[test]
fn idle_writer_retires_history_with_empty_frames() {
    let (mut a, mut b) = sql_pair();
    let commit = |a: &mut State, b: &mut State, i: i64| {
        let c = sql_write(a, 1000 + i, &[(i, Some(i))]);
        publish(a, c).unwrap();
        exchange(a, b);
    };
    for i in 0..300 {
        commit(&mut a, &mut b, i);
    }
    assert_eq!(j(&a).sql.len(), 300);
    assert_eq!(j(&b).sql.len(), 300);
    let mut largest = 0;
    let dir = tempfile::tempdir().unwrap();
    for i in 300..2000 {
        commit(&mut a, &mut b, i);
        if i % 200 == 0 {
            let mut tick = Action::tick("plant", u64::MAX).unwrap();
            tick.issued = 5;
            let index = b.index + 1;
            let done = b.apply(&tick, index).unwrap();
            assert_eq!((done.affected, done.batch.unwrap().writer), (0, 2));
            exchange(&mut b, &mut a);
            assert!(j(&a).sql.is_empty() && j(&b).sql.is_empty());
        }
        largest = largest.max(j(&a).sql.len());
    }
    assert!(largest <= 401, "{largest}");
    // An empty frame survives a checkpoint, and clients still cannot send one.
    let index = b.index + 1;
    b.apply(&Action::tick("plant", u64::MAX).unwrap(), index)
        .unwrap();
    let (_, image) = b.checkpoint(dir.path(), true).unwrap();
    let mut b = image.load(dir.path()).unwrap();
    exchange(&mut b, &mut a);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    assert!(
        j(&a)
            .validate(&a, &Command::new("plant", a.index, vec![]), 1)
            .is_err()
    );
}

#[test]
fn survivor_exports_undelivered_changes_without_the_lost_peer() {
    let (mut a, mut b) = sql_pair();
    put(&mut a, "sensor,tag=x value=1.0 1");
    exchange(&mut a, &mut b);
    put(&mut b, "sensor,tag=x value=2.0 1");
    exchange(&mut b, &mut a);
    let c = sql_write(&a, 90, &[(5, Some(55))]);
    publish(&mut a, c).unwrap();
    assert!(j(&a).queued() > 0);
    let dir = tempfile::tempdir().unwrap();
    let (_, mut image) = a.checkpoint(dir.path(), false).unwrap();
    let mut dual = image.dual.take().unwrap();
    assert!(dual.files().next().is_some());
    let cut = j(&a).heads.clone();
    assert!(dual.clone().for_export(Some(&cut)).is_err());
    dual.for_export(None).unwrap();
    assert!(dual.files().next().is_none() && dual.delivered());
    let writers = [1, 2].map(|writer| {
        let policy = Policy { writer, owner: 1 };
        let mut journal = dual.clone().seed(policy, "next".into()).unwrap();
        image.dual = Some(journal.checkpoint(dir.path()).unwrap());
        image.load(dir.path()).unwrap()
    });
    let [mut x, mut y] = writers;
    j(&x).validate_catalog(&x).unwrap();
    assert_eq!(scalar(&y, 5), Some(Value::Int(55)));
    assert_eq!(read(&y)[3], Value::Float(2.));
    assert_eq!(x.active_digest().unwrap(), y.active_digest().unwrap());
    let c = sql_write(&y, 95, &[(5, Some(56))]);
    publish(&mut y, c).unwrap();
    exchange(&mut y, &mut x);
    assert_eq!(scalar(&x, 5), Some(Value::Int(56)));
    assert_eq!(x.active_digest().unwrap(), y.active_digest().unwrap());
}

#[test]
fn complementary_updates_over_large_documents_survive_partial_materialization() {
    let path = tempfile::tempdir().unwrap();
    let (mut a, mut b) = pair();
    // Two individually legal batches put more than 16 MiB on A. The
    // disconnected numeric update on B is only a few KiB.
    let raw = format!(r#"{{"payload":"{}"}}"#, "v".repeat(512 << 10));
    for offset in [1, 19] {
        let schema = a.table("plant", "sensor").unwrap().schema.clone();
        let points = (offset..offset + 18)
            .map(|i| {
                vec![
                    (0, Value::Time(i)),
                    (1, Value::Text("x".into())),
                    (6, Value::Json(raw.clone())),
                ]
            })
            .collect();
        let cmd = Command::new(
            "plant",
            a.index,
            vec![observations(&schema, points).unwrap()],
        );
        publish(&mut a, cmd).unwrap();
    }
    let (mut a, _) = a.checkpoint(path.path(), true).unwrap();
    let lines = (1..=36)
        .map(|i| format!("sensor,tag=x other={i}i {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    put(&mut b, &lines);
    exchange(&mut b, &mut a);
    assert!(a.pending_bytes < 1 << 20);
    assert_eq!(read(&a)[4], Value::Int(1));
    let pinned = a.clone();
    put(&mut a, "sensor,tag=x value=7.0 1");
    assert_eq!(read(&pinned)[3], Value::Null);
    assert_eq!(read(&a)[3], Value::Float(7.));
    assert_eq!(read(&a)[4], Value::Int(1));
    assert_eq!(read(&a)[6].text(), Some(raw.as_str()));
    while j(&a).queued() != 0 {
        exchange(&mut a, &mut b);
    }
    let (_, image) = a.checkpoint(path.path(), true).unwrap();
    let recovered = image.load(path.path()).unwrap();
    assert_eq!(read(&recovered), read(&a));
    assert_eq!(
        recovered.active_digest().unwrap(),
        b.active_digest().unwrap()
    );
}

#[test]
fn verification_reuses_only_unchanged_hours_and_preserves_a_racing_late_write() {
    let path = tempfile::tempdir().unwrap();
    let (mut a, mut b) = pair();
    for t in [-3600000000001i64, -1, 1, 3600000000000] {
        put(&mut a, &format!("sensor,tag=x value=1.0 {t}"));
    }
    exchange(&mut a, &mut b);
    let old = a.clone();
    let original = old.active_digest().unwrap();
    let (flushed, _) = a.checkpoint(path.path(), true).unwrap();
    put(&mut a, "sensor,tag=x other=4i 1\nsensor,tag=x other=9i -1");
    a.adopt(&flushed, old.pending_bytes);
    exchange(&mut a, &mut b);
    assert_eq!(old.active_digest().unwrap(), original);
    let digest = a.active_digest().unwrap();
    assert_eq!(digest, b.active_digest().unwrap());
    // Hold origin and catalog metadata constant, varying just a stored row.
    let t = a
        .databases
        .get_mut("plant")
        .unwrap()
        .tables
        .get_mut("sensor")
        .unwrap();
    let k = t
        .schema
        .key(&[Value::Time(-1), Value::Text("x".into())])
        .unwrap();
    let mut row = t.get(&k).unwrap().unwrap();
    row[4] = Value::Int(90);
    t.put(&k, Some(row.into()), a.index).unwrap();
    assert_ne!(a.active_digest().unwrap(), digest);
}

fn point(s: &State, time: i64) -> Option<Vec<Value>> {
    let t = s.table("plant", "sensor").unwrap();
    let k = t
        .schema
        .key(&[Value::Time(time), Value::Text("x".into())])
        .unwrap();
    t.get(&k).unwrap()
}
fn observe(s: &State, nanos: i64, points: &[(i64, Vec<(usize, Value)>)]) -> Command {
    let schema = &s.table("plant", "sensor").unwrap().schema;
    let batch = points
        .iter()
        .map(|(time, fields)| {
            let mut row = vec![(0, Value::Time(*time)), (1, Value::Text("x".into()))];
            row.extend(fields.iter().cloned());
            row
        })
        .collect();
    let mut cmd = Command::new("plant", s.index, vec![observations(schema, batch).unwrap()]);
    cmd.issued = nanos;
    cmd
}

#[test]
fn newest_measurement_wins_and_fields_complement_each_other() {
    for reverse in [false, true] {
        let (mut a, mut b) = pair();
        let early = observe(
            &a,
            100,
            &[(1, vec![(3, Value::Float(16.)), (4, Value::Int(5))])],
        );
        let late = observe(&b, 200, &[(1, vec![(3, Value::Float(18.))])]);
        publish(&mut a, early).unwrap();
        publish(&mut b, late).unwrap();
        if reverse {
            exchange(&mut b, &mut a);
            exchange(&mut a, &mut b);
        } else {
            exchange(&mut a, &mut b);
            exchange(&mut b, &mut a);
        }
        for s in [&a, &b] {
            assert_eq!(read(s)[3..5], [Value::Float(18.), Value::Int(5)]);
        }
        assert_eq!(j(&b).sql.skipped_fields, 1);
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
        // A correction from the same or the other node replaces the value,
        // also with a clock that runs behind.
        put(&mut a, "sensor,tag=x value=19.0 1");
        put(&mut a, "sensor,tag=x value=20.0 1");
        exchange(&mut a, &mut b);
        assert_eq!(read(&b)[3..5], [Value::Float(20.), Value::Int(5)]);
        // Within one batch the last value wins.
        put(&mut b, "sensor,tag=x value=1.0 1\nsensor,tag=x value=2.0 1");
        exchange(&mut b, &mut a);
        assert_eq!(read(&a)[3], Value::Float(2.));
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
        // An unrelated later update does not renew the age of a value.
        let old = observe(&b, 1000, &[(1, vec![(3, Value::Float(3.))])]);
        publish(&mut b, old).unwrap();
        let other = observe(&a, 2000, &[(1, vec![(4, Value::Int(6))])]);
        publish(&mut a, other).unwrap();
        exchange(&mut b, &mut a);
        exchange(&mut a, &mut b);
        for s in [&a, &b] {
            assert_eq!(read(s)[3..5], [Value::Float(3.), Value::Int(6)]);
        }
        assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    }
}

#[test]
fn newest_measurements_match_a_full_history_oracle() {
    // The oracle keeps the stamp of every field forever.
    let (mut a, mut b) = pair();
    let mut expected = std::collections::BTreeMap::new();
    let mut rnd = 98765u64;
    let mut rand = || {
        rnd = rnd.wrapping_mul(6364136223846793005).wrapping_add(1);
        rnd >> 32
    };
    let dir = tempfile::tempdir().unwrap();
    let mut mixed = 0;
    for i in 1..=1500 {
        let s = if rand() % 2 == 0 { &mut a } else { &mut b };
        let points = (0..3)
            .map(|p| {
                let mut fields = vec![];
                for column in [3, 4] {
                    let value = match rand() % 7 {
                        0 | 1 => continue,
                        2 => Value::Null,
                        _ if column == 3 => Value::Float(i as f64),
                        _ => Value::Int(i),
                    };
                    fields.push((column, value));
                }
                if fields.is_empty() {
                    fields.push((3, Value::Float(i as f64)));
                }
                ((rand() % 7) as i64 + 7 * p, fields)
            })
            .collect::<Vec<_>>();
        let cmd = observe(s, (rand() % 40) as i64 + 10 + i / 3, &points);
        publish(s, cmd).unwrap();
        let stamp = (j(s).local().clock, j(s).policy.writer);
        for (time, fields) in points {
            for (column, value) in fields {
                if expected
                    .get(&(time, column))
                    .is_none_or(|(old, _)| *old < stamp)
                {
                    expected.insert((time, column), (stamp, value));
                }
            }
        }
        match rand() % 13 {
            0 | 1 => exchange(&mut a, &mut b),
            2 => exchange(&mut b, &mut a),
            _ => {}
        }
        for s in [&a, &b] {
            j(s).validate_catalog(s).unwrap();
        }
        mixed += j(&a).sql.mixed().count();
        if i % 90 == 0 {
            let (_, image) = b.checkpoint(dir.path(), true).unwrap();
            b = image.load(dir.path()).unwrap();
        }
        if i % 25 == 0 {
            // A checkpointed queue is delivered one pack at a time.
            while j(&a).queued() + j(&b).queued() != 0 {
                exchange(&mut a, &mut b);
                exchange(&mut b, &mut a);
            }
            assert_eq!(j(&a).heads, j(&b).heads);
            assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
            for (&(time, column), (_, value)) in &expected {
                for s in [&a, &b] {
                    assert_eq!(&point(s, time).unwrap()[column], value, "{time} {column}");
                }
            }
        }
    }
    assert!(mixed > 1000 && j(&a).sql.skipped_fields > 50);
    // Both histories drain once each writer has seen the other.
    for _ in 0..2 {
        let tick = Action::tick("plant", u64::MAX).unwrap();
        let index = a.index + 1;
        a.apply(&tick, index).unwrap();
        exchange(&mut a, &mut b);
        let index = b.index + 1;
        b.apply(&tick, index).unwrap();
        exchange(&mut b, &mut a);
    }
    assert_eq!((j(&a).sql.len(), j(&b).sql.len()), (0, 0));
}

#[test]
fn required_fields_are_writable_on_both_nodes() {
    let (mut a, mut b) = pair();
    let schema = Schema::new(
        "level",
        true,
        vec![
            Column::new("time", Kind::Time, Role::Time),
            Column::new("value", Kind::I64, Role::Field).required(),
            Column::new("other", Kind::I64, Role::Field),
        ],
        vec![],
    )
    .unwrap();
    let cmd = crate::sql::ddl::create(&a, "plant", schema).unwrap();
    publish(&mut a, cmd).unwrap();
    exchange(&mut a, &mut b);
    let missing = proposal(&b, "level other=1i 5");
    assert_eq!(publish(&mut b, missing).unwrap_err().code, "23502");
    put(&mut b, "level value=1i 5");
    exchange(&mut b, &mut a);
    put(&mut a, "level other=3i 5");
    put(&mut b, "level value=2i 5");
    exchange(&mut a, &mut b);
    exchange(&mut b, &mut a);
    for s in [&a, &b] {
        let t = s.table("plant", "level").unwrap();
        let key = t.schema.key(&[Value::Time(5)]).unwrap();
        assert_eq!(
            t.get(&key).unwrap().unwrap()[1..],
            [Value::Int(2), Value::Int(3)]
        );
    }
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
}

/// Metadata as 0.4 wrote it. Records are positional.
#[test]
fn archives_of_the_former_review_load_once_every_dispute_is_decided() {
    let (mut a, _) = pair();
    put(&mut a, "sensor,tag=x value=1.0 1");
    let dir = tempfile::tempdir().unwrap();
    let (_, mut image) = a.checkpoint(dir.path(), false).unwrap();
    let mut dual = image.dual.take().unwrap();
    dual.for_export(None).unwrap();
    let key = a
        .table("plant", "sensor")
        .unwrap()
        .schema
        .key(&[Value::Time(1), Value::Text("x".into())])
        .unwrap();
    let cell = ("plant", "sensor", key, 3usize);
    let zero = Position::default();
    for disputes in [0u64, 1] {
        let field = (0u64, vec![Value::Float(1.), Value::Float(2.)]);
        let old = (
            Policy {
                writer: 1,
                owner: 1,
            },
            "seed",
            [&zero, &zero],
            &zero,
            vec![(&cell, &field)]
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>(),
            disputes,
            std::collections::BTreeMap::<String, u8>::new(),
            std::collections::BTreeMap::from([("request", ("admin", &cell, 1u64))]),
            Vec::<(String, String, i64)>::new(),
            None::<i64>,
            (std::collections::BTreeMap::<u64, u8>::new(), 0u64),
        );
        let bytes = encode(&(old, Vec::<u8>::new())).unwrap();
        let snapshot: Snapshot = decode(&bytes).unwrap();
        assert!(snapshot.delivered());
        let policy = Policy {
            writer: 2,
            owner: 1,
        };
        let seeded = snapshot
            .seed(policy, "next".into())
            .unwrap()
            .checkpoint(dir.path())
            .unwrap();
        image.dual = Some(seeded);
        let loaded = image.load(dir.path());
        if disputes == 0 {
            assert_eq!(read(&loaded.unwrap())[3], Value::Float(1.));
        } else {
            let e = loaded.unwrap_err().to_string();
            assert!(e.contains("1 disputed measurement fields"), "{e}");
        }
    }
}

#[test]
fn graph_drop_racing_a_peer_edit_preserves_shared_signals() -> Result<()> {
    use crate::graph::{
        drop_graph,
        edits::{Edit, Registry},
    };
    use serde_json::json;
    let (mut owner, mut peer) = pair();
    let create = |s: &State, root: &str| -> Result<Command> {
        let edit: Edit = serde_json::from_value(json!({
            "graph":"floor", "createIfMissing":true,"root":root,"expectedRevision":"ABSENT",
            "nodes":[{"id":root,"name":"Room"}]
        }))
        .unwrap();
        Ok(edit.plan(s.database("plant")?, s.index, 100)?.0)
    };
    publish(&mut owner, create(&peer, "old")?)?;
    exchange(&mut owner, &mut peer);
    let edit: Edit = serde_json::from_value(json!({
        "graphId":"floor","expectedRevision":"1",
        "measurements":[{"id":"meter","parent":"old","newSignal":{
            "id":"watts","name":"Power","valueType":"FLOAT64"
        }}]
    }))
    .unwrap();
    let (patch, _) = edit.plan(peer.database("plant")?, peer.index, 200)?;
    publish(&mut peer, patch.clone())?;
    let drop = drop_graph(owner.database("plant")?, owner.index, "floor")?;
    publish(&mut owner, drop)?;
    let replacement = create(&owner, "new")?;
    publish(&mut owner, replacement)?;
    assert!(publish(&mut owner, patch).is_err());
    exchange(&mut owner, &mut peer);
    exchange(&mut peer, &mut owner);
    for s in [&owner, &peer] {
        let db = s.database("plant")?;
        let r = Registry::load(db)?;
        assert!(r.signals.contains_key("watts"));
        let floor = r.topology(db, db.graph("floor")?)?;
        assert_eq!(floor.nodes.len(), 1);
        assert!(floor.nodes.contains_key("new"));
        assert!(floor.links.is_empty());
    }
    assert_eq!(owner.active_digest()?, peer.active_digest()?);
    Ok(())
}

/// One writer has moved its history out of the index. Both still agree on the
/// winning fields, on late points and on the digest.
#[test]
fn writers_agree_when_only_one_keeps_its_index() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b) = pair();
    let long = "x".repeat(2000);
    for t in 0..200 {
        put(
            &mut a,
            &format!("sensor,tag=x value={t}.0,raw=\"\\\"{long}\\\"\" {t}"),
        );
    }
    exchange(&mut a, &mut b);
    let move_all = |s: &mut State| {
        let jobs = s.plan_moves(crate::slices::Limit(1), &[]).0;
        assert!(!jobs.is_empty());
        let mut pinned = s.clone();
        for job in jobs {
            let done = job.run(dir.path(), 0, &Default::default()).unwrap();
            assert!(pinned.swap(&done));
        }
        *s = pinned.checkpoint(dir.path(), false).unwrap().0;
        assert_eq!(s.index_size(), 0);
    };
    move_all(&mut b);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    // Other fields of stored points, a correction and a new point.
    put(&mut b, "sensor,tag=x other=7i 5");
    put(
        &mut a,
        "sensor,tag=x value=-1.0 5\nsensor,tag=x value=3.5 100000",
    );
    exchange(&mut a, &mut b);
    exchange(&mut b, &mut a);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    move_all(&mut b);
    put(&mut a, "sensor,tag=x value=8.0 6");
    exchange(&mut a, &mut b);
    assert_eq!(a.active_digest().unwrap(), b.active_digest().unwrap());
    let rows = |s: &State| s.table("plant", "sensor").unwrap().rows;
    assert_eq!((rows(&a), rows(&b)), (201, 201));
}
