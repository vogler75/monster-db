//! Every logical result has to be the same whether rows are indexed or not.
use super::*;
use crate::{
    engine::{Change, Command, Image, Mutation, State},
    ingest,
    schema::Key,
    slices::{Finished, Limit},
    table::Table,
};
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicBool;

struct Random(u64);
impl Random {
    fn next(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 20) as usize % n
    }
}
fn table(s: &State) -> &Table {
    s.table("lab", "m").unwrap()
}
/// Prepare on the sliced state and apply the same command to both.
fn write(states: [&mut State; 2], lines: &str) {
    let cmd = ingest::prepare(states[1], "lab", lines, "s", 0).unwrap();
    for s in states {
        s.apply(&cmd, s.index + 1).unwrap();
    }
}
/// Checkpoint a pinned state with the finished slices, while `active` has
/// already applied more commands.
fn publish(active: &mut State, dir: &Path, done: &[Finished], height: State) -> Image {
    let mut pinned = height;
    let purges = |s: &State| format!("{:?}", table(s).purges);
    for f in done {
        // Only a deletion by time can make a slice useless.
        assert!(pinned.swap(f) || purges(&pinned) != "Purges([])");
    }
    let (saved, image) = pinned.checkpoint(dir, false).unwrap();
    if active.index == saved.index {
        *active = saved;
    } else {
        active.adopt(&saved, 0);
    }
    image
}
fn run(jobs: Vec<crate::slices::Job>, dir: &Path) -> Vec<Finished> {
    jobs.iter()
        .map(|j| j.run(dir, 0, &AtomicBool::new(false)).unwrap())
        .collect()
}
fn digest(s: &State) -> [u8; 32] {
    let mut hash = Sha256::new();
    for day in 0..3 {
        let history = crate::active::SqlHistory::default();
        table(s).hash_active(day, &mut hash, &history).unwrap();
    }
    hash.finalize().into()
}
fn scan(t: &Table, f: &Filter, cols: &[usize]) -> Vec<String> {
    let mut rows = t
        .scan(f, cols)
        .unwrap()
        .iter()
        .map(|r| format!("{r:?}"))
        .collect::<Vec<_>>();
    rows.sort();
    rows
}
fn filters(t: &Table, r: &mut Random) -> Vec<Filter> {
    let tag = |name: &str| t.schema.idx(name).unwrap();
    let mut out = vec![Filter::default()];
    let pattern = regex::Regex::new("^b[12]?$").unwrap();
    for _ in 0..6 {
        let start = r.next(2 * 86_400) as i64 * 1_000_000_000;
        let length = [60, 3_600, 90_000][r.next(3)];
        let mut f = Filter {
            start,
            end: start + length * 1_000_000_000,
            ..Filter::default()
        };
        match r.next(4) {
            0 => {
                f.tags.insert(tag("a"), format!("a{}", r.next(3)));
                f.tags.insert(tag("b"), format!("b{}", r.next(3)));
            }
            1 => {
                f.tags.insert(tag("a"), format!("a{}", r.next(3)));
            }
            2 => f.patterns.push((tag("b"), pattern.clone(), true)),
            _ => {}
        }
        out.push(f);
    }
    out
}
fn compare(indexed: &State, sliced: &State, r: &mut Random) {
    let (a, b) = (table(indexed), table(sliced));
    assert_eq!(a.rows, b.rows);
    assert_eq!(
        a.part_rows(0..=3).collect::<Vec<_>>(),
        b.part_rows(0..=3).collect::<Vec<_>>()
    );
    for (left, right) in a.dump().iter().zip(&b.dump()) {
        assert_eq!(left, right);
    }
    assert_eq!(
        indexed.fingerprint().unwrap(),
        sliced.fingerprint().unwrap()
    );
    assert_eq!(digest(indexed), digest(sliced));
    let time = a.schema.time().unwrap();
    for f in filters(a, r) {
        for cols in [a.columns(), vec![time], vec![4, 1]] {
            assert_eq!(scan(a, &f, &cols), scan(b, &f, &cols), "{f:?} {cols:?}");
        }
        let mut times = a
            .scan(&f, &[time])
            .unwrap()
            .into_iter()
            .map(|r| match r[0] {
                Value::Time(t) => t,
                _ => unreachable!(),
            })
            .collect::<Vec<_>>();
        times.sort_unstable();
        // A bound may be too wide, never too narrow.
        for need in [1, 5, 40] {
            for asc in [true, false] {
                let mut bounds = vec![b.tagged_bound(&f, need, asc, || false)];
                if !f.by_tag() {
                    bounds.push(b.regular_bound(f.start, f.end, need, asc));
                }
                for at in bounds.into_iter().flatten() {
                    let n = times
                        .iter()
                        .filter(|t| if asc { **t <= at } else { **t >= at })
                        .count();
                    assert!(n >= need, "{need} {asc} {at} {n} {f:?}");
                }
            }
        }
        let (start, end) = (
            f.start,
            f.start + [0, 1_000_000_000, 59_000_000_000][r.next(3)],
        );
        assert_eq!(
            a.occupied(start, end).unwrap(),
            b.occupied(start, end).unwrap()
        );
    }
}
fn line(r: &mut Random) -> String {
    let b = match r.next(4) {
        3 => String::new(),
        n => format!(",b=b{n}"),
    };
    let fields = ["x=1.5", "y=\"text\"", "x=2,y=\"both\""][r.next(3)];
    // Few distinct times, so that points are often replaced.
    let time = r.next(2) * 86_400 + r.next(300) * 97;
    format!("m,a=a{}{b} {fields} {time}\n", r.next(3))
}
fn delete(states: [&mut State; 2], r: &mut Random) {
    let all = table(states[0]).scan(&Filter::default(), &[0, 1, 2, 3, 4]);
    let rows = all.unwrap();
    let keys = (0..3)
        .filter(|_| !rows.is_empty())
        .map(|_| {
            table(states[0])
                .schema
                .key(&rows[r.next(rows.len())])
                .unwrap()
        })
        .collect::<std::collections::BTreeSet<Key>>();
    if keys.is_empty() {
        return;
    }
    let changes = keys
        .into_iter()
        .map(|key| Mutation { key, row: None })
        .collect();
    let change = Change::write(&table(states[0]).schema, changes);
    let cmd = Command::new("lab", states[0].index, vec![change]);
    for s in states {
        s.apply(&cmd, s.index + 1).unwrap();
    }
}

/// Delete by time on both and compare the number of rows with a scan.
fn purge(states: [&mut State; 2], r: &mut Random) {
    let seconds = [
        r.next(120) * 97 + 50,
        r.next(120) * 97,
        86_400,
        86_400 + r.next(60) * 97,
    ][r.next(4)];
    let before = seconds as i64 * 1_000_000_000 + r.next(2) as i64;
    let old = Filter {
        end: before - 1,
        ..Filter::default()
    };
    let t = table(states[0]);
    let expected = t.scan(&old, &[]).unwrap().len() as u64;
    let change = Change::Purge {
        table: "m".into(),
        id: t.schema.id.clone(),
        revision: t.schema.revision,
        before,
    };
    let cmd = Command::new("lab", states[0].index, vec![change]);
    for s in states {
        let rows = table(s).rows;
        assert_eq!(s.apply(&cmd, s.index + 1).unwrap().affected, expected);
        assert_eq!(table(s).rows, rows - expected);
        assert!(table(s).scan(&old, &[]).unwrap().is_empty());
    }
}

#[test]
fn indexed_and_sliced_rows_are_equivalent() {
    std::thread::scope(|threads| {
        for seed in 1..=8 {
            threads.spawn(move || history(seed, false));
        }
    });
}
#[test]
fn indexed_rows_and_files_for_a_month_are_equivalent() {
    let joins = std::thread::scope(|threads| {
        let all = (1..=8).map(|seed| threads.spawn(move || history(seed, true)));
        let all = all.collect::<Vec<_>>();
        all.into_iter().map(|t| t.join().unwrap()).sum::<usize>()
    });
    assert!(joins >= 8, "{joins}");
}
/// The number of times that days of a month became one file.
fn history(seed: u64, monthly: bool) -> usize {
    let mut r = Random(u64::wrapping_mul(seed, 0x9e37_79b9_7f4a_7c15));
    let dir = tempfile::tempdir().unwrap();
    let mut a = State::initial("lab");
    let mut b = State::initial("lab");
    write([&mut a, &mut b], "m,a=a0,b=b0 x=0,y=\"first\" 0");
    if monthly {
        merge_by_month([&mut a, &mut b], true);
    }
    let mut joins = 0;
    let mut image = None;
    let mut sliced = false;
    for step in 0..60 {
        for _ in 0..1 + r.next(3) {
            let lines = (0..1 + r.next(30))
                .map(|_| line(&mut r))
                .collect::<String>();
            write([&mut a, &mut b], &lines);
        }
        if r.next(3) == 0 {
            delete([&mut a, &mut b], &mut r);
        }
        // Half of the histories also delete by time.
        let purges = seed > 4;
        if purges && r.next(8) == 0 {
            purge([&mut a, &mut b], &mut r);
        }
        let pinned = b.clone();
        let size = pinned.index_size();
        let jobs = match r.next(5) {
            // Move a part, or everything, out of the index.
            0 => pinned.plan_moves(Limit(size * 4 / 3), &[]).0,
            1 => pinned.plan_moves(Limit(size / 2 + 8), &[]).0,
            2 => {
                let seconds = if monthly { 99_999 } else { 9999 };
                pinned
                    .plan_merge(later(seconds), 5, &[])
                    .into_iter()
                    .collect()
            }
            3 if monthly => {
                // First a quiet time, in which each day becomes one slice.
                image = Some(save(&mut b, dir.path()));
                while let Some(job) = b.plan_merge(later(99_999), 5, &[]) {
                    let done = run(vec![job], dir.path());
                    let height = b.clone();
                    image = Some(publish(&mut b, dir.path(), &done, height));
                }
                let job = b.plan_join(5, &[]);
                joins += usize::from(job.is_some());
                job.into_iter().collect()
            }
            _ => vec![],
        };
        let done = run(jobs, dir.path());
        // Commands that arrive while the slices are written.
        if r.next(2) == 0 {
            write([&mut a, &mut b], &line(&mut r));
            delete([&mut a, &mut b], &mut r);
            if purges && r.next(4) == 0 {
                purge([&mut a, &mut b], &mut r);
            }
        }
        if r.next(3) > 0 || !done.is_empty() {
            let height = b.clone();
            if r.next(2) == 0 {
                write([&mut a, &mut b], &line(&mut r));
                delete([&mut a, &mut b], &mut r);
                if purges && r.next(4) == 0 {
                    purge([&mut a, &mut b], &mut r);
                    write([&mut a, &mut b], &line(&mut r));
                }
            }
            image = Some(publish(&mut b, dir.path(), &done, height));
        }
        sliced |= b.has_slices();
        if r.next(4) == 0 {
            clear_cache();
        }
        if step % 6 == 0 {
            compare(&a, &b, &mut r);
        }
        if r.next(6) == 0
            && let Some(image) = image.as_ref().filter(|i| i.index == b.index)
        {
            let data = rmp_serde::to_vec(image).unwrap();
            let image: Image = rmp_serde::from_slice(&data).unwrap();
            let limit = [usize::MAX, size / 2 + 1][r.next(2)];
            let verify = |s: &Segment| s.verify(dir.path());
            b = image.load_with(dir.path(), limit, &verify).unwrap();
            // Files of the image stay referenced until the next one.
            let live = b.files().map(|f| f.meta.hash.clone());
            let live = live.collect::<std::collections::HashSet<_>>();
            assert!(image.table_files().all(|f| live.contains(&f.hash)));
            compare(&a, &b, &mut r);
        }
    }
    assert!(sliced);
    compare(&a, &b, &mut r);
    let whole = b.checkpoint(dir.path(), true).unwrap().0;
    compare(&a, &whole, &mut r);
    joins
}

fn later(seconds: u64) -> std::time::SystemTime {
    std::time::SystemTime::now() + std::time::Duration::from_secs(seconds)
}
fn merge_by_month<const N: usize>(states: [&mut State; N], monthly: bool) {
    change_merging(states, |e| e.monthly = monthly);
}
fn change_merging<const N: usize>(
    states: [&mut State; N],
    edit: impl Fn(&mut crate::schema::Extras),
) {
    // One command for all, because its request ID is part of the state.
    let mut schema = (*table(states[0]).schema).clone();
    let expected = Some(schema.revision);
    schema.revision += 1;
    edit(&mut schema.extras);
    let change = Change::Schema {
        schema,
        expected,
        guard_data: false,
    };
    let cmd = Command::new("lab", states[0].index, vec![change]);
    for s in states {
        s.apply(&cmd, s.index + 1).unwrap();
    }
}
/// Run background work until nothing is left. Returns the number of files written.
fn settle(s: &mut State, dir: &Path, today: i64) -> usize {
    let mut n = 0;
    loop {
        let job = s.plan_merge(later(99_999), today, &[]);
        let Some(job) = job.or_else(|| s.plan_join(today, &[])) else {
            return n;
        };
        let done = run(vec![job], dir);
        let height = s.clone();
        publish(s, dir, &done, height);
        n += 1;
        assert!(n < 200, "the work never ends");
    }
}
fn names(s: &State) -> std::collections::BTreeSet<String> {
    s.files().map(|b| b.meta.hash.clone()).collect()
}
fn add(s: &mut State, lines: &str) {
    let cmd = ingest::prepare(s, "lab", lines, "s", 0).unwrap();
    s.apply(&cmd, s.index + 1).unwrap();
}
fn save(s: &mut State, dir: &Path) -> Image {
    let (saved, image) = s.checkpoint(dir, false).unwrap();
    *s = saved;
    image
}
fn reload(image: &Image, dir: &Path) -> State {
    let image: Image = rmp_serde::from_slice(&rmp_serde::to_vec(image).unwrap()).unwrap();
    image.load(dir).unwrap()
}

/// January has the days 0 to 30. Each finished day joins the file of its month.
#[test]
fn finished_days_join_the_file_of_their_month() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut s = State::initial("lab");
    add(&mut s, "m,a=a0 x=0 0");
    merge_by_month([&mut s], true);
    for day in 0..33 {
        let lines = (0..20).map(|i| format!("m,a=a{} x={i} {}\n", i % 2, day * 86_400 + i * 60));
        add(&mut s, &lines.collect::<String>());
        save(&mut s, dir);
        settle(&mut s, dir, day);
        // Files of the month, and one for the current day.
        let months = if day > 31 { 2 } else { 1 };
        assert!(names(&s).len() <= months + 2, "{day} {:?}", names(&s).len());
    }
    settle(&mut s, dir, 33);
    assert_eq!(names(&s).len(), 2, "January and February");
    assert_eq!((table(&s).rows, s.index_size()), (33 * 20, 0));
    let listed = table(&s).segments().map(|f| (f.source, f.rows, f.bounds));
    let listed = listed.collect::<Vec<_>>();
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().any(|f| f.1 == 31 * 20), "{listed:?}");
    let print = s.fingerprint().unwrap();

    // Days of one file share it after a restart, and it is counted once.
    let image = save(&mut s, dir);
    assert_eq!(image.table_files().count(), 2);
    let mut s = reload(&image, dir);
    assert_eq!(s.files().count(), 2);
    assert_eq!(s.fingerprint().unwrap(), print);

    // A late value and a correction first get a file of their own.
    add(&mut s, "m,a=late x=1 432000\nm,a=a0 x=99 432000");
    save(&mut s, dir);
    assert_eq!(names(&s).len(), 3);
    assert!(s.plan_merge(later(7200), 33, &[]).is_none(), "too early");
    let print = s.fingerprint().unwrap();
    settle(&mut s, dir, 33);
    assert_eq!((names(&s).len(), s.index_size()), (2, 0));
    assert_eq!(s.fingerprint().unwrap(), print);
    let all = table(&s).segments().map(|f| f.rows).sum::<usize>();
    assert_eq!(all, 33 * 20 + 1, "no replaced rows are left");

    // A deletion by time leaves unused rows until they are worth the work.
    let t = table(&s);
    let change = Change::Purge {
        table: "m".into(),
        id: t.schema.id.clone(),
        revision: t.schema.revision,
        before: 20 * 86_400 * 1_000_000_000 + 1,
    };
    let cmd = Command::new("lab", s.index, vec![change]);
    s.apply(&cmd, s.index + 1).unwrap();
    let print = s.fingerprint().unwrap();
    assert_eq!(table(&s).rows, 13 * 20 - 1);
    assert_eq!(settle(&mut s, dir, 33), 1);
    let all = table(&s).segments().map(|f| f.rows).sum::<usize>();
    assert_eq!(all, 13 * 20 - 1);
    let image = save(&mut s, dir);
    assert_eq!(reload(&image, dir).fingerprint().unwrap(), print);

    // Back to days: what is in a file for a month stays there.
    let before = names(&s);
    merge_by_month([&mut s], false);
    assert_eq!(settle(&mut s, dir, 33), 0);
    assert_eq!(names(&s), before);
}

/// A finished day leaves the index and keeps one file. It can stay as it is for
/// some days first, which also holds back the file for a month.
#[test]
fn finished_days_become_one_slice_once_they_are_old_enough() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut s = State::initial("lab");
    for day in 0..4 {
        // More rows than fit in one checkpoint file would also become one slice.
        for part in 0..3 {
            let lines = (0..10).map(|i| format!("m,a=a x={i} {}\n", day * 86_400 + part * 60 + i));
            add(&mut s, &lines.collect::<String>());
            save(&mut s, dir);
        }
    }
    let dump = table(&s).dump();
    assert_eq!((names(&s).len(), s.slice_totals().0), (12, 0));
    assert!(s.plan_merge(later(1800), 3, &[]).is_none(), "too recent");
    // Each of these days can become a slice in an hour, but never before it ends.
    let now = crate::value::now();
    let in_an_hour = now + 3600 * 1_000_000_000;
    let times = table(&s).merge_times(now).collect::<Vec<_>>();
    assert_eq!(times.iter().map(|t| t.0).collect::<Vec<_>>(), [0, 1, 2, 3]);
    let near = |at: i64| (in_an_hour - at).abs() < 60 * 1_000_000_000;
    assert!(times.iter().all(|t| near(t.1)), "{times:?}");
    assert!(
        table(&s).merge_times(in_an_hour).all(|t| t.1 == in_an_hour),
        "due"
    );
    change_merging([&mut s], |e| e.merge_after_days = 3650 * 10);
    let held = table(&s)
        .merge_times(now)
        .map(|(day, at)| at - day * crate::schema::DAY);
    assert!(held.into_iter().all(|at| at == 36_501 * crate::schema::DAY));
    change_merging([&mut s], |e| e.merge_after_days = 2);
    assert_eq!(settle(&mut s, dir, 2), 0);
    assert_eq!(settle(&mut s, dir, 3), 1);
    assert_eq!((names(&s).len(), s.slice_totals().0), (10, 1));
    change_merging([&mut s], |e| e.merge_after_days = 0);
    assert_eq!(settle(&mut s, dir, 3), 2);
    assert_eq!((names(&s).len(), s.slice_totals().0), (6, 3));
    assert_eq!(settle(&mut s, dir, 4), 1);
    assert_eq!((names(&s).len(), s.index_size()), (4, 0));
    let same = |s: &State| {
        // The setting is a part of the schema.
        let mut s = s.clone();
        change_merging([&mut s], |e| *e = Default::default());
        table(&s).rows == 120 && table(&s).dump() == dump
    };
    assert!(same(&s));

    assert_eq!(table(&s).merge_times(now).count(), 0, "all days are merged");

    // The same with a file for the month, whose days are all single slices.
    change_merging([&mut s], |e| (e.monthly, e.merge_after_days) = (true, 2));
    assert_eq!(settle(&mut s, dir, 4), 1);
    assert_eq!(names(&s).len(), 3, "two days wait");
    assert_eq!(settle(&mut s, dir, 6), 1);
    assert_eq!(names(&s).len(), 1);
    let image = save(&mut s, dir);
    assert!(same(&s) && same(&reload(&image, dir)));
}

#[test]
fn a_full_file_gets_a_successor() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut s = State::initial("lab");
    add(&mut s, "m,a=a0 x=0 0");
    let mut r = Random(77);
    let mut written = 0;
    for day in 0..28 {
        let value = |r: &mut Random| r.next(1 << 40) as f64 / 7.0;
        let lines = (0..300).map(|i| format!("m,a=a x={} {}\n", value(&mut r), day * 86_400 + i));
        let lines = lines.collect::<String>();
        add(&mut s, &lines);
        if day == 0 {
            merge_by_month([&mut s], true);
        }
        save(&mut s, dir);
        written += settle(&mut s, dir, day + 1);
    }
    let files = table(&s).segments().map(|f| f.rows).collect::<Vec<_>>();
    assert!((3..=10).contains(&files.len()), "{files:?}");
    assert!(written <= 2 * 28, "{written}");
    assert_eq!(files.iter().sum::<usize>(), 28 * 300 + 1);
}

/// The index shrinks, late points only cost their own keys, and merges end with
/// one slice for a finished day.
#[test]
fn a_backfill_stays_within_its_limit() {
    let dir = tempfile::tempdir().unwrap();
    let limit = Limit(200_000);
    let mut s = State::initial("lab");
    let mut most = 0;
    for hour in 0..24 {
        let mut lines = String::new();
        for i in 0..200 {
            lines += &format!("m,a=a{} x={i} {}\n", i % 5, hour * 3600 + i * 18);
        }
        let cmd = ingest::prepare(&s, "lab", &lines, "s", 0).unwrap();
        s.apply(&cmd, s.index + 1).unwrap();
        most = most.max(s.index_size());
        let done = run(s.plan_moves(limit, &[]).0, dir.path());
        let height = s.clone();
        publish(&mut s, dir.path(), &done, height);
        assert!(s.index_size() <= limit.high(), "{}", s.index_size());
    }
    assert!(most < limit.0, "{most}");
    assert_eq!(table(&s).rows, 24 * 200);
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(9999);
    while let Some(job) = s.plan_merge(later, 5, &[]) {
        let done = run(vec![job], dir.path());
        let height = s.clone();
        publish(&mut s, dir.path(), &done, height);
    }
    assert_eq!(s.slice_totals().0, 1);

    let before = s.index_size();
    let cmd = ingest::prepare(&s, "lab", "m,a=a1 x=5 18\nm,a=late x=5 19", "s", 0).unwrap();
    s.apply(&cmd, s.index + 1).unwrap();
    assert_eq!(table(&s).rows, 24 * 200 + 1);
    assert!(s.index_size() - before < 1000);
}

/// A replica must stop on a damaged slice, not skip the row or reject it.
#[test]
fn an_unreadable_slice_is_no_outcome_of_a_command() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = State::initial("lab");
    let cmd = ingest::prepare(&s, "lab", "m,a=a x=1 60", "s", 0).unwrap();
    s.apply(&cmd, 1).unwrap();
    let done = run(s.plan_moves(Limit(1), &[]).0, dir.path());
    let height = s.clone();
    publish(&mut s, dir.path(), &done, height);
    assert_eq!(s.index_size(), 0);
    let sources = table(&s).segments().map(|f| f.source).collect::<Vec<_>>();
    assert_eq!(sources, ["slice"]);
    let cmd = ingest::prepare(&s, "lab", "m,a=a x=2 60", "s", 0).unwrap();
    for file in std::fs::read_dir(dir.path()).unwrap() {
        std::fs::write(file.unwrap().path(), b"damaged").unwrap();
    }
    assert_eq!(s.apply(&cmd, 2).unwrap_err().code, "58030");
}

/// Several pages and groups of one series, read through exact positions.
#[test]
fn lookups_find_rows_in_any_page() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = State::initial("lab");
    let lines = (0..20_000)
        .map(|i| format!("m,a=a{} x={i} {i}\n", i % 2))
        .collect::<String>();
    let cmd = ingest::prepare(&s, "lab", &lines, "s", 0).unwrap();
    s.apply(&cmd, 1).unwrap();
    let done = run(s.plan_moves(Limit(1), &[]).0, dir.path());
    let height = s.clone();
    publish(&mut s, dir.path(), &done, height);
    let t = table(&s);
    assert_eq!(s.index_size(), 0);
    let (tag, time, x) = (
        t.schema.idx("a").unwrap(),
        t.schema.time().unwrap(),
        t.schema.idx("x").unwrap(),
    );
    for i in [0, 1, 2047, 2048, 9_999, 19_999] {
        let mut row = vec![Value::Null; t.schema.columns.len()];
        row[tag] = Value::Text(format!("a{}", i % 2));
        row[time] = Value::Time(i * 1_000_000_000);
        let key = t.schema.key(&row).unwrap();
        assert_eq!(t.version(&key).unwrap(), 1);
        assert_eq!(t.get(&key).unwrap().unwrap()[x], Value::Float(i as f64));
        row[tag] = Value::Text(format!("a{}", (i + 1) % 2));
        assert!(!t.exists(&t.schema.key(&row).unwrap()).unwrap());
    }
}
