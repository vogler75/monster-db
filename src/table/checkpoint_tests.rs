//! Size of checkpoint files and the rule for merging them. The limits are
//! smaller here, so that a few rows are enough to reach each of them.
use super::*;
use crate::{schema::Column, value::Kind};

const SMALL: Limits = Limits {
    merge_rows: 8,
    file_rows: 64,
    file_bytes: 64 << 10,
    group_rows: 2,
};

struct Fixture {
    dir: tempfile::TempDir,
    table: Table,
    version: u64,
    seed: u64,
    expected: BTreeMap<i64, Option<String>>,
}
/// What one checkpoint did. Files count as new even if their content and
/// therefore their name is the same as before.
struct Saved {
    rows: usize,
    merged: bool,
}
impl Fixture {
    fn new(series: bool) -> Self {
        let columns = if series {
            vec![
                Column::new("time", Kind::Time, Role::Time),
                Column::new("doc", Kind::Text, Role::Field),
            ]
        } else {
            vec![
                Column::new("id", Kind::I64, Role::Attribute),
                Column::new("doc", Kind::Text, Role::Attribute),
            ]
        };
        Self {
            dir: tempfile::tempdir().unwrap(),
            table: Table::new(Schema::new("docs", series, columns, vec![0]).unwrap()),
            version: 0,
            seed: 0x9e37_79b9_7f4a_7c15,
            expected: BTreeMap::new(),
        }
    }
    /// Time series use the ID as the second of the first day of 1970.
    fn row(&self, id: i64, doc: String) -> Row {
        let id = if self.table.schema.series {
            Value::Time(id * 1_000_000_000)
        } else {
            Value::Int(id)
        };
        vec![id, Value::Text(doc)]
    }
    fn key(&self, id: i64) -> Key {
        let row = self.row(id, String::new());
        self.table.schema.key(&row).unwrap()
    }
    fn put(&mut self, id: i64, doc: String) {
        self.version += 1;
        let row = Arc::new(self.row(id, doc.clone()));
        let key = self.key(id);
        self.table.put(&key, Some(row), self.version).unwrap();
        self.expected.insert(id, Some(doc));
    }
    fn delete(&mut self, id: i64) {
        self.version += 1;
        let key = self.key(id);
        self.table.put(&key, None, self.version).unwrap();
        self.expected.insert(id, None);
    }
    /// A short value that differs from all earlier ones.
    fn small(&mut self, id: i64) {
        self.put(id, format!("v{}", self.version));
    }
    /// Random text that compression reduces only by about a quarter. One row
    /// stays below the byte limit of a file, two rows exceed it.
    fn large(&mut self, id: i64) {
        const SYMBOLS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        let doc = (0..SMALL.file_bytes)
            .map(|_| {
                self.seed ^= self.seed << 13;
                self.seed ^= self.seed >> 7;
                self.seed ^= self.seed << 17;
                SYMBOLS[(self.seed >> 20) as usize % SYMBOLS.len()] as char
            })
            .collect();
        self.put(id, doc);
    }
    fn blocks(&self) -> Vec<Arc<Block>> {
        let parts = self.table.parts.values();
        parts.flat_map(|p| p.blocks.iter().cloned()).collect()
    }
    fn stored_rows(&self) -> usize {
        self.blocks().iter().map(|b| b.meta.rows).sum()
    }
    fn checkpoint(&mut self, compact: bool) -> Saved {
        let old = self.blocks();
        self.table = self
            .table
            .checkpoint_within(self.dir.path(), compact, &MergeBudget::default(), &SMALL, 0)
            .unwrap();
        let new = self.blocks();
        let missing = |b: &Arc<Block>, from: &[Arc<Block>]| !from.iter().any(|f| Arc::ptr_eq(f, b));
        Saved {
            rows: new
                .iter()
                .filter(|b| missing(b, &old))
                .map(|b| b.meta.rows)
                .sum(),
            merged: old.iter().any(|b| missing(b, &new)),
        }
    }
    fn reload(&mut self) {
        let dir = self.dir.path();
        self.table =
            Table::load(&self.table.image(), self.version, &|meta| meta.verify(dir)).unwrap();
    }
    /// Restart after the files have not changed for two hours.
    fn age(&mut self) {
        let time = SystemTime::now() - Duration::from_secs(7200);
        for block in self.blocks() {
            let file = std::fs::File::options()
                .write(true)
                .open(&block.path)
                .unwrap();
            file.set_modified(time).unwrap();
        }
        self.reload();
    }
    fn settled(&self) -> bool {
        let mut parts = self.table.parts.values();
        parts.any(|p| p.settled(SystemTime::now(), &SMALL))
    }
    /// Every row has to be found by its key and by a scan, with the document
    /// that belongs to it. A wrong offset in a file would return another one.
    fn verify(&self) {
        for (&id, doc) in &self.expected {
            let row = self.table.get(&self.key(id)).unwrap();
            let want = doc.clone().map(|d| self.row(id, d));
            assert!(row == want, "wrong row {id}");
        }
        let mut rows = self.table.scan(&Filter::default(), &[0, 1]).unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int(id) | Value::Time(id) => id,
            _ => panic!("no ID"),
        });
        let live = self.expected.iter();
        let want = live
            .filter_map(|(&id, doc)| doc.clone().map(|d| self.row(id, d)))
            .collect::<Vec<_>>();
        assert!(rows == want, "wrong rows in a scan");
    }
}

#[test]
fn small_rows_fill_files_up_to_the_row_limit() {
    let mut f = Fixture::new(false);
    let rows = SMALL.file_rows * 2 + SMALL.file_rows / 2;
    for id in 0..rows as i64 {
        f.small(id);
    }
    // Deletion markers take a place in the files as well.
    f.delete(1);
    f.delete(SMALL.file_rows as i64);
    for compact in [false, true] {
        assert_eq!(f.checkpoint(compact).rows, rows);
        let sizes = f.blocks().iter().map(|b| b.meta.rows).collect::<Vec<_>>();
        assert_eq!(
            sizes,
            [SMALL.file_rows, SMALL.file_rows, SMALL.file_rows / 2]
        );
        f.verify();
    }
    f.reload();
    f.verify();
}

#[test]
fn large_rows_fill_files_up_to_the_byte_limit() {
    let mut f = Fixture::new(false);
    for id in 0..20 {
        f.large(id);
    }
    for compact in [false, true] {
        assert_eq!(f.checkpoint(compact).rows, 20);
        let blocks = f.blocks();
        for (i, b) in blocks.iter().enumerate() {
            let size = b.meta.size as usize;
            assert!(size < 2 * SMALL.file_bytes, "file {i} has {size} bytes");
            assert!(
                size >= SMALL.file_bytes || i == blocks.len() - 1,
                "file {i} has only {size} bytes"
            );
        }
        f.verify();
    }
    f.reload();
    f.verify();
}

/// The larger file limit must not make a growing day look fragmented. Each
/// row would be written many times.
#[test]
fn growing_tables_are_not_rewritten() {
    let mut f = Fixture::new(false);
    let step = SMALL.merge_rows + SMALL.merge_rows / 4;
    let mut written = 0;
    for i in 0..40 {
        for id in i * step..(i + 1) * step {
            f.small(id as i64);
        }
        let saved = f.checkpoint(false);
        assert!(!saved.merged, "merged in checkpoint {i}");
        written += saved.rows;
    }
    assert_eq!(written, 40 * step);
    f.verify();
}

#[test]
fn small_files_are_merged() {
    let mut f = Fixture::new(false);
    for id in 0..6 {
        f.small(id);
        assert!(!f.checkpoint(false).merged);
    }
    assert_eq!(f.blocks().len(), 6);
    f.small(6);
    assert!(f.checkpoint(false).merged);
    assert_eq!(f.blocks().len(), 1);
    f.verify();
}

/// The byte limit creates more files than the number of rows suggests. They
/// are full, so merging them again would only write the same files.
#[test]
fn full_files_of_large_rows_are_not_merged_again() {
    let mut f = Fixture::new(false);
    for id in 0..40 {
        f.large(id);
    }
    f.checkpoint(false);
    // Otherwise this test would not cover more files than expected from rows.
    assert!(f.blocks().len() > 2 * 41usize.div_ceil(SMALL.merge_rows));
    let mut merges = vec![];
    for i in 0..60 {
        f.small(40 + i);
        if f.checkpoint(false).merged {
            merges.push(i);
        }
    }
    // Many small files are still a reason to merge, but only once in a while.
    assert!(
        merges.len() == 1 && merges[0] >= 10,
        "merged in checkpoints {merges:?}"
    );
    f.verify();
}

#[test]
fn finished_days_with_large_rows_settle_once() {
    let mut f = Fixture::new(true);
    for id in 0..20 {
        f.large(id);
    }
    f.checkpoint(false);
    let schema = f.table.schema.clone();
    assert!(f.blocks().iter().all(|b| b.time_bounds(&schema).is_some()));
    let full = f.blocks().len();
    f.age();
    assert!(!f.settled(), "{full} full files count as avoidable");
    let saved = f.checkpoint(false);
    assert!(!saved.merged && saved.rows == 0);

    // Late points add small files, which are merged once the day is quiet.
    for id in 20..36 {
        f.small(id);
        assert!(!f.checkpoint(false).merged);
    }
    assert_eq!(f.blocks().len(), full + 16);
    assert!(!f.checkpoint(false).merged, "merged recent files");
    f.age();
    assert!(f.settled());
    assert!(f.checkpoint(false).merged);
    assert!(f.blocks().len() <= full + 1);
    f.verify();

    f.age();
    assert!(!f.settled(), "a merged day would be merged again");
    let saved = f.checkpoint(false);
    assert!(!saved.merged && saved.rows == 0);
    f.verify();
}

/// Old versions must not pile up only because they are in fewer files now.
#[test]
fn replaced_rows_do_not_accumulate() {
    let live = SMALL.merge_rows * 6;
    for updates in [live, live / 5] {
        let mut f = Fixture::new(false);
        for id in 0..live {
            f.small(id as i64);
        }
        f.checkpoint(false);
        assert_eq!(f.blocks().len(), 1);
        let mut merges = 0;
        for i in 0..20 {
            for n in 0..updates {
                f.small(((i * updates + n) % live) as i64);
            }
            merges += usize::from(f.checkpoint(false).merged);
            let stored = f.stored_rows();
            assert!(
                stored <= live + live / 3 + updates,
                "{stored} stored rows for {live} rows after {i} updates of {updates}"
            );
        }
        assert!((1..20).contains(&merges), "{merges} merges");
        f.verify();
    }
}

/// A small table keeps a few files with old versions before it is rewritten.
#[test]
fn small_tables_tolerate_replaced_rows() {
    let mut f = Fixture::new(false);
    for id in 0..SMALL.merge_rows as i64 {
        f.small(id);
    }
    f.checkpoint(false);
    for i in 0..5 {
        f.small(0);
        f.small(1);
        assert!(!f.checkpoint(false).merged, "merged in checkpoint {i}");
    }
    f.small(0);
    assert!(f.checkpoint(false).merged);
    assert_eq!(f.stored_rows(), SMALL.merge_rows);
    f.verify();
}

/// While a day grows, a file per `merge_rows` rows is fine. Afterwards, they
/// become files as large as possible, and a few late points change nothing.
#[test]
fn finished_days_become_full_files() {
    let mut f = Fixture::new(true);
    let step = SMALL.merge_rows as i64 + 2;
    for i in 0..12 {
        for id in i * step..(i + 1) * step {
            f.small(id);
        }
        assert!(!f.checkpoint(false).merged);
    }
    assert_eq!(f.blocks().len(), 12);
    assert!(!f.checkpoint(false).merged, "merged recent files");
    f.age();
    assert!(f.checkpoint(false).merged);
    let rows = |f: &Fixture| f.blocks().iter().map(|b| b.meta.rows).collect::<Vec<_>>();
    assert_eq!(rows(&f), [SMALL.file_rows, 12 * 10 - SMALL.file_rows]);
    f.verify();

    // 120 rows tolerate four more files, a fifth one is worth the work.
    for late in 0..5 {
        f.age();
        assert!(!f.checkpoint(false).merged, "rewritten for {late} files");
        f.small(12 * step + late);
        assert!(!f.checkpoint(false).merged);
    }
    f.age();
    assert!(f.checkpoint(false).merged);
    assert_eq!(f.blocks().len(), 2);
    f.verify();
    f.age();
    assert!(!f.settled(), "a merged day would be merged again");
}
