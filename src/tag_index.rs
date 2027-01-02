//! Derived, node-local series directory for immutable bulk history. Never part
//! of the replicated state. A missing or invalid directory costs a rebuild.
use crate::schema::Role;
use crate::{
    error::{Error, Result},
    storage,
    table::{Filter, Table},
    value::{Row, Value},
};
use datafusion::arrow::array::{Array, StringArray};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    io::Write,
    path::Path,
    sync::{Arc, OnceLock},
};

// Empty tags are forbidden in stored keys. Use the empty string for absent tags.
type Series = Vec<String>;
pub(crate) type Directory = Arc<OnceLock<Option<Index>>>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Index {
    // Exact tag tuples, plus the IDs present in each disjoint time segment.
    series: Vec<Series>,
    runs: Vec<(String, Vec<u32>)>,
}

const MAX_BYTES: usize = 64 << 20;

fn load(path: &Path) -> Option<Index> {
    if path.metadata().ok()?.len() > MAX_BYTES as u64 {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    let (checksum, data) = bytes.split_at_checked(32)?;
    if checksum != &Sha256::digest(data)[..] {
        return None;
    }
    let index: Index = rmp_serde::from_slice(data).ok()?;
    if index
        .runs
        .iter()
        .any(|(_, ids)| ids.iter().any(|&i| i as usize >= index.series.len()))
    {
        return None;
    }
    Some(index)
}
impl Table {
    /// Postings of the leading runs that an earlier index also has, in any
    /// order. Series of other runs are left out.
    fn reusable(&self, old: &Index) -> Index {
        let postings = old.runs.iter().map(|(label, ids)| (label.as_str(), ids));
        let postings = postings.collect::<HashMap<_, _>>();
        let mut ids = vec![None; old.series.len()];
        let mut index = Index::default();
        for run in self.runs.values() {
            let label = run.label();
            let Some(found) = postings.get(label.as_str()) else {
                break;
            };
            let found = found.iter().map(|&id| {
                *ids[id as usize].get_or_insert_with(|| {
                    index.series.push(old.series[id as usize].clone());
                    index.series.len() as u32 - 1
                })
            });
            let mut found = found.collect::<Vec<_>>();
            found.sort_unstable();
            index.runs.push((label, found));
        }
        index
    }
    /// Keep a complete index when whole runs have moved to merged files. Each
    /// new run has the series of the earlier ones in its time range.
    pub(crate) fn regroup_tags(&self, starts: &[i64]) -> Directory {
        let Some(Some(old)) = self.directory.get() else {
            return self.directory.clone();
        };
        if old.runs.len() != starts.len() {
            return Default::default();
        }
        let mut next = 0;
        let mut runs = Vec::with_capacity(self.runs.len());
        for run in self.runs.values() {
            let first = next;
            while starts.get(next).is_some_and(|&t| t <= run.meta.end) {
                next += 1;
            }
            let ids = old.runs[first..next].iter().flat_map(|(_, ids)| ids);
            let ids = ids.copied().collect::<BTreeSet<_>>();
            runs.push((run.label(), ids.into_iter().collect()));
        }
        let series = old.series.clone();
        Arc::new(OnceLock::from(Some(Index { series, runs })))
    }
    pub(crate) fn build_tags(&self, mut progress: impl FnMut(usize)) -> Result<()> {
        if self.runs.is_empty() || self.directory.get().is_some() {
            return Ok(());
        }
        let dir = self
            .runs
            .values()
            .next()
            .unwrap()
            .block
            .path
            .parent()
            .unwrap();
        let path = dir.join(format!(
            "tags-v1-{}.idx",
            storage::hex(&Sha256::digest(self.schema.id.as_bytes()))
        ));
        let tags = self.schema.indices(Role::Tag).collect::<Vec<_>>();
        if tags.is_empty() {
            self.directory.set(None).ok();
            return Ok(());
        }
        let mut index = load(&path)
            .filter(|i| i.series.iter().all(|s| s.len() <= tags.len()))
            .unwrap_or_default();
        // New tags come last and are absent in all earlier segments.
        for s in &mut index.series {
            s.resize(tags.len(), String::new());
        }
        // Reuse only an exact prefix. A reordered backfill or replacement
        // invalidates all postings and the union of series.
        if index.runs.len() > self.runs.len()
            || index
                .runs
                .iter()
                .zip(self.runs.values())
                .any(|((label, _), run)| label != &run.label())
        {
            index = self.reusable(&index)
        }
        let cached = index.runs.len();
        if cached < self.runs.len() {
            progress(cached);
            let mut ids: BTreeMap<Series, u32> = index
                .series
                .iter()
                .enumerate()
                .map(|(i, s)| (s.clone(), i as u32))
                .collect();
            let mut size = index
                .series
                .iter()
                .map(|s| 192 + s.iter().map(|x| x.len() + 24).sum::<usize>())
                .sum::<usize>()
                + index
                    .runs
                    .iter()
                    .map(|(_, v)| 128 + 4 * v.len())
                    .sum::<usize>();
            for run in self.runs.values().skip(cached) {
                run.block.confirm()?;
                let mut unique = BTreeSet::new();
                let filter = Filter {
                    start: run.meta.start,
                    end: run.meta.end,
                    ..Default::default()
                };
                self.bulk_batches(&filter, &tags, |b| {
                    let arrays = b
                        .columns()
                        .iter()
                        .map(|a| {
                            a.as_any()
                                .downcast_ref::<StringArray>()
                                .ok_or_else(|| Error::internal("bad tag type"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let mut previous: Option<usize> = None;
                    fn label(a: &StringArray, i: usize) -> &str {
                        if a.is_null(i) { "" } else { a.value(i) }
                    }
                    for i in 0..b.num_rows() {
                        if previous
                            .is_some_and(|j| arrays.iter().all(|a| label(a, i) == label(a, j)))
                        {
                            continue;
                        }
                        previous = Some(i);
                        let key = arrays
                            .iter()
                            .map(|a| label(a, i).to_owned())
                            .collect::<Series>();
                        let id = *ids.entry(key.clone()).or_insert_with(|| {
                            size += 192 + key.iter().map(|x| x.len() + 24).sum::<usize>();
                            let id = index.series.len() as u32;
                            index.series.push(key);
                            id
                        });
                        if unique.insert(id) {
                            size += 4
                        }
                        if size > MAX_BYTES / 2 {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })?;
                size += 128;
                if size > MAX_BYTES / 2 {
                    self.directory.set(None).ok();
                    return Ok(());
                }
                index.runs.push((run.label(), unique.into_iter().collect()));
                progress(index.runs.len());
            }
            let bytes = rmp_serde::to_vec(&index).map_err(Error::internal)?;
            if bytes.len() + 32 <= MAX_BYTES {
                let save = || -> std::io::Result<()> {
                    let mut tmp = storage::stage(dir)?;
                    tmp.write_all(&Sha256::digest(&bytes))?;
                    tmp.write_all(&bytes)?;
                    tmp.as_file().sync_all()?;
                    tmp.persist(&path)?;
                    Ok(())
                };
                if let Err(e) = save() {
                    tracing::warn!("tag cache write failed: {e}")
                }
            }
        }
        self.directory.set(Some(index)).ok();
        Ok(())
    }

    /// Start times of the sealed runs with a series that passes the tag
    /// predicates. Nothing without such predicates or without a directory,
    /// then every run has to be read.
    pub(crate) fn runs_holding(&self, f: &Filter) -> Option<HashSet<i64>> {
        #[cfg(feature = "test-controls")]
        if crate::scan_stats::forced() {
            return None;
        }
        if !f.by_tag() {
            return None;
        }
        let index = self.directory.get()?.as_ref()?;
        if index.runs.len() != self.runs.len() {
            return None;
        }
        let tags = self.schema.indices(Role::Tag).collect::<Vec<_>>();
        let place = |i: usize| tags.binary_search(&i).ok();
        // An absent tag is the empty string here and in the row filter.
        let equal = f
            .tags
            .iter()
            .map(|(&i, v)| Some((place(i)?, v)))
            .collect::<Option<Vec<_>>>()?;
        let patterns = f
            .patterns
            .iter()
            .map(|(i, re, positive)| Some((place(*i)?, re, *positive)))
            .collect::<Option<Vec<_>>>()?;
        let sets = f
            .sets
            .iter()
            .map(|(i, set)| Some((place(*i)?, set)))
            .collect::<Option<Vec<_>>>()?;
        let wanted = index
            .series
            .iter()
            .map(|s| {
                equal.iter().all(|&(i, v)| &s[i] == v)
                    && patterns
                        .iter()
                        .all(|&(i, re, positive)| re.is_match(&s[i]) == positive)
                    && sets
                        .iter()
                        .all(|&(i, set)| !s[i].is_empty() && set.contains(&s[i]))
            })
            .collect::<Vec<_>>();
        Some(
            self.runs
                .keys()
                .zip(&index.runs)
                .filter(|(_, (_, ids))| ids.iter().any(|&id| wanted[id as usize]))
                .map(|(&start, _)| start)
                .collect(),
        )
    }

    /// Emit one representative per series for complete segments. For a time
    /// range that cuts through a segment only actual matching points qualify.
    /// Callers must still evaluate tag predicates and deduplicate, including
    /// ordinary rows, against the same pinned snapshot.
    pub(crate) fn visit_tags(
        &self,
        f: &Filter,
        cols: &[usize],
        mut emit: impl FnMut(Vec<Row>) -> Result<bool>,
    ) -> Result<()> {
        let Some(Some(index)) = self.directory.get() else {
            return self.visit(f, cols, emit);
        };
        let tags = self.schema.indices(Role::Tag).collect::<Vec<_>>();
        if cols
            .iter()
            .any(|&i| !matches!(self.schema.columns[i].role, Role::Tag | Role::Time))
        {
            return self.visit(f, cols, emit);
        }
        if f.start > f.end {
            return Ok(());
        }
        let all = f.start == i64::MIN && f.end == i64::MAX;
        let mut present = vec![all; index.series.len()];
        let mut stamp = f.start;
        if !all {
            let kinds = cols
                .iter()
                .map(|&i| self.schema.columns[i].kind)
                .collect::<Vec<_>>();
            for (run, (_, ids)) in self.runs.values().zip(&index.runs) {
                if run.meta.start > f.end {
                    break;
                }
                if run.meta.end < f.start {
                    continue;
                }
                if run.meta.start >= f.start && run.meta.end <= f.end {
                    stamp = run.meta.start;
                    for &id in ids {
                        present[id as usize] = true
                    }
                } else {
                    let mut edge = f.clone();
                    edge.start = edge.start.max(run.meta.start);
                    edge.end = edge.end.min(run.meta.end);
                    let mut more = true;
                    self.bulk_batches(&edge, cols, |batch| {
                        more = emit(crate::columnar::rows(&batch, &kinds)?)?;
                        Ok(more)
                    })?;
                    if !more {
                        return Ok(());
                    }
                }
            }
        }
        let mut batch = Vec::new();
        for (s, include) in index.series.iter().zip(present) {
            if include {
                batch.push(
                    cols.iter()
                        .map(|&i| {
                            if self.schema.columns[i].role == Role::Time {
                                Value::Time(stamp)
                            } else {
                                let label = &s[tags.binary_search(&i).expect("tag column")];
                                if label.is_empty() {
                                    Value::Null
                                } else {
                                    Value::Text(label.clone())
                                }
                            }
                        })
                        .collect(),
                );
                if batch.len() == 512 && !emit(std::mem::take(&mut batch))? {
                    return Ok(());
                }
            }
        }
        if !batch.is_empty() && !emit(batch)? {
            return Ok(());
        }
        self.visit_regular(f, cols, emit)
    }
}
