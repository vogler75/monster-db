//! Idempotent request outcomes are replicated metadata. Keep a small tail
//! inline in the manifest, and checkpoint older outcomes as immutable
//! Parquet blocks. A joining learner downloads them just like table files.
//! The live index and expiration order remain independent of compaction.
use crate::{
    engine::{REQUEST_RETENTION, Receipt, Token},
    error::{Error, Result},
    schema::{Column, Role, Schema},
    storage::{Block, DiskRow, Options, Segment},
    value::{Kind, Row, Value},
};
use imbl::{OrdMap, OrdSet, Vector};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};

const INLINE_ROWS: usize = 1024;
const INLINE_BYTES: usize = 256 << 10;
const MAX_ROWS: usize = 8192;
const MAX_BYTES: usize = 8 << 20;
type Key = Arc<str>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Pages {
    pub cutoff: i64,
    pub blocks: Vec<Segment>,
}

#[derive(Debug, Clone, Default)]
pub struct Ledger {
    index: OrdMap<Key, Arc<Receipt>>,
    expiry: OrdSet<(i64, Key)>,
    pending: OrdMap<Key, u64>,
    files: Vector<(i64, Arc<Block>)>,
    cutoff: i64,
}

fn schema() -> Schema {
    Schema {
        id: "receipt-v1".into(),
        name: "receipts".into(),
        series: false,
        revision: 1,
        primary: vec![0],
        columns: vec![
            Column::new("request", Kind::Text, Role::Attribute),
            Column::new("fingerprint", Kind::Text, Role::Attribute),
            Column::new("expires", Kind::I64, Role::Attribute),
            Column::new("outcome", Kind::Text, Role::Attribute),
        ],
        extras: Default::default(),
    }
}

impl Ledger {
    pub fn get(&self, key: &str) -> Option<&Receipt> {
        self.index.get(key).map(AsRef::as_ref)
    }
    pub fn count(&self) -> usize {
        self.index.len()
    }
    pub fn files(&self) -> impl Iterator<Item = &Arc<Block>> {
        self.files.iter().map(|(_, b)| b)
    }
    // Only advance logical time from a replicated command. A follower's
    // wall clock or a different checkpoint schedule cannot expire an ID.
    pub fn advance(&mut self, issued: i64) {
        self.cutoff = self.cutoff.max(issued);
        while let Some((at, key)) = self.expiry.iter().next().cloned() {
            if at > self.cutoff {
                break;
            }
            self.index.remove(&key);
            self.pending.remove(&key);
            self.expiry.remove(&(at, key));
        }
    }
    pub fn record(&mut self, token: &Token, version: u64, outcome: Result<crate::engine::Applied>) {
        let expires = self
            .cutoff
            .saturating_add(REQUEST_RETENTION * 1_000_000_000);
        let receipt = Receipt {
            fingerprint: token.fingerprint.clone(),
            expires,
            outcome,
        };
        let key: Key = token.key.as_str().into();
        self.pending.insert(key.clone(), version);
        self.expiry.insert((expires, key.clone()));
        self.index.insert(key, Arc::new(receipt));
    }
    fn restore(&mut self, key: &str, r: Receipt, version: Option<u64>, height: u64) -> Result<()> {
        if r.expires <= self.cutoff {
            return Ok(());
        }
        if r.fingerprint.len() != 64
            || !r.fingerprint.bytes().all(|c| c.is_ascii_hexdigit())
            || r.outcome.as_ref().is_ok_and(|a| a.index > height)
            || self.index.contains_key(key)
        {
            return Err(Error::internal("invalid or duplicate retry receipt"));
        }
        let key: Key = key.into();
        if let Some(i) = version {
            self.pending.insert(key.clone(), i);
        }
        self.expiry.insert((r.expires, key.clone()));
        self.index.insert(key, Arc::new(r));
        Ok(())
    }
    pub fn load(
        dir: &Path,
        tail: &OrdMap<String, Receipt>,
        pages: &Pages,
        height: u64,
    ) -> Result<Self> {
        let mut ledger = Self {
            cutoff: pages.cutoff,
            ..Self::default()
        };
        let schema = schema();
        for segment in &pages.blocks {
            if segment.rows == 0 || segment.rows > MAX_ROWS || segment.columns != 4 {
                return Err(Error::internal("invalid retry segment dimensions"));
            }
            let block = Block::open(dir, segment.clone())?;
            let offsets = (0..segment.rows).collect::<Vec<_>>();
            let mut last = i64::MIN;
            for row in block.read(&schema, &offsets, &[0, 1, 2, 3])? {
                let [
                    Value::Text(key),
                    Value::Text(fingerprint),
                    Value::Int(expires),
                    Value::Text(encoded),
                ] = row.as_slice()
                else {
                    return Err(Error::internal("invalid retry segment row"));
                };
                last = last.max(*expires);
                let r = Receipt {
                    fingerprint: fingerprint.clone(),
                    expires: *expires,
                    outcome: serde_json::from_str(encoded).map_err(Error::internal)?,
                };
                ledger.restore(key, r, None, height)?;
            }
            ledger.files.push_back((last, block));
        }
        for (k, v) in tail {
            ledger.restore(k, v.clone(), Some(height), height)?;
        }
        Ok(ledger)
    }
    fn persist(&mut self, dir: &Path, rows: &[(Key, u64, Row)]) -> Result<()> {
        let items = rows
            .iter()
            .map(|(key, index, row)| DiskRow {
                key: key.as_bytes(),
                version: *index,
                row: Some(row.as_slice()),
            })
            .collect::<Vec<_>>();
        let last = rows
            .iter()
            .map(|(key, _, _)| self.index[key].expires)
            .max()
            .ok_or_else(|| Error::internal("empty retry block"))?;
        let block = Block::write(dir, &schema(), &items, &Options::default())?;
        self.files.push_back((last, block));
        Ok(())
    }
    pub fn checkpoint(&mut self, dir: &Path) -> Result<(OrdMap<String, Receipt>, Pages)> {
        self.files.retain(|(last, _)| *last > self.cutoff);
        let mut tail = OrdMap::new();
        let mut spill = self.pending.len() >= INLINE_ROWS;
        if !spill {
            let mut size = 0;
            for key in self.pending.keys() {
                let r = self.index[key].as_ref();
                size += key.len() + rmp_serde::to_vec(r).map_err(Error::internal)?.len() + 8;
                if size >= INLINE_BYTES {
                    spill = true;
                    break;
                }
                tail.insert(key.to_string(), r.clone());
            }
        }
        if spill {
            tail.clear();
            let pending = std::mem::take(&mut self.pending);
            let mut batch = Vec::new();
            let mut size = 0;
            for (key, index) in pending {
                let r = &self.index[&key];
                let encoded = serde_json::to_string(&r.outcome).map_err(Error::internal)?;
                size += key.len() + encoded.len() + r.fingerprint.len() + 64;
                batch.push((
                    key.clone(),
                    index,
                    vec![
                        Value::Text(key.to_string()),
                        Value::Text(r.fingerprint.clone()),
                        Value::Int(r.expires),
                        Value::Text(encoded),
                    ],
                ));
                if batch.len() >= MAX_ROWS || size >= MAX_BYTES {
                    self.persist(dir, &batch)?;
                    batch.clear();
                    size = 0;
                }
            }
            if !batch.is_empty() {
                self.persist(dir, &batch)?
            }
        }
        let pages = Pages {
            cutoff: self.cutoff,
            blocks: self.files().map(|b| b.meta.clone()).collect(),
        };
        Ok((tail, pages))
    }
    pub fn adopt(&mut self, older: &Self, height: u64) {
        self.files = older.files.clone();
        if older.pending.is_empty() {
            // The snapshot includes all requests up to H. Keep later writes
            // and keys that expired and were reused while it was built.
            self.pending = std::mem::take(&mut self.pending)
                .into_iter()
                .filter(|(_, version)| *version > height)
                .collect();
        }
    }
    pub fn hash_into(&self, hash: &mut Sha256) -> Result<()> {
        hash.update(self.cutoff.to_be_bytes());
        hash.update((self.index.len() as u64).to_be_bytes());
        let mut bytes = Vec::new();
        for (key, r) in &self.index {
            bytes.clear();
            rmp_serde::encode::write(&mut bytes, &(&**key, &**r)).map_err(Error::internal)?;
            hash.update(&bytes);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Applied, Change, Command, Image, State};

    fn add(s: &mut State, id: u64, issued: i64, reject: bool) -> (Token, Result<Applied>) {
        let key = Token::new("tester", &id.to_string(), &issued.to_be_bytes()).unwrap();
        let mut op = Command::new(
            "lab",
            s.index,
            if reject {
                vec![Change::Reject(Error::invalid("rejected by test"))]
            } else {
                vec![]
            },
        );
        op.token = Some(key.clone());
        op.issued = issued;
        (key, s.apply(&op, s.index + 1))
    }

    #[test]
    fn spill_snapshot_tail_expiry_and_concurrent_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = State::initial("lab");
        let delta = REQUEST_RETENTION * 1_000_000_000;
        let (old, success) = add(&mut s, 1, 1, false);
        for id in 2..=INLINE_ROWS as u64 {
            let _ = add(&mut s, id, 2, false);
        }
        let logical = s.fingerprint().unwrap();
        let (snapshot, manifest) = s.checkpoint(dir.path(), false).unwrap();
        assert_eq!(logical, snapshot.fingerprint().unwrap());
        assert_eq!(manifest.retry_pages.blocks.len(), 1);
        assert!(manifest.receipts.is_empty());
        assert!(rmp_serde::to_vec(&manifest).unwrap().len() < 4096);
        let recovered = manifest.load(dir.path()).unwrap();
        assert_eq!(recovered.fingerprint().unwrap(), logical);
        assert_eq!(recovered.receipt(&old, 2), Some(success));
        let (new, rejected) = add(&mut s, 1, 1 + delta, true);
        assert_ne!(old, new);
        assert!(rejected.is_err());
        s.adopt(&snapshot, 0);
        let (persisted, image) = s.checkpoint(dir.path(), true).unwrap();
        assert_eq!(image.retry_pages.blocks.len(), 1);
        assert_eq!(image.receipts.len(), 1);
        let mut state = image.load(dir.path()).unwrap();
        assert_eq!(state.receipts.count(), INLINE_ROWS);
        assert_eq!(
            state.fingerprint().unwrap(),
            persisted.fingerprint().unwrap()
        );
        assert_eq!(state.receipt(&new, delta + 1), Some(rejected));
        assert_eq!(
            state.receipt(&old, delta + 1).unwrap().unwrap_err().code,
            "23505"
        );
        let _ = add(&mut state, 2, delta + 2, false);
        let (_, final_image) = state.checkpoint(dir.path(), true).unwrap();
        assert!(final_image.retry_pages.blocks.is_empty());
        assert_eq!(final_image.load(dir.path()).unwrap().receipts.count(), 2);
        // A pre-upgrade manifest had just four fields and an inline map.
        let prior = rmp_serde::to_vec(&(
            final_image.index,
            &final_image.databases,
            &final_image.receipts,
            &final_image.settings,
        ))
        .unwrap();
        let read: Image = rmp_serde::from_slice(&prior).unwrap();
        assert_eq!(read.load(dir.path()).unwrap().receipts.count(), 2);
    }
    #[test]
    fn spill_with_rejections_and_multiple_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = State::initial("lab");
        let (first, bad) = add(&mut s, 0, 1, true);
        for id in 1..=MAX_ROWS as u64 {
            let _ = add(&mut s, id, 1, false);
        }
        let (_, image) = s.checkpoint(dir.path(), true).unwrap();
        assert_eq!(image.retry_pages.blocks.len(), 2);
        let loaded = image.load(dir.path()).unwrap();
        assert_eq!(loaded.receipt(&first, 1), Some(bad));
        assert_eq!(loaded.fingerprint().unwrap(), s.fingerprint().unwrap());
    }
}
