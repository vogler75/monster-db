//! Numbers of identity columns. The leader reserves blocks in the replicated
//! state and hands them out from memory, so an insert needs no commit of its
//! own. Unused numbers of a block are lost when the leader changes.
use super::cluster::Replica;
use crate::{
    error::{Error, Result},
    sql::session::reserve,
};
use std::{collections::HashMap, time::Duration};

const BLOCK: i64 = 1_000;
/// Each allocation is a round trip at most, plus one commit.
const TIME: Duration = Duration::from_secs(6);

#[derive(Debug, Clone, Copy)]
struct Block {
    owner: u64,
    term: u64,
    next: i64,
    end: i64,
}
/// Blocks by database, table and column.
#[derive(Default)]
pub struct Numbers(tokio::sync::Mutex<HashMap<(String, String, usize), Block>>);

impl Replica {
    pub(crate) async fn take_numbers(
        &self,
        db: &str,
        table: &str,
        column: usize,
        count: i64,
    ) -> Result<i64> {
        let id = self.leader()?;
        if id == self.config.node_id {
            return self.allocate(db, table, column, count).await;
        }
        if self.config.pair() || self.config.dual() {
            return Err(Error::new("25006", "this node cannot write"));
        }
        self.net
            .post::<_, Result<i64>>(
                id,
                &self.peer(id)?,
                "numbers",
                &(db, table, column, count),
                TIME,
            )
            .await
            .map_err(|_| Error::unavailable("leader unreachable"))?
    }
    pub(super) async fn allocate(
        &self,
        db: &str,
        table: &str,
        column: usize,
        count: i64,
    ) -> Result<i64> {
        self.allow_write()?;
        let (leader, term) = (self.leader()?, self.metrics().current_term);
        if leader != self.config.node_id || count <= 0 {
            return Err(Error::unavailable("leadership changed"));
        }
        let mut blocks = self.numbers.0.lock().await;
        let key = (db.to_owned(), table.to_owned(), column);
        // Another leader, or a restored database, has changed the owner.
        let known = |b: &Block| {
            let state = self.store.state.load();
            b.term == term
                && state
                    .database(db)
                    .ok()
                    .and_then(|d| d.sequences.get(&format!("{table}:{column}")))
                    .is_some_and(|s| s.owner == b.owner && s.bound >= b.end)
        };
        let mut block = blocks.remove(&key).filter(known).unwrap_or(Block {
            owner: uuid::Uuid::new_v4().as_u64_pair().0 | 1,
            term,
            next: 0,
            end: -1,
        });
        if block.end - block.next + 1 < count {
            let size = count.max(BLOCK);
            let end = reserve(self, db, table, column, block.owner, size).await?;
            if end - size != block.end {
                block.next = end - size + 1;
            }
            block.end = end;
        }
        if self.metrics().current_term != term {
            return Err(Error::unavailable("leadership changed"));
        }
        let first = block.next;
        block.next += count;
        if blocks.len() > 10_000 {
            blocks.clear();
        }
        blocks.insert(key, block);
        Ok(first)
    }
}
