//! Raft is the single replicated WAL for schema, settings, SQL and ingestion.
use crate::{
    config::Peer,
    engine::{Applied, Command},
    error::Result,
};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, StoredMembershipOf, VoteOf};
pub mod cluster;
pub mod dual;
pub mod handover;
pub mod install;
pub mod log;
pub mod machine;
pub mod membership;
pub mod network;
pub(crate) mod numbers;
pub mod pair;
pub mod rpc;

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "base={}, changes={}", self.base, self.changes.len())
    }
}
openraft::declare_raft_types!(pub Types: D=Command,R=Result<Applied>,Node=Peer);
pub type Entry = EntryOf<Types>;
pub type LogId = LogIdOf<Types>;
pub type Vote = VoteOf<Types>;
pub type Membership = StoredMembershipOf<Types>;
pub type Meta = SnapshotMetaOf<Types>;
