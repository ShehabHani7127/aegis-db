//! Replication, sharding, and transactions that span shards.
//!
//! The keyspace is split into shards. Each shard is a group of [`Replica`]s on different
//! servers, which agree on every change with Raft. A transaction that touches several shards
//! commits through two-phase commit. Its commit decision is itself a replicated log entry, so
//! losing any one server, the coordinator included, cannot leave the transaction half applied.
//!
//! See `DESIGN.md` section 6 for replication, section 7 for shards, and section 8 for the
//! commit protocol, its recovery rules and its invariants (`TP-*`).
//!
//! **Status:** replication exists since M4. Shards and two-phase commit are milestone M5.

pub mod keys;
mod replica;
mod store;

pub use keys::GroupId;
pub use replica::{Answer, Replica, StateMachine};
