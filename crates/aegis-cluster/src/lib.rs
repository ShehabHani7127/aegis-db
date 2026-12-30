//! Sharding, and transactions that span shards.
//!
//! The keyspace is split into shards, each replicated by its own Raft group. A
//! transaction that touches several shards commits through two-phase commit. Its
//! commit decision is itself a replicated log entry, so losing any one node, the
//! coordinator included, cannot leave the transaction half applied.
//!
//! See `DESIGN.md` section 7 for shard routing and section 8 for the commit protocol,
//! its recovery rules and its invariants (`TP-*`).
//!
//! **Status:** no code yet. This crate is milestone M5.
