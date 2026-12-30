//! A log-structured merge-tree (LSM) storage engine, written from scratch.
//!
//! Writes go to a write-ahead log and an in-memory `MemTable`. Full `MemTable`s are
//! flushed to immutable sorted files (`SSTable`s), which leveled compaction merges in
//! the background. The engine promises one thing above all: a write acknowledged as
//! durable survives any crash.
//!
//! See `DESIGN.md` section 4 for the file formats, the recovery algorithm and the
//! invariants (`ST-*`) that the tests check.
//!
//! **Status:** no code yet. This crate is milestone M1.
