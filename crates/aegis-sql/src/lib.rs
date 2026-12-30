//! A small SQL front end: lexer, recursive-descent parser and executor.
//!
//! It supports `CREATE TABLE`, `BEGIN`, `SELECT`, `INSERT`, `UPDATE`, `DELETE`,
//! `COMMIT` and `ROLLBACK`. The executor turns statements into reads and writes on a
//! transactional key-value trait, so it does not know whether it runs on one node or
//! on a cluster.
//!
//! See `DESIGN.md` section 10 for the grammar and the row encoding.
//!
//! **Status:** no code yet. This crate is milestone M6.
