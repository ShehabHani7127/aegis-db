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
//! ```
//! use aegis_env::Rng;
//! use aegis_sim::SimDisk;
//! use aegis_storage::{Durability, Engine, Options, WriteBatch};
//!
//! # fn main() -> aegis_storage::Result<()> {
//! let disk = SimDisk::new(Rng::from_seed(1));
//! let engine = Engine::open(disk.clone(), Options::default(), Rng::from_seed(2))?;
//! let mut batch = WriteBatch::new();
//! batch.put("alice", "10").put("bob", "20");
//! engine.write(&batch, Durability::Synced)?;
//!
//! // Pull the plug. The write was acknowledged as durable, so it is still there.
//! disk.crash();
//! disk.restart();
//! let engine = Engine::open(disk, Options::default(), Rng::from_seed(3))?;
//! assert_eq!(engine.get(b"alice")?, Some(b"10".to_vec()));
//! # Ok(())
//! # }
//! ```

mod batch;
mod block;
mod bloom;
mod codec;
mod compaction;
mod crc;
mod engine;
mod entry;
mod error;
mod filter;
mod manifest;
mod memtable;
mod merge;
mod options;
mod recovery;
mod table;
mod view;
mod wal;

pub use batch::{MAX_BATCH_LEN, MAX_KEY_LEN, WriteBatch};
pub use engine::{Durability, Engine, Stats};
pub use error::{Error, Result};
pub use filter::{CompactionFilter, Judge, Verdict};
pub use options::{FilterPrefix, Options};
pub use recovery::RecoveryReport;
pub use view::{ReadView, Scan};
