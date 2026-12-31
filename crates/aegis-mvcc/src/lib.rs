//! Multi-version concurrency control and serializable transactions.
//!
//! Each write creates a new version of a key, tagged with a commit timestamp, so a
//! transaction reads from a fixed snapshot and never blocks behind later writers. At
//! commit time the transaction's read set is validated: if anything it read has since
//! changed, it aborts.
//!
//! See `DESIGN.md` section 5 for the algorithm, the reason it is serializable, and the
//! invariants (`TX-*`).
//!
//! In this example, two doctors are on call, and at least one has to stay. Both want to
//! leave at the same moment:
//!
//! ```
//! use aegis_env::Rng;
//! use aegis_mvcc::{Database, Durability, Error, Isolation, Options};
//! use aegis_sim::SimDisk;
//!
//! # fn main() -> aegis_mvcc::Result<()> {
//! let disk = SimDisk::new(Rng::from_seed(1));
//! let db = Database::open(disk, Options::default(), Rng::from_seed(2))?;
//! let mut setup = db.begin(Isolation::Serializable)?;
//! setup.put("on call/alice", "yes")?;
//! setup.put("on call/bob", "yes")?;
//! setup.commit(Durability::Synced)?;
//!
//! let mut alice = db.begin(Isolation::Serializable)?;
//! let mut bob = db.begin(Isolation::Serializable)?;
//! // Each of them sees that the other one is still there, and signs off.
//! assert_eq!(alice.get(b"on call/bob")?, Some(b"yes".to_vec()));
//! assert_eq!(bob.get(b"on call/alice")?, Some(b"yes".to_vec()));
//! alice.delete("on call/alice")?;
//! bob.delete("on call/bob")?;
//!
//! alice.commit(Durability::Synced)?;
//! // What Bob saw is no longer true, so he has to look again.
//! assert!(matches!(bob.commit(Durability::Synced), Err(Error::Conflict)));
//! # Ok(())
//! # }
//! ```
//!
//! [`Database`] runs transactions on one machine. It is built from parts that the shards of
//! a cluster will use directly in M5: a [`Snapshot`] to read from, and a [`LockTable`] that
//! splits a commit into prepare and commit.

mod database;
mod error;
mod garbage;
mod key;
mod locks;
mod read_set;
mod snapshot;

pub use aegis_storage::{Durability, Options, Stats};
pub use database::{Database, Transaction};
pub use error::{Error, Result};
pub use key::{FILTER_PREFIX, MAX_KEY_LEN};
pub use locks::{Isolation, LockTable, Writes};
pub use read_set::ReadSet;
pub use snapshot::{Snapshot, VersionScan};

/// A point in the order of all transactions. It is a counter and has nothing to do with
/// the time of day.
pub type Timestamp = u64;
