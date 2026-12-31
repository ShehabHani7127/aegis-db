use std::collections::BTreeMap;

use aegis_env::DiskFile;
use aegis_storage::WriteBatch;

use crate::key::{encode_value, version_key};
use crate::{Error, ReadSet, Result, Snapshot, Timestamp};

/// How strictly transactions are kept apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Isolation {
    /// A transaction reads from a fixed snapshot, and two transactions that write the same
    /// key cannot both commit. Write skew is possible.
    Snapshot,
    /// The result is the same as if transactions ran one after the other.
    #[default]
    Serializable,
}

/// The new values of the keys that a transaction wrote. `None` deletes the key.
pub type Writes = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// The locks of transactions that are about to commit, for one shard.
///
/// A transaction is identified by its start timestamp. It holds locks only between
/// [`prepare`](Self::prepare) and [`commit`](Self::commit) or [`abort`](Self::abort). During
/// that time nothing it depends on can change, so it is certain to be able to commit.
#[derive(Debug, Default)]
pub struct LockTable {
    prepared: BTreeMap<Timestamp, Prepared>,
    /// The transaction that is going to write each of these keys.
    writers: BTreeMap<Vec<u8>, Timestamp>,
}

#[derive(Debug)]
struct Prepared {
    reads: ReadSet,
    writes: Writes,
}

impl LockTable {
    /// Decides whether a transaction may commit, and if so, takes its locks.
    ///
    /// `snapshot` shows the *current* state of the engine as of the transaction's start
    /// timestamp. The transaction must not be prepared already.
    ///
    /// Fails with [`Error::Conflict`] if something changed or another transaction holds a
    /// lock. It never waits, so transactions cannot block each other forever.
    pub fn prepare<F: DiskFile>(
        &mut self,
        snapshot: &Snapshot<F>,
        isolation: Isolation,
        reads: ReadSet,
        writes: Writes,
    ) -> Result<()> {
        // Under snapshot isolation it does not matter whether the reads are still true.
        let reads = match isolation {
            Isolation::Snapshot => ReadSet::default(),
            Isolation::Serializable => reads,
        };
        if self.has_conflict(&reads, &writes) || has_changed(snapshot, isolation, &reads, &writes)?
        {
            return Err(Error::Conflict);
        }
        let transaction = snapshot.timestamp();
        let keys = writes.keys().cloned();
        self.writers.extend(keys.map(|key| (key, transaction)));
        self.prepared
            .insert(transaction, Prepared { reads, writes });
        Ok(())
    }

    /// Whether another transaction holds a lock that is in the way. A write lock excludes
    /// everything else, but any number of transactions can have read the same key.
    fn has_conflict(&self, reads: &ReadSet, writes: &Writes) -> bool {
        let is_locked = |key: &Vec<u8>| {
            let mut others = self.prepared.values();
            self.writers.contains_key(key) || others.any(|other| other.reads.contains(key))
        };
        writes.keys().any(is_locked) || self.writers.keys().any(|key| reads.contains(key))
    }

    /// Adds the transaction's writes to the batch as versions, and releases its locks.
    ///
    /// The batch must reach the engine before anybody reads at `commit_timestamp` or later.
    /// Does nothing if the transaction is not prepared.
    pub fn commit(
        &mut self,
        shard: u32,
        transaction: Timestamp,
        commit_timestamp: Timestamp,
        batch: &mut WriteBatch,
    ) {
        for (key, value) in self.release(transaction) {
            batch.put(
                version_key(shard, &key, commit_timestamp),
                encode_value(value.as_deref()),
            );
        }
    }

    /// Forgets the transaction's writes and releases its locks. Does nothing if the
    /// transaction is not prepared.
    pub fn abort(&mut self, transaction: Timestamp) {
        self.release(transaction);
    }

    fn release(&mut self, transaction: Timestamp) -> Writes {
        let Some(Prepared { writes, .. }) = self.prepared.remove(&transaction) else {
            return Writes::new();
        };
        for key in writes.keys() {
            self.writers.remove(key);
        }
        writes
    }

    /// Returns a transaction whose outcome a reader has to know before it can read this key
    /// at this timestamp.
    ///
    /// That is one that holds a write lock and began before the reader. It may already have
    /// a commit timestamp that the reader should see. One that began later will commit later
    /// still, so it does not matter.
    #[must_use]
    pub fn blocks_get(&self, key: &[u8], reader: Timestamp) -> Option<Timestamp> {
        let writer = self.writers.get(key).copied();
        writer.filter(|writer| *writer < reader)
    }

    /// Like [`blocks_get`](Self::blocks_get), for a read of all keys in `start..end`.
    #[must_use]
    pub fn blocks_scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        reader: Timestamp,
    ) -> Option<Timestamp> {
        let locked = self.writers.iter();
        let mut locked = locked
            .skip_while(|(key, _)| key.as_slice() < start)
            .take_while(|(key, _)| end.is_none_or(|end| key.as_slice() < end));
        locked.find_map(|(_, writer)| (*writer < reader).then_some(*writer))
    }
}

/// Whether something that matters to a transaction changed after it began.
fn has_changed<F: DiskFile>(
    snapshot: &Snapshot<F>,
    isolation: Isolation,
    reads: &ReadSet,
    writes: &Writes,
) -> Result<bool> {
    if isolation == Isolation::Snapshot {
        for key in writes.keys() {
            if snapshot.has_newer(key)? {
                return Ok(true);
            }
        }
    }
    for key in reads.keys() {
        if snapshot.has_newer(key)? {
            return Ok(true);
        }
    }
    for (start, end) in reads.ranges() {
        if snapshot.range_has_newer(start, end)? {
            return Ok(true);
        }
    }
    Ok(false)
}
