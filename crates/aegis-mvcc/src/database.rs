use std::collections::BTreeSet;
use std::mem;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use aegis_env::{Disk, Rng};
use aegis_storage::{Durability, Engine, Options, Stats, WriteBatch};

use crate::garbage::Watermark;
use crate::key::{FILTER_PREFIX, MAX_KEY_LEN, meta_key};
use crate::{Error, Isolation, LockTable, ReadSet, Result, Snapshot, Timestamp, Writes};

/// A database on one machine has only one shard.
const SHARD: u32 = 0;

/// Under this name, every commit stores its timestamp.
const LAST_COMMIT: &str = "last_commit";

/// A transactional key-value store on one machine.
///
/// It can be shared between threads. Any number of transactions can be open at once. They
/// never wait for each other while reading and writing, only in [`begin`](Self::begin) and
/// [`Transaction::commit`], which run one at a time.
///
/// It never starts a thread of its own. Call
/// [`run_background_step`](Self::run_background_step) when there is time.
#[derive(Debug)]
pub struct Database<D: Disk> {
    engine: Engine<D>,
    state: Mutex<State>,
    watermark: Arc<Watermark>,
}

#[derive(Debug)]
struct State {
    /// The last timestamp that was given out, for a start or a commit.
    last_timestamp: Timestamp,
    /// The start timestamps of all open transactions.
    active: BTreeSet<Timestamp>,
    locks: LockTable,
}

impl<D: Disk> Database<D> {
    /// Opens the database on this disk, or creates one if the disk is empty.
    ///
    /// The database sets the filter prefix and the compaction filter itself. Those in
    /// `options` are ignored.
    pub fn open(disk: D, options: Options, rng: Rng) -> Result<Self> {
        let watermark = Arc::new(Watermark::default());
        let options = Options {
            filter_prefix: FILTER_PREFIX,
            compaction_filter: Some(watermark.clone()),
            ..options
        };
        let engine = Engine::open(disk, options, rng)?;
        // Timestamps have to go on after the last commit. Those that were given out later
        // left nothing behind, so they can be used again.
        let last_commit = engine.get(&meta_key(SHARD, LAST_COMMIT))?;
        let last_timestamp = match last_commit.map(|bytes| bytes.as_slice().try_into()) {
            None => 0,
            Some(Ok(bytes)) => Timestamp::from_be_bytes(bytes),
            Some(Err(_)) => return Err(Error::Malformed("timestamp of the last commit")),
        };
        Ok(Self {
            engine,
            state: Mutex::new(State {
                last_timestamp,
                active: BTreeSet::new(),
                locks: LockTable::default(),
            }),
            watermark,
        })
    }

    /// Starts a transaction. It sees everything that was committed before this moment.
    pub fn begin(&self, isolation: Isolation) -> Result<Transaction<'_, D>> {
        // The lock is also held during a whole commit. A transaction with a later timestamp
        // therefore cannot start until the commit is complete, and never sees half of it.
        let state = &mut *self.state.lock()?;
        state.last_timestamp += 1;
        state.active.insert(state.last_timestamp);
        Ok(Transaction {
            database: self,
            isolation,
            start: state.last_timestamp,
            reads: ReadSet::default(),
            writes: Writes::new(),
        })
    }

    /// Does one piece of pending background work: a flush, a compaction, or the deletion
    /// of files that nobody needs any more. Returns `false` if there was nothing to do.
    ///
    /// Compaction also removes versions that no open transaction can read.
    pub fn run_background_step(&self) -> Result<bool> {
        Ok(self.engine.run_background_step()?)
    }

    /// Returns counters and the current shape of the storage engine.
    pub fn stats(&self) -> Result<Stats> {
        Ok(self.engine.stats()?)
    }

    /// Forgets an open transaction, and allows its snapshot to be garbage collected.
    fn finish(&self, start: Timestamp) {
        // After a panic elsewhere the database is unusable, and there is nothing to do.
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.active.remove(&start);
        // Nobody reads below the oldest open transaction. If there is none, the next one will
        // get a new timestamp.
        let oldest = state.active.first();
        let watermark = oldest.map_or(state.last_timestamp, |oldest| oldest - 1);
        self.watermark.raise(watermark);
    }
}

/// An open transaction. Dropping it aborts it.
#[derive(Debug)]
pub struct Transaction<'a, D: Disk> {
    database: &'a Database<D>,
    isolation: Isolation,
    start: Timestamp,
    reads: ReadSet,
    /// Nobody else can see these until the transaction commits.
    writes: Writes,
}

impl<D: Disk> Transaction<'_, D> {
    /// The timestamp of the snapshot that this transaction reads from. No other transaction
    /// has the same one.
    #[must_use]
    pub fn start_timestamp(&self) -> Timestamp {
        self.start
    }

    fn snapshot(&self) -> Result<Snapshot<D::File>> {
        // Commits after the start have larger timestamps, so it does not matter that the
        // view is newer. The watermark keeps the versions that this transaction needs.
        let view = self.database.engine.read_view()?;
        Ok(Snapshot::new(view, SHARD, self.start))
    }

    /// Returns the value of a key.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // The transaction's own write does not depend on anybody else, so this is not a read
        // that has to be validated.
        if let Some(value) = self.writes.get(key) {
            return Ok(value.clone());
        }
        let value = self.snapshot()?.get(key)?;
        self.reads.add_key(key);
        Ok(value)
    }

    /// Returns the keys in `start..end` and their values, in order, but no more than `limit`
    /// of them. No end means no upper limit.
    pub fn scan(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut found = Vec::new();
        if end.is_some_and(|end| end <= start) || limit == 0 {
            return Ok(found);
        }
        let range = (
            Bound::Included(start),
            end.map_or(Bound::Unbounded, Bound::Excluded),
        );
        let mut own = self.writes.range::<[u8], _>(range).peekable();
        let mut committed = self.snapshot()?.scan(start, end)?.peekable();
        while found.len() < limit {
            // Merge the two. The transaction's own write replaces the committed value.
            let next_own = match (own.peek(), committed.peek()) {
                (Some((own_key, _)), Some(Ok((key, _)))) => {
                    let replaces = *own_key == key;
                    let is_next = *own_key <= key;
                    if replaces {
                        committed.next();
                    }
                    is_next
                }
                (own, None) => own.is_some(),
                (_, Some(_)) => false,
            };
            if next_own {
                if let Some((key, Some(value))) = own.next() {
                    found.push((key.clone(), value.clone()));
                }
            } else if let Some(entry) = committed.next() {
                found.push(entry?);
            } else {
                break;
            }
        }
        // After stopping early, the result does not depend on what comes later.
        let end = match found.last() {
            Some((last, _)) if found.len() == limit => Some([last, [0].as_slice()].concat()),
            _ => end.map(<[u8]>::to_vec),
        };
        self.reads.add_range(start, end);
        Ok(found)
    }

    /// Sets a key to a value.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Result<()> {
        self.write(key.into(), Some(value.into()))
    }

    /// Deletes a key. Deleting a key that does not exist is not an error.
    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> Result<()> {
        self.write(key.into(), None)
    }

    fn write(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) -> Result<()> {
        if key.len() > MAX_KEY_LEN {
            return Err(Error::InvalidArgument("the key is too long"));
        }
        self.writes.insert(key, value);
        Ok(())
    }

    /// Makes the writes visible to transactions that start from now on, all at once.
    ///
    /// Returns the transaction's position in the order of all transactions. For one that
    /// wrote nothing, this is its start timestamp, and it cannot fail with a conflict.
    pub fn commit(mut self, durability: Durability) -> Result<Timestamp> {
        if self.writes.is_empty() {
            return Ok(self.start);
        }
        let (reads, writes) = (mem::take(&mut self.reads), mem::take(&mut self.writes));
        let state = &mut *self.database.state.lock()?;
        let snapshot = self.snapshot()?;
        let locks = &mut state.locks;
        locks.prepare(&snapshot, self.isolation, reads, writes)?;

        state.last_timestamp += 1;
        let commit = state.last_timestamp;
        let mut batch = WriteBatch::new();
        locks.commit(SHARD, self.start, commit, &mut batch);
        batch.put(meta_key(SHARD, LAST_COMMIT), commit.to_be_bytes());
        self.database.engine.write(&batch, durability)?;
        Ok(commit)
    }

    /// Ends the transaction without a trace.
    pub fn abort(self) {}
}

impl<D: Disk> Drop for Transaction<'_, D> {
    fn drop(&mut self) {
        self.database.finish(self.start);
    }
}
