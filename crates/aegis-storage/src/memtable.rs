//! The sorted in-memory buffer that collects recent writes.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, RwLock};

use crate::entry::Entry;
use crate::{Result, WriteBatch};

/// A rough estimate of the memory a version needs on top of its key and value.
const VERSION_OVERHEAD: usize = 64;

/// A sorted map from keys to all versions written since the table was created.
///
/// It keeps old versions, because a read view may be older than the newest write. One
/// writer and many readers can use it at the same time.
#[derive(Debug, Default)]
pub(crate) struct MemTable {
    inner: RwLock<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    entries: BTreeMap<Vec<u8>, Vec<Version>>,
    bytes: usize,
}

/// A sequence number with the value written then. `None` is a tombstone.
type Version = (u64, Option<Vec<u8>>);

impl MemTable {
    /// Adds a batch whose first operation has sequence number `seq`.
    pub(crate) fn insert(&self, seq: u64, batch: &WriteBatch) -> Result<()> {
        let mut inner = self.inner.write()?;
        for (seq, (key, value)) in (seq..).zip(batch.operations()) {
            inner.bytes += VERSION_OVERHEAD + key.len() + value.as_ref().map_or(0, Vec::len);
            // Sequence numbers only grow, so each list stays sorted.
            let versions = inner.entries.entry(key.clone()).or_default();
            versions.push((seq, value.clone()));
        }
        Ok(())
    }

    /// Returns the newest version of a key that a view at `seq` can see.
    pub(crate) fn get(&self, key: &[u8], seq: u64) -> Result<Option<Version>> {
        let inner = self.inner.read()?;
        let versions = inner.entries.get(key);
        Ok(versions.and_then(|versions| newest(versions, seq)).cloned())
    }

    /// The approximate memory use in bytes.
    pub(crate) fn bytes(&self) -> Result<usize> {
        Ok(self.inner.read()?.bytes)
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        Ok(self.inner.read()?.entries.is_empty())
    }

    /// Iterates over the newest visible version of each key from `start` on.
    ///
    /// The table is locked only during each step, so writes can go on in between. They
    /// have higher sequence numbers, and the iterator does not see them.
    pub(crate) fn iter(self: &Arc<Self>, start: &[u8], seq: u64) -> MemTableIter {
        MemTableIter {
            table: Arc::clone(self),
            next: Bound::Included(start.to_vec()),
            seq,
        }
    }
}

fn newest(versions: &[Version], seq: u64) -> Option<&Version> {
    versions.iter().rfind(|(version, _)| *version <= seq)
}

pub(crate) struct MemTableIter {
    table: Arc<MemTable>,
    next: Bound<Vec<u8>>,
    seq: u64,
}

impl MemTableIter {
    fn advance(&mut self) -> Result<Option<Entry>> {
        let inner = self.table.inner.read()?;
        let start = self.next.as_ref().map(Vec::as_slice);
        let mut keys = inner.entries.range::<[u8], _>((start, Bound::Unbounded));
        let entry = keys.find_map(|(key, versions)| {
            newest(versions, self.seq).map(|(seq, value)| Entry {
                key: key.clone(),
                seq: *seq,
                value: value.clone(),
            })
        });
        if let Some(entry) = &entry {
            self.next = Bound::Excluded(entry.key.clone());
        }
        Ok(entry)
    }
}

impl Iterator for MemTableIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_sees_only_versions_up_to_its_sequence_number() {
        let table = Arc::new(MemTable::default());
        let mut batch = WriteBatch::new();
        batch.put("a", "1").put("b", "1").delete("a").put("c", "1");
        table.insert(5, &batch).unwrap();

        assert_eq!(table.get(b"a", 4).unwrap(), None);
        assert_eq!(table.get(b"a", 5).unwrap(), Some((5, Some(b"1".to_vec()))));
        assert_eq!(table.get(b"a", 7).unwrap(), Some((7, None)));

        let mut iter = table.iter(b"", 6);
        assert_eq!(iter.next().unwrap().unwrap().key, b"a");
        // A write in the middle of the iteration stays invisible.
        table.insert(9, &batch).unwrap();
        let rest: Vec<_> = iter.map(|entry| entry.unwrap()).collect();
        assert_eq!(rest.len(), 1);
        assert_eq!((rest[0].key.as_slice(), rest[0].seq), (b"b".as_slice(), 6));
    }
}
