//! Merging sorted sources into one sorted stream.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use crate::Result;
use crate::entry::Entry;

/// Entries in the order of their keys, with at most one entry per key.
pub(crate) type EntryIter = Box<dyn Iterator<Item = Result<Entry>> + Send>;

/// Merges sources and keeps only the newest entry for each key, which may be a tombstone.
///
/// The heap holds the next entry of every source, so each step costs `O(log sources)`.
pub(crate) struct Merge {
    sources: Vec<EntryIter>,
    heap: BinaryHeap<Head>,
    failed: bool,
}

struct Head {
    entry: Entry,
    source: usize,
}

impl Head {
    /// `BinaryHeap` returns the greatest element first. That must be the smallest key
    /// and, among equal keys, the newest entry.
    fn priority(&self) -> (Reverse<&[u8]>, u64) {
        (Reverse(&self.entry.key), self.entry.seq)
    }
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority().cmp(&other.priority())
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Head {}

impl Merge {
    pub(crate) fn new(sources: Vec<EntryIter>) -> Result<Self> {
        let count = sources.len();
        let mut merge = Self {
            sources,
            heap: BinaryHeap::with_capacity(count),
            failed: false,
        };
        for source in 0..count {
            merge.refill(source)?;
        }
        Ok(merge)
    }

    fn refill(&mut self, source: usize) -> Result<()> {
        if let Some(entry) = self.sources[source].next().transpose()? {
            self.heap.push(Head { entry, source });
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<Entry>> {
        let Some(Head { entry, source }) = self.heap.pop() else {
            return Ok(None);
        };
        self.refill(source)?;
        while let Some(older) = self.heap.peek()
            && older.entry.key == entry.key
        {
            let source = older.source;
            self.heap.pop();
            self.refill(source)?;
        }
        Ok(Some(entry))
    }
}

impl Iterator for Merge {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let next = self.advance();
        // After an error, a source is missing from the heap, and going on would silently
        // skip its entries.
        self.failed = next.is_err();
        next.transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    fn source(entries: &[(&str, u64)]) -> EntryIter {
        let entries: Vec<_> = entries
            .iter()
            .map(|&(key, seq)| {
                Ok(Entry {
                    key: key.into(),
                    seq,
                    value: None,
                })
            })
            .collect();
        Box::new(entries.into_iter())
    }

    #[test]
    fn the_newest_entry_wins_whatever_source_it_comes_from() {
        let sources = vec![
            source(&[("a", 1), ("b", 9), ("d", 2)]),
            source(&[]),
            source(&[("a", 7), ("b", 3), ("c", 4)]),
            source(&[("a", 5)]),
        ];
        let merged = Merge::new(sources).unwrap().map(|entry| {
            let entry = entry.unwrap();
            (String::from_utf8(entry.key).unwrap(), entry.seq)
        });
        let expected = [("a", 7), ("b", 9), ("c", 4), ("d", 2)];
        assert!(merged.eq(expected.map(|(key, seq)| (key.to_owned(), seq))));
    }

    #[test]
    fn stops_after_an_error() {
        let failing = source(&[("a", 1)]).chain([Err(Error::Stopped)]);
        let mut merge = Merge::new(vec![Box::new(failing), source(&[("b", 1)])]).unwrap();
        assert!(merge.next().unwrap().is_err());
        assert!(merge.next().is_none());
    }
}
