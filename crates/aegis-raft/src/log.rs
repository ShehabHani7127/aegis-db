//! The replicated log, as one node knows it.

use std::sync::Arc;

/// The place of an entry in the log.
///
/// The order is the one that elections use: a log is more up to date than another one if its
/// last entry has a higher term, or the same term and a higher index.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    /// The term of the leader that created the entry.
    pub term: u64,
    /// The number of the entry. The first one has the number 1.
    pub index: u64,
}

/// One command in the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Where the entry is.
    pub position: Position,
    /// What to do. `None` is the entry with which a new leader begins its term.
    pub command: Option<Arc<[u8]>>,
}

/// What an entry needs in memory, on top of its command.
const OVERHEAD: usize = size_of::<Entry>();

impl Entry {
    fn bytes(&self) -> usize {
        OVERHEAD + self.command.as_ref().map_or(0, |command| command.len())
    }
}

/// All entries after a certain position, the *base*. Everything up to the base is part of the
/// state of the state machine and no longer needed.
#[derive(Clone, Debug, Default)]
pub struct Log {
    base: Position,
    entries: Vec<Entry>,
    bytes: usize,
}

impl Log {
    /// Returns `None` if the entries do not follow each other and the base.
    pub(crate) fn new(base: Position, entries: Vec<Entry>) -> Option<Self> {
        let mut last = base;
        for Entry { position, .. } in &entries {
            if position.index != last.index + 1 || position.term < last.term {
                return None;
            }
            last = *position;
        }
        Some(Self {
            base,
            bytes: entries.iter().map(Entry::bytes).sum(),
            entries,
        })
    }

    /// The last position that is no longer in the log.
    #[must_use]
    pub fn base(&self) -> Position {
        self.base
    }

    /// The position of the last entry, or the base if there is none.
    #[must_use]
    pub fn last(&self) -> Position {
        self.entries
            .last()
            .map_or(self.base, |entry| entry.position)
    }

    /// The term of an entry. It is also known for the base, but not for anything before.
    #[must_use]
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.base.index {
            return Some(self.base.term);
        }
        let entry = self.entries.get(self.offset(index)?)?;
        Some(entry.position.term)
    }

    /// The entries from this index on. Those before the base are left out.
    #[must_use]
    pub fn from(&self, index: u64) -> &[Entry] {
        let offset = self.offset(index).unwrap_or(0).min(self.entries.len());
        &self.entries[offset..]
    }

    /// The approximate size in memory.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Where an entry is in `entries`, if it is not before the base.
    fn offset(&self, index: u64) -> Option<usize> {
        Some(index.checked_sub(self.base.index + 1)? as usize)
    }

    /// The last position up to `limit.index` that does not have a higher term than `limit`.
    /// Returns `None` if it is before the base.
    pub(crate) fn last_not_after(&self, limit: Position) -> Option<Position> {
        // Terms never decrease along the log, so these entries are at the front.
        let count = self.entries.partition_point(|entry| {
            entry.position.index <= limit.index && entry.position.term <= limit.term
        });
        if let Some(last) = count.checked_sub(1) {
            return Some(self.entries[last].position);
        }
        let base = self.base;
        (base.index <= limit.index && base.term <= limit.term).then_some(base)
    }

    pub(crate) fn push(&mut self, entry: Entry) {
        debug_assert_eq!(entry.position.index, self.last().index + 1);
        self.bytes += entry.bytes();
        self.entries.push(entry);
    }

    /// Removes the entry with this index and all later ones.
    pub(crate) fn truncate(&mut self, index: u64) {
        let offset = self.offset(index).unwrap_or(0).min(self.entries.len());
        let removed = self.entries.drain(offset..);
        self.bytes -= removed.map(|entry| entry.bytes()).sum::<usize>();
    }

    /// Forgets the beginning of the log, up to and including this position.
    pub(crate) fn forget(&mut self, upto: Position) {
        let count = upto.index.saturating_sub(self.base.index) as usize;
        let removed = self.entries.drain(..count.min(self.entries.len()));
        self.bytes -= removed.map(|entry| entry.bytes()).sum::<usize>();
        self.base = upto;
    }

    /// Finds out how far the log can be forgotten to make it smaller than `bytes`, without
    /// going beyond `limit`.
    pub(crate) fn cut_to_size(&self, bytes: usize, limit: u64) -> Position {
        let mut left = self.bytes;
        let mut cut = self.base;
        for entry in &self.entries {
            if left <= bytes || entry.position.index > limit {
                break;
            }
            left -= entry.bytes();
            cut = entry.position;
        }
        cut
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(term: u64, index: u64) -> Position {
        Position { term, index }
    }

    /// A log with these terms after the base.
    fn log(base: Position, terms: &[u64]) -> Log {
        let entries = terms.iter().zip(base.index + 1..);
        let entries = entries.map(|(&term, index)| Entry {
            position: at(term, index),
            command: Some(Arc::from([1, 2, 3])),
        });
        Log::new(base, entries.collect()).unwrap()
    }

    #[test]
    fn a_higher_term_beats_a_longer_log() {
        assert!(at(3, 5) > at(2, 100));
        assert!(at(3, 6) > at(3, 5));
        assert!(at(0, 0) < at(1, 1));
    }

    #[test]
    fn entries_must_follow_each_other() {
        let entry = |term, index| Entry {
            position: at(term, index),
            command: None,
        };
        assert!(Log::new(at(2, 4), vec![entry(2, 5), entry(3, 6)]).is_some());
        assert!(Log::new(at(2, 4), vec![entry(2, 6)]).is_none(), "a gap");
        assert!(
            Log::new(at(2, 4), vec![entry(1, 5)]).is_none(),
            "a lower term"
        );
        assert!(Log::new(at(2, 4), vec![entry(2, 5), entry(2, 5)]).is_none());
    }

    #[test]
    fn terms_are_known_from_the_base_on() {
        let log = log(at(2, 4), &[2, 3, 3]);
        let terms: Vec<_> = (3..=8).map(|index| log.term_at(index)).collect();
        assert_eq!(terms, [None, Some(2), Some(2), Some(3), Some(3), None]);
        assert_eq!(log.last(), at(3, 7));
        let indexes = |from| -> Vec<u64> {
            let entries = log.from(from).iter();
            entries.map(|entry| entry.position.index).collect()
        };
        assert_eq!(indexes(1), [5, 6, 7]);
        assert_eq!(indexes(6), [6, 7]);
        assert_eq!(indexes(8), []);
        assert_eq!(indexes(100), []);
    }

    #[test]
    fn the_size_is_right_after_every_change() {
        let mut log = log(at(2, 4), &[2, 3, 3, 4]);
        let one = log.bytes() / 4;
        log.truncate(8);
        assert_eq!((log.last(), log.bytes()), (at(3, 7), 3 * one));
        log.truncate(100);
        assert_eq!((log.last(), log.bytes()), (at(3, 7), 3 * one));
        log.forget(at(2, 5));
        assert_eq!((log.base(), log.bytes()), (at(2, 5), 2 * one));
        log.push(Entry {
            position: at(3, 8),
            command: Some(Arc::from([1, 2, 3])),
        });
        assert_eq!((log.last(), log.bytes()), (at(3, 8), 3 * one));
        // Everything can be forgotten, and even more than there is.
        log.forget(at(5, 20));
        assert_eq!(
            (log.last(), log.base(), log.bytes()),
            (at(5, 20), at(5, 20), 0)
        );
    }

    #[test]
    fn a_common_position_is_found() {
        let log = log(at(2, 4), &[2, 4, 4, 6]);
        assert_eq!(log.last_not_after(at(9, 9)), Some(at(6, 8)));
        assert_eq!(log.last_not_after(at(9, 7)), Some(at(4, 7)));
        assert_eq!(log.last_not_after(at(5, 8)), Some(at(4, 7)));
        assert_eq!(log.last_not_after(at(3, 8)), Some(at(2, 5)));
        assert_eq!(log.last_not_after(at(2, 4)), Some(at(2, 4)));
        assert_eq!(log.last_not_after(at(1, 8)), None);
        assert_eq!(log.last_not_after(at(2, 3)), None);
    }

    #[test]
    fn a_cut_never_goes_beyond_the_limit() {
        let log = log(at(2, 4), &[2, 3, 3, 4]);
        let one = log.bytes() / 4;
        assert_eq!(log.cut_to_size(2 * one, 100), at(3, 6));
        assert_eq!(log.cut_to_size(2 * one, 5), at(2, 5));
        assert_eq!(log.cut_to_size(4 * one, 100), at(2, 4), "small enough");
        assert_eq!(log.cut_to_size(0, 100), at(4, 8));
        assert_eq!(log.cut_to_size(0, 4), at(2, 4));
    }
}
