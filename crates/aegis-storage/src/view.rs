//! Reading: consistent views of the database.

use std::sync::Arc;

use aegis_env::DiskFile;

use crate::entry::Entry;
use crate::memtable::MemTable;
use crate::merge::{EntryIter, Merge};
use crate::table::Table;
use crate::{Options, Result};

/// The tables of each level. Level 0 is sorted from the newest table to the oldest, and
/// its tables may overlap. The other levels are sorted by key and do not overlap.
pub(crate) type Levels<F> = Vec<Vec<Arc<Table<F>>>>;

/// The database as it was at one moment. Later writes do not change it.
///
/// A view keeps the memory and the files it reads from alive, whatever compaction does
/// in the meantime. Compaction therefore never has to ask which old versions somebody
/// might still need. The price is that a view held for a long time holds on to space.
#[derive(Debug)]
pub struct ReadView<F> {
    pub(crate) options: Arc<Options>,
    /// Entries in `active` with a higher sequence number are invisible.
    pub(crate) seq: u64,
    pub(crate) active: Arc<MemTable>,
    /// A full `MemTable` that is waiting to be flushed.
    pub(crate) sealed: Option<Arc<MemTable>>,
    pub(crate) levels: Arc<Levels<F>>,
}

impl<F> Clone for ReadView<F> {
    fn clone(&self) -> Self {
        Self {
            options: Arc::clone(&self.options),
            seq: self.seq,
            active: Arc::clone(&self.active),
            sealed: self.sealed.clone(),
            levels: Arc::clone(&self.levels),
        }
    }
}

impl<F: DiskFile> ReadView<F> {
    /// How many operations the database had seen at this moment, over its whole life.
    #[must_use]
    pub fn sequence(&self) -> u64 {
        self.seq
    }

    /// Returns the value of a key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // From the newest data to the oldest. The first match is the answer, even if it
        // is a tombstone.
        if let Some((_, value)) = self.active.get(key, self.seq)? {
            return Ok(value);
        }
        if let Some(sealed) = &self.sealed
            && let Some((_, value)) = sealed.get(key, self.seq)?
        {
            return Ok(value);
        }
        let hash = self.options.filter_hash(key);
        for (level, tables) in self.levels.iter().enumerate() {
            let candidates = if level == 0 {
                tables.as_slice()
            } else {
                // The levels below 0 are sorted, so only one table can have the key.
                let first = tables.partition_point(|t| t.meta.largest.as_slice() < key);
                &tables[first..tables.len().min(first + 1)]
            };
            for table in candidates {
                if let Some(entry) = table.get(key, hash)? {
                    return Ok(entry.value);
                }
            }
        }
        Ok(None)
    }

    /// Iterates over the keys in `start..end` and their values, in order. No end means
    /// no upper limit.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<Scan> {
        self.scan_tables(start, end, |_| true)
    }

    /// Like [`scan`](Self::scan), but uses the Bloom filters to skip tables.
    ///
    /// Every key in `start..end` must have the same [filter prefix](crate::FilterPrefix) as
    /// `start`. Otherwise keys may be missing from the result.
    pub fn scan_prefix(&self, start: &[u8], end: &[u8]) -> Result<Scan> {
        let hash = self.options.filter_hash(start);
        self.scan_tables(start, Some(end), |table| table.may_contain(hash))
    }

    fn scan_tables(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        wanted: impl Fn(&Table<F>) -> bool,
    ) -> Result<Scan> {
        let mut sources: Vec<EntryIter> = vec![Box::new(self.active.iter(start, self.seq))];
        if let Some(sealed) = &self.sealed {
            sources.push(Box::new(sealed.iter(start, self.seq)));
        }
        for (level, tables) in self.levels.iter().enumerate() {
            let tables = tables
                .iter()
                .filter(|table| table.overlaps(start, end) && wanted(table))
                .map(Arc::clone)
                .collect();
            sources.extend(level_sources(level, tables, start));
        }
        Ok(Scan {
            entries: Merge::new(sources)?,
            end: end.map(<[u8]>::to_vec),
        })
    }
}

impl<F: DiskFile> ReadView<F> {
    /// Whether there may be a key in `start..end` outside of the given tables. Unlike the
    /// other methods, this one also considers writes that are newer than the view.
    pub(crate) fn may_contain_outside(
        &self,
        excluded: &[&Arc<Table<F>>],
        start: &[u8],
        end: &[u8],
    ) -> Result<bool> {
        for memtable in [Some(&self.active), self.sealed.as_ref()] {
            let first = memtable.and_then(|memtable| memtable.iter(start, u64::MAX).next());
            if first.transpose()?.is_some_and(|entry| *entry.key < *end) {
                return Ok(true);
            }
        }
        let is_excluded = |table| excluded.iter().any(|other| Arc::ptr_eq(other, table));
        let mut tables = self.levels.iter().flatten();
        Ok(tables.any(|table| table.overlaps(start, Some(end)) && !is_excluded(table)))
    }
}

/// Returns sorted sources for tables that belong to the same level.
pub(crate) fn level_sources<F: DiskFile>(
    level: usize,
    tables: Vec<Arc<Table<F>>>,
    start: &[u8],
) -> Vec<EntryIter> {
    let start = start.to_vec();
    if level == 0 {
        let sources = tables.iter().map(|t| Box::new(t.iter(&start)) as EntryIter);
        return sources.collect();
    }
    if tables.is_empty() {
        return Vec::new();
    }
    // These tables do not overlap, so reading one after the other is already sorted.
    vec![Box::new(
        tables.into_iter().flat_map(move |table| table.iter(&start)),
    )]
}

/// Iterates over keys and values. See [`ReadView::scan`].
pub struct Scan {
    entries: Merge,
    end: Option<Vec<u8>>,
}

impl Iterator for Scan {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Entry { key, value, .. } = match self.entries.next()? {
                Ok(entry) => entry,
                Err(error) => return Some(Err(error)),
            };
            if self.end.as_ref().is_some_and(|end| key >= *end) {
                return None;
            }
            if let Some(value) = value {
                return Some(Ok((key, value)));
            }
        }
    }
}
