use std::sync::Arc;

use aegis_env::hash64;

use crate::{CompactionFilter, Error, Result};

/// The number of levels. The last one has no size limit.
pub(crate) const LEVELS: usize = 7;

/// Tuning parameters of the engine.
///
/// Everything except [`filter_prefix`](Self::filter_prefix) may change each time a
/// database is opened.
#[derive(Clone, Debug)]
pub struct Options {
    /// A `MemTable` of this size is flushed to disk.
    pub memtable_bytes: usize,
    /// Approximate size of a data block, the unit that is read from disk.
    pub block_bytes: usize,
    /// Approximate size of the files that compaction writes.
    pub table_bytes: u64,
    /// Level 0 is compacted when it has this many files.
    pub level0_compaction_files: usize,
    /// Writes wait for compaction when level 0 has this many files.
    pub level0_stall_files: usize,
    /// Size limit of level 1. Writes wait for compaction when a level is twice as large as it
    /// should be.
    pub level1_bytes: u64,
    /// How much larger the limit of each further level is.
    pub level_multiplier: u64,
    /// Size of the Bloom filters. Ten bits give about 0.8% false positives.
    pub bloom_bits_per_key: usize,
    /// The part of a key that Bloom filters are built from.
    pub filter_prefix: FilterPrefix,
    /// Removes entries during compaction. Without one, only overwritten and deleted entries
    /// go.
    pub compaction_filter: Option<Arc<dyn CompactionFilter>>,
}

/// Selects the part of a key that Bloom filters are built from.
///
/// A layer above may store several versions of something under keys that differ only at
/// the end. It searches for "any version of X", so filters over whole keys would not
/// help it, but filters over the common prefix do.
#[derive(Clone, Copy, Debug)]
pub struct FilterPrefix {
    /// Identifies the function. The manifest stores it, because opening a database with
    /// a different function would make filters deny keys that exist.
    pub id: u32,
    /// Returns the prefix of a key.
    pub extract: fn(&[u8]) -> &[u8],
}

impl FilterPrefix {
    /// Builds filters from whole keys.
    pub const WHOLE_KEY: Self = Self {
        id: 0,
        extract: |key| key,
    };
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memtable_bytes: 4 << 20,
            block_bytes: 4 << 10,
            table_bytes: 2 << 20,
            level0_compaction_files: 4,
            level0_stall_files: 12,
            level1_bytes: 10 << 20,
            level_multiplier: 10,
            bloom_bits_per_key: 10,
            filter_prefix: FilterPrefix::WHOLE_KEY,
            compaction_filter: None,
        }
    }
}

impl Options {
    pub(crate) fn check(&self) -> Result<()> {
        if self.level0_compaction_files == 0 {
            return Err(Error::InvalidArgument("level 0 needs room for one file"));
        }
        if self.level0_stall_files < self.level0_compaction_files {
            return Err(Error::InvalidArgument(
                "writes would stall before compaction may start",
            ));
        }
        Ok(())
    }

    /// The size limit of a level from 1 on.
    pub(crate) fn level_limit(&self, level: usize) -> u64 {
        let growth = self.level_multiplier.saturating_pow(level as u32 - 1);
        self.level1_bytes.saturating_mul(growth)
    }

    /// The hash that stands for a key in Bloom filters.
    pub(crate) fn filter_hash(&self, key: &[u8]) -> u64 {
        hash64((self.filter_prefix.extract)(key))
    }
}
