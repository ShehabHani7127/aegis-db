//! The hook through which a layer above removes entries it no longer needs.

use std::fmt;

/// Removes entries that nobody can need any more, while compaction rewrites them anyway.
///
/// The transaction layer uses it to collect old versions. The filter decides *what* may go,
/// and the engine makes sure that removing it does not bring something older back.
pub trait CompactionFilter: fmt::Debug + Send + Sync {
    /// Called when a compaction starts. The result is asked about every live entry of that
    /// compaction in the order of the keys.
    ///
    /// It never sees the whole database. Entries with neighbouring keys may be in tables
    /// that this compaction does not touch.
    fn start(&self) -> Judge<'_>;
}

/// Decides about one entry, given its key and value.
pub type Judge<'a> = Box<dyn FnMut(&[u8], &[u8]) -> Verdict + 'a>;

/// What should happen to an entry during compaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The entry stays.
    Keep,
    /// The entry goes, as if its key had been deleted.
    Drop,
    /// The entry goes, unless the rest of the database may have a key between this one and
    /// `end` (exclusive). Then it stays.
    ///
    /// This is for an entry that hides others, such as a marker for "deleted before time
    /// T". Entries of the same compaction are not considered, because the filter gets to
    /// decide about them as well.
    DropUnlessFollowed {
        /// The end of the range in which there must be nothing else.
        end: Vec<u8>,
    },
}
