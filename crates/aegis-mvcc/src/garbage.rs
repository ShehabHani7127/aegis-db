//! Garbage collection of old versions. `DESIGN.md` section 5.6.

use std::sync::atomic::{AtomicU64, Ordering};

use aegis_storage::{CompactionFilter, Judge, Verdict};

use crate::Timestamp;
use crate::key::{VersionKey, decode_value};

/// Removes versions that no transaction can read any more.
///
/// The watermark is a promise: from now on, nobody reads at this timestamp or below. For
/// each key, the newest version at or below it is therefore still needed, and everything
/// older is not.
#[derive(Debug, Default)]
pub(crate) struct Watermark(AtomicU64);

impl Watermark {
    /// Raises the watermark. It never moves back, because what is gone is gone.
    pub(crate) fn raise(&self, timestamp: Timestamp) {
        self.0.fetch_max(timestamp, Ordering::SeqCst);
    }
}

impl CompactionFilter for Watermark {
    fn start(&self) -> Judge<'_> {
        let watermark = self.0.load(Ordering::SeqCst);
        // The key for which a version at or below the watermark has been found. The versions
        // after that one are older.
        let mut covered = Vec::new();
        Box::new(move |engine_key, stored| {
            let Some(version) = VersionKey::parse(engine_key) else {
                return Verdict::Keep;
            };
            if version.timestamp > watermark {
                return Verdict::Keep;
            }
            if version.start == covered {
                return Verdict::Drop;
            }
            version.start.clone_into(&mut covered);
            // "Deleted" and "never existed" look the same, so a delete marker can go too.
            // But only if there is nothing left to hide. Older versions may well be in a
            // table that this compaction does not see.
            match decode_value(stored) {
                Ok(None) => Verdict::DropUnlessFollowed { end: version.end() },
                _ => Verdict::Keep,
            }
        })
    }
}
