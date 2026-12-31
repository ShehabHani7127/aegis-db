//! Leveled compaction. `DESIGN.md` section 4.8 explains the rules.

use std::sync::Arc;

use aegis_env::{Disk, DiskFile};

use crate::entry::Entry;
use crate::merge::Merge;
use crate::options::LEVELS;
use crate::table::{Table, TableBuilder, TableMeta};
use crate::view::{Levels, level_sources};
use crate::{Options, Result};

/// Tables to be merged and written to the level below.
#[derive(Debug)]
pub(crate) struct Job<F> {
    /// The level that is too large.
    level: usize,
    upper: Vec<Arc<Table<F>>>,
    /// The tables of the next level that overlap with them.
    lower: Vec<Arc<Table<F>>>,
}

/// Finds something to compact.
///
/// `cursors` remembers for each level where the last compaction stopped, so that every
/// part of the key range gets its turn.
pub(crate) fn pick<F: DiskFile>(
    levels: &Levels<F>,
    options: &Options,
    cursors: &mut [Option<Vec<u8>>; LEVELS],
) -> Option<Job<F>> {
    let too_large = |level: &usize| {
        if *level == 0 {
            return levels[0].len() >= options.level0_compaction_files;
        }
        let size: u64 = levels[*level].iter().map(|table| table.meta.size).sum();
        size > options.level_limit(*level)
    };
    // The last level has nowhere to go.
    let level = (0..LEVELS - 1).find(too_large)?;
    let upper = if level == 0 {
        // The tables may overlap. Moving only some of them could put an old version of
        // a key above a newer one.
        levels[0].clone()
    } else {
        let after_cursor = levels[level]
            .iter()
            .find(|table| Some(&table.meta.smallest) > cursors[level].as_ref());
        let table = after_cursor.or(levels[level].first())?;
        cursors[level] = Some(table.meta.largest.clone());
        vec![Arc::clone(table)]
    };
    let smallest = upper.iter().map(|table| &table.meta.smallest).min()?;
    let largest = upper.iter().map(|table| &table.meta.largest).max()?;
    let lower = levels[level + 1]
        .iter()
        .filter(|table| table.meta.largest >= *smallest && table.meta.smallest <= *largest);
    Some(Job {
        level,
        lower: lower.cloned().collect(),
        upper,
    })
}

impl<F: DiskFile> Job<F> {
    /// Merges the tables into new ones, which are not yet part of the database.
    ///
    /// Returns the new tables and the number of tombstones that were dropped.
    pub(crate) fn run<D: Disk<File = F>>(
        &self,
        disk: &D,
        options: &Options,
        levels: &Levels<F>,
        next_id: &mut u64,
    ) -> Result<(Vec<TableMeta>, u64)> {
        let mut sources = level_sources(self.level, self.upper.clone(), &[]);
        sources.extend(level_sources(self.level + 1, self.lower.clone(), &[]));

        let deeper = &levels[self.level + 2..];
        let mut dropped = 0;
        let live = Merge::new(sources)?.filter(|entry| {
            // A tombstone has done its job once nothing below can hold an older value.
            // Dropping it any earlier would bring that value back.
            let done = entry
                .as_ref()
                .is_ok_and(|entry| entry.value.is_none() && !may_contain(deeper, &entry.key));
            dropped += u64::from(done);
            !done
        });
        let tables = write_tables(disk, options, live, options.table_bytes, next_id)?;
        Ok((tables, dropped))
    }

    /// Returns the levels with the inputs replaced by the outputs.
    pub(crate) fn apply(&self, levels: &Levels<F>, outputs: Vec<Table<F>>) -> Levels<F> {
        let mut levels = levels.clone();
        let is_input = |table: &Arc<Table<F>>| {
            let mut inputs = self.upper.iter().chain(&self.lower);
            inputs.any(|input| input.meta.id == table.meta.id)
        };
        levels[self.level].retain(|table| !is_input(table));
        let output_level = &mut levels[self.level + 1];
        output_level.retain(|table| !is_input(table));
        output_level.extend(outputs.into_iter().map(Arc::new));
        output_level.sort_by(|a, b| a.meta.smallest.cmp(&b.meta.smallest));
        levels
    }

    /// The tables that are no longer part of the database after [`apply`](Self::apply).
    pub(crate) fn into_inputs(self) -> impl Iterator<Item = Arc<Table<F>>> {
        self.upper.into_iter().chain(self.lower)
    }
}

/// Whether the key is inside the key range of any table in these levels.
fn may_contain<F: DiskFile>(levels: &[Vec<Arc<Table<F>>>], key: &[u8]) -> bool {
    levels.iter().any(|tables| {
        let first = tables.partition_point(|table| table.meta.largest.as_slice() < key);
        tables
            .get(first)
            .is_some_and(|table| table.meta.smallest.as_slice() <= key)
    })
}

/// Writes sorted entries to as many tables as needed. The tables' contents are durable
/// afterwards, but their names are not.
pub(crate) fn write_tables<D: Disk>(
    disk: &D,
    options: &Options,
    entries: impl Iterator<Item = Result<Entry>>,
    max_bytes: u64,
    next_id: &mut u64,
) -> Result<Vec<TableMeta>> {
    let mut tables = Vec::new();
    let mut current: Option<TableBuilder<'_, D::File>> = None;
    for entry in entries {
        let mut builder = match current.take() {
            Some(builder) => builder,
            None => {
                *next_id += 1;
                TableBuilder::create(disk, options, *next_id - 1)?
            }
        };
        builder.add(&entry?)?;
        if builder.size() >= max_bytes {
            tables.push(builder.finish()?);
        } else {
            current = Some(builder);
        }
    }
    if let Some(builder) = current {
        tables.push(builder.finish()?);
    }
    Ok(tables)
}
