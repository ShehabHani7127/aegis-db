//! Opening a database, after a clean shutdown or a crash. `DESIGN.md` section 4.4.

use std::collections::BTreeSet;
use std::sync::Arc;

use aegis_env::{Disk, DiskFile, read_file};

use crate::compaction::write_tables;
use crate::manifest::{self, Manifest};
use crate::memtable::MemTable;
use crate::options::LEVELS;
use crate::table::{self, Table};
use crate::view::Levels;
use crate::wal::{self, SegmentWriter};
use crate::{Error, Options, Result};

/// What opening a database found in the write-ahead log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Write batches that were only in the log.
    pub replayed_batches: u64,
    /// Bytes dropped because a crash had damaged them. None of them had been
    /// acknowledged as durable.
    pub torn_bytes: u64,
}

/// A database that is ready for new writes.
pub(crate) struct Recovered<F> {
    pub(crate) report: RecoveryReport,
    pub(crate) levels: Levels<F>,
    pub(crate) segment: SegmentWriter<F>,
    pub(crate) segment_id: u64,
    pub(crate) next_seq: u64,
    pub(crate) next_table_id: u64,
}

pub(crate) fn recover<D: Disk>(
    disk: &D,
    options: &Options,
    salt: u32,
) -> Result<Recovered<D::File>> {
    // The first part only reads. If the database turns out to be corrupted, it is left
    // exactly as it was found.
    let names = disk.list()?;
    let mut manifest = match Manifest::load(disk, &names)? {
        Some(manifest) => manifest,
        None => create(disk, options, &names)?,
    };
    if manifest.filter_id != options.filter_prefix.id {
        return Err(Error::InvalidArgument(
            "the database was created with a different filter prefix",
        ));
    }
    let mut levels = open_tables(disk, &manifest)?;
    let segments: BTreeSet<u64> = names
        .iter()
        .filter_map(|name| wal::parse_file_name(name))
        .collect();
    let replay = replay(disk, &manifest, &segments)?;

    // From here on the disk changes. A crash at any point leaves the old manifest in
    // place, and the next attempt starts from the beginning.
    for name in [manifest::TEMPORARY_NAME, wal::TEMPORARY_NAME] {
        if names.iter().any(|other| other == name) {
            disk.remove(name)?;
        }
    }
    // ST-8: what could be read is not always durable. If the previous program was killed,
    // its last writes may exist only in the page cache, and if a sync had failed, another
    // sync would not help. So write again whatever the next steps rely on. Older segments
    // and all tables were synced before anything referred to them.
    if let Some((id, valid)) = &replay.last_segment {
        wal::rewrite_segment(disk, *id, valid)?;
        // This also makes the new name of the segment durable.
        manifest.install(disk)?;
    }
    remove_orphans(disk, &names, &manifest)?;
    if !replay.memtable.is_empty()? {
        let entries = replay.memtable.iter(&[], u64::MAX);
        let next_id = &mut manifest.next_table_id;
        for meta in write_tables(disk, options, entries, u64::MAX, next_id)? {
            levels[0].insert(0, Arc::new(Table::open(disk, meta.clone())?));
            manifest.levels[0].insert(0, meta);
        }
    }
    let segment_id = segments.last().map_or(1, |last| last + 1);
    let segment = SegmentWriter::create(disk, segment_id, salt, replay.next_seq)?;
    manifest.first_segment = segment_id;
    manifest.next_seq = replay.next_seq;
    manifest.install(disk)?;
    for id in segments {
        disk.remove(&wal::file_name(id))?;
    }
    Ok(Recovered {
        report: replay.report,
        levels,
        segment,
        segment_id,
        next_seq: replay.next_seq,
        next_table_id: manifest.next_table_id,
    })
}

/// Returns the manifest of a new database, after making sure that it really is new.
fn create<D: Disk>(disk: &D, options: &Options, names: &[String]) -> Result<Manifest> {
    // No write is accepted before the first manifest exists. So a crash during creation
    // can leave an empty segment, but if there is data, then the manifest was lost.
    for name in names {
        let has_data = match wal::parse_file_name(name) {
            Some(_) => disk.open(name)?.size()? > wal::HEADER_LEN as u64,
            None => is_table(name),
        };
        if has_data {
            return Err(Error::corruption(
                manifest::FILE_NAME,
                format!("it is missing, but {name} exists"),
            ));
        }
    }
    Ok(Manifest {
        filter_id: options.filter_prefix.id,
        next_table_id: 1,
        // There is no segment yet. Any that a crash left behind are empty.
        first_segment: u64::MAX,
        next_seq: 1,
        levels: vec![Vec::new(); LEVELS],
    })
}

fn open_tables<D: Disk>(disk: &D, manifest: &Manifest) -> Result<Levels<D::File>> {
    let corruption = |detail| Err(Error::corruption(manifest::FILE_NAME, detail));
    if manifest.levels.len() != LEVELS {
        return corruption("wrong number of levels");
    }
    for level in &manifest.levels[1..] {
        if !level.is_sorted_by(|a, b| a.largest < b.smallest) {
            return corruption("tables of a level overlap");
        }
    }
    let open = |meta: &_| Table::open(disk, Clone::clone(meta)).map(Arc::new);
    let levels = manifest.levels.iter();
    levels
        .map(|level| level.iter().map(open).collect())
        .collect()
}

struct Replay {
    memtable: Arc<MemTable>,
    next_seq: u64,
    report: RecoveryReport,
    /// The number and the valid contents of the last segment that could be read.
    last_segment: Option<(u64, Vec<u8>)>,
}

/// Collects all writes that are in the log but not in a table.
fn replay<D: Disk>(disk: &D, manifest: &Manifest, segments: &BTreeSet<u64>) -> Result<Replay> {
    let mut replay = Replay {
        memtable: Arc::default(),
        next_seq: manifest.next_seq,
        report: RecoveryReport::default(),
        last_segment: None,
    };
    let last = segments.last().copied().unwrap_or(0);
    if manifest.first_segment == u64::MAX {
        return Ok(replay);
    }
    for id in manifest.first_segment..=last.max(manifest.first_segment) {
        let name = wal::file_name(id);
        if !segments.contains(&id) {
            return Err(Error::corruption(&name, "the segment is missing"));
        }
        let mut bytes = read_file(disk, &name)?;
        let Some(segment) = wal::read_segment(id, &bytes)? else {
            continue;
        };
        // This check also covers damage at the end of the previous segment. A segment is
        // fsynced completely before the next one is created (ST-4), so the next one
        // starts where it ended. Only an earlier recovery that dropped a torn tail makes
        // the next segment start sooner, right after the last valid record.
        if segment.first_seq != replay.next_seq {
            let detail = format!(
                "it starts at sequence number {}, but the log so far ends before {}",
                segment.first_seq, replay.next_seq
            );
            return Err(Error::corruption(&name, detail));
        }
        for (seq, batch) in &segment.batches {
            replay.memtable.insert(*seq, batch)?;
        }
        replay.next_seq = segment.next_seq;
        replay.report.replayed_batches += segment.batches.len() as u64;
        replay.report.torn_bytes += segment.torn_bytes as u64;
        bytes.truncate(bytes.len() - segment.torn_bytes);
        replay.last_segment = Some((id, bytes));
    }
    Ok(replay)
}

/// Deletes tables that a crash left behind before they became part of the database.
fn remove_orphans<D: Disk>(disk: &D, names: &[String], manifest: &Manifest) -> Result<()> {
    let tables = manifest.levels.iter().flatten();
    let live: BTreeSet<String> = tables.map(|table| table::file_name(table.id)).collect();
    for name in names {
        if is_table(name) && !live.contains(name) {
            disk.remove(name)?;
        }
    }
    Ok(())
}

fn is_table(name: &str) -> bool {
    name.strip_suffix(".sst")
        .is_some_and(|id| u64::from_str_radix(id, 16).is_ok_and(|id| table::file_name(id) == name))
}
