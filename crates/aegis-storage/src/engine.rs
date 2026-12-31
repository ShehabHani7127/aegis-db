use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use aegis_env::{Disk, Rng};

use crate::compaction::{self, write_tables};
use crate::manifest::Manifest;
use crate::memtable::MemTable;
use crate::options::LEVELS;
use crate::recovery::{Recovered, RecoveryReport, recover};
use crate::table::{self, Table};
use crate::view::{Levels, ReadView, Scan};
use crate::wal::{self, SegmentWriter};
use crate::{Error, Options, Result, WriteBatch};

/// How safe a write is when [`Engine::write`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    /// The write survives any crash. This costs an `fsync`.
    Synced,
    /// A crash may lose the write, but only together with everything written after it.
    Buffered,
}

/// Counters since the database was opened, and its current shape.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// `MemTable`s written to level 0.
    pub flushes: u64,
    /// Compactions finished.
    pub compactions: u64,
    /// Tombstones that compaction could drop for good.
    pub dropped_tombstones: u64,
    /// Entries that the [compaction filter](crate::CompactionFilter) removed.
    pub filtered_entries: u64,
    /// Files deleted because they were no longer needed.
    pub deleted_tables: u64,
    /// The number of tables in each level.
    pub tables_per_level: Vec<usize>,
}

/// An LSM-tree storage engine.
///
/// All methods take `&self`, and the engine can be shared between threads. It never
/// starts a thread of its own: call [`run_background_step`](Self::run_background_step)
/// when there is time to flush and compact. If nobody does, writes do that work
/// themselves when it cannot wait any longer.
///
/// If a write or a background step fails, the engine stops, and every later call returns
/// [`Error::Stopped`]. Opening the database again finds out what is really on disk.
#[derive(Debug)]
pub struct Engine<D: Disk> {
    disk: D,
    options: Arc<Options>,
    recovery: RecoveryReport,
    stopped: AtomicBool,
    // A thread that needs several of these locks takes them in this order.
    writer: Mutex<Writer<D::File>>,
    background: Mutex<Background<D::File>>,
    /// The newest view. The lock is held only to copy or to replace it.
    current: RwLock<ReadView<D::File>>,
}

/// The state that belongs to whoever is writing.
#[derive(Debug)]
struct Writer<F> {
    rng: Rng,
    segment: SegmentWriter<F>,
    segment_id: u64,
    next_seq: u64,
    /// Everything up to this sequence number is known to be on disk.
    durable_seq: u64,
}

/// The state that belongs to whoever is flushing or compacting.
#[derive(Debug)]
struct Background<F> {
    next_table_id: u64,
    first_segment: u64,
    /// The first sequence number that is not in a table.
    next_seq: u64,
    /// What the manifest will say about the last two after the sealed `MemTable` has
    /// been flushed.
    after_flush: Option<(u64, u64)>,
    cursors: [Option<Vec<u8>>; LEVELS],
    /// Tables that left the database, but that a view may still be reading.
    obsolete: Vec<Arc<Table<F>>>,
    stats: Stats,
}

impl<D: Disk> Engine<D> {
    /// Opens the database on this disk, or creates one if the disk is empty.
    ///
    /// The random numbers protect the log against data that looks like log records, so
    /// a real server has to seed them unpredictably.
    pub fn open(disk: D, options: Options, mut rng: Rng) -> Result<Self> {
        options.check()?;
        let Recovered {
            report,
            levels,
            segment,
            segment_id,
            next_seq,
            next_table_id,
        } = recover(&disk, &options, rng.next_u32())?;
        let options = Arc::new(options);
        Ok(Self {
            disk,
            recovery: report,
            stopped: AtomicBool::new(false),
            writer: Mutex::new(Writer {
                rng,
                segment,
                segment_id,
                next_seq,
                durable_seq: next_seq - 1,
            }),
            background: Mutex::new(Background {
                next_table_id,
                first_segment: segment_id,
                next_seq,
                after_flush: None,
                cursors: Default::default(),
                obsolete: Vec::new(),
                stats: Stats::default(),
            }),
            current: RwLock::new(ReadView {
                options: Arc::clone(&options),
                seq: next_seq - 1,
                active: Arc::default(),
                sealed: None,
                levels: Arc::new(levels),
            }),
            options,
        })
    }

    /// Applies a batch atomically.
    ///
    /// After an error, the batch may or may not be there when the database is opened
    /// again, but never in part.
    pub fn write(&self, batch: &WriteBatch, durability: Durability) -> Result<()> {
        batch.check_limits()?;
        if batch.is_empty() {
            return Ok(());
        }
        let writer = &mut *self.writer.lock()?;
        self.stop_on_error(|| {
            let active = Arc::clone(&self.current.read()?.active);
            let active = if active.bytes()? < self.options.memtable_bytes {
                active
            } else {
                self.rotate(writer)?
            };
            let seq = writer.next_seq;
            let next_seq = seq + batch.len() as u64;
            writer.segment.append(seq, writer.durable_seq, batch)?;
            if durability == Durability::Synced {
                writer.segment.sync()?;
                writer.durable_seq = next_seq - 1;
            }
            active.insert(seq, batch)?;
            writer.next_seq = next_seq;
            // Only now does the batch become visible, all of it at once.
            self.current.write()?.seq = next_seq - 1;
            Ok(())
        })
    }

    /// Returns a view of the database as it is now.
    pub fn read_view(&self) -> Result<ReadView<D::File>> {
        self.check_running()?;
        Ok(self.current.read()?.clone())
    }

    /// Returns the current value of a key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.read_view()?.get(key)
    }

    /// Iterates over the current contents. See [`ReadView::scan`].
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<Scan> {
        self.read_view()?.scan(start, end)
    }

    /// Does one piece of pending background work: a flush, a compaction, or the deletion
    /// of files that nobody needs any more. Returns `false` if there was nothing to do.
    pub fn run_background_step(&self) -> Result<bool> {
        let background = &mut *self.background.lock()?;
        self.stop_on_error(|| {
            Ok(self.flush_sealed(background)?
                || self.compact(background)?
                || self.delete_obsolete(background)?)
        })
    }

    /// Writes everything that is in memory to tables.
    pub fn flush(&self) -> Result<()> {
        let writer = &mut *self.writer.lock()?;
        self.stop_on_error(|| {
            if !self.current.read()?.active.is_empty()? {
                self.rotate(writer)?;
            }
            self.flush_sealed(&mut *self.background.lock()?)?;
            Ok(())
        })
    }

    /// Returns counters and the current shape of the tree.
    pub fn stats(&self) -> Result<Stats> {
        let mut stats = self.background.lock()?.stats.clone();
        let levels = Arc::clone(&self.current.read()?.levels);
        stats.tables_per_level = levels.iter().map(Vec::len).collect();
        Ok(stats)
    }

    /// Returns what opening the database found in the log.
    #[must_use]
    pub fn recovery_report(&self) -> RecoveryReport {
        self.recovery
    }

    fn check_running(&self) -> Result<()> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(Error::Stopped);
        }
        Ok(())
    }

    fn stop_on_error<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        self.check_running()?;
        let result = work();
        if result.is_err() {
            self.stopped.store(true, Ordering::SeqCst);
        }
        result
    }

    /// Seals the active `MemTable` and starts a new one along with a new WAL segment.
    /// Returns the new `MemTable`.
    fn rotate(&self, writer: &mut Writer<D::File>) -> Result<Arc<MemTable>> {
        let background = &mut *self.background.lock()?;
        // There is room for one sealed table only, so the last one has to go first. If
        // compaction has fallen behind as well, let it catch up before adding more work.
        self.flush_sealed(background)?;
        while compaction::is_overdue(&self.current.read()?.levels, &self.options) {
            self.compact(background)?;
        }
        self.delete_obsolete(background)?;

        // ST-4: nothing may reach the new segment before the old one is durable.
        // Otherwise a crash could keep a later write and lose an earlier one.
        writer.segment.sync()?;
        writer.durable_seq = writer.next_seq - 1;
        let id = writer.segment_id + 1;
        let salt = writer.rng.next_u32();
        writer.segment = SegmentWriter::create(&self.disk, id, salt, writer.next_seq)?;
        writer.segment_id = id;

        background.after_flush = Some((id, writer.next_seq));
        let active = Arc::<MemTable>::default();
        let mut current = self.current.write()?;
        current.sealed = Some(std::mem::replace(&mut current.active, Arc::clone(&active)));
        Ok(active)
    }

    fn flush_sealed(&self, background: &mut Background<D::File>) -> Result<bool> {
        let view = self.current.read()?.clone();
        let (Some(sealed), Some((first_segment, next_seq))) =
            (view.sealed, background.after_flush.take())
        else {
            return Ok(false);
        };
        let entries = sealed.iter(&[], u64::MAX);
        let next_id = &mut background.next_table_id;
        let mut levels = Levels::clone(&view.levels);
        for meta in write_tables(&self.disk, &self.options, entries, u64::MAX, next_id)? {
            levels[0].insert(0, Arc::new(Table::open(&self.disk, meta)?));
        }
        let old_segments = background.first_segment..first_segment;
        background.first_segment = first_segment;
        background.next_seq = next_seq;
        self.install(background, levels, true)?;
        // The manifest no longer needs the old segments, and that is durable (ST-5).
        for id in old_segments {
            self.disk.remove(&wal::file_name(id))?;
        }
        background.stats.flushes += 1;
        Ok(true)
    }

    fn compact(&self, background: &mut Background<D::File>) -> Result<bool> {
        let view = self.current.read()?.clone();
        let levels = &view.levels;
        let Some(job) = compaction::pick(levels, &self.options, &mut background.cursors) else {
            return Ok(false);
        };
        let next_id = &mut background.next_table_id;
        let output = job.run(&self.disk, &view, next_id)?;
        let tables = output.tables.into_iter();
        let tables = tables.map(|meta| Table::open(&self.disk, meta));
        let new_levels = job.apply(levels, tables.collect::<Result<_>>()?);
        self.install(background, new_levels, false)?;
        background.obsolete.extend(job.into_inputs());
        background.stats.compactions += 1;
        background.stats.dropped_tombstones += output.dropped_tombstones;
        background.stats.filtered_entries += output.filtered_entries;
        Ok(true)
    }

    /// Makes new levels part of the database, first on disk and then for readers.
    fn install(
        &self,
        background: &Background<D::File>,
        levels: Levels<D::File>,
        flushed: bool,
    ) -> Result<()> {
        // The manifest is about to mention new tables, so their names must be durable.
        self.disk.sync_dir()?;
        let metas = |tables: &Vec<Arc<Table<D::File>>>| {
            tables.iter().map(|table| table.meta.clone()).collect()
        };
        let manifest = Manifest {
            filter_id: self.options.filter_prefix.id,
            next_table_id: background.next_table_id,
            first_segment: background.first_segment,
            next_seq: background.next_seq,
            levels: levels.iter().map(metas).collect(),
        };
        manifest.install(&self.disk)?;
        let mut current = self.current.write()?;
        current.levels = Arc::new(levels);
        if flushed {
            current.sealed = None;
        }
        Ok(())
    }

    /// Deletes the files of tables that no view is reading any more.
    fn delete_obsolete(&self, background: &mut Background<D::File>) -> Result<bool> {
        // New views never include these tables, so a count of one can only stay one.
        let unused = |table: &mut Arc<Table<D::File>>| Arc::strong_count(table) == 1;
        let unused: Vec<_> = background.obsolete.extract_if(.., unused).collect();
        for table in &unused {
            self.disk.remove(&table::file_name(table.meta.id))?;
        }
        background.stats.deleted_tables += unused.len() as u64;
        Ok(!unused.is_empty())
    }
}
