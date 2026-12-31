//! Stops the engine at every disk operation of many random runs, by a power failure or by
//! killing the program, and checks that no acknowledged data is lost. This covers `ST-1`, `ST-2`, `ST-3` and `ST-5`.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::Rng;
use aegis_sim::{SimDisk, SyncTarget};
use aegis_storage::{Durability, Engine, Error, WriteBatch};

use common::{Model, Step, contents, open, random_steps};

/// The most disk operations that a recovery takes in these tests. If this number were too
/// small, the last steps would hardly ever be interrupted, and bugs in them would stay hidden.
const RECOVERY: u64 = 40;

/// Everything that was written, and how much of it must survive.
struct History {
    /// `states[n]` is the correct content after `n` batches, along with the number of
    /// operations in them.
    states: Vec<(u64, Model)>,
    /// How many batches were acknowledged as durable.
    durable: usize,
}

impl History {
    fn new() -> Self {
        Self {
            states: vec![(0, Model::new())],
            durable: 0,
        }
    }

    /// Runs the steps until the end or the first error. Returns whether all of them ran.
    fn run(&mut self, engine: &Engine<SimDisk>, steps: &[Step]) -> bool {
        for step in steps {
            let result = match step {
                Step::Background => engine.run_background_step().map(|_| ()),
                Step::Write(batch, durability) => {
                    let (operations, mut model) = self.states.last().unwrap().clone();
                    apply(batch, &mut model);
                    // The batch counts as attempted even if the engine reports an error.
                    self.states.push((operations + batch.len() as u64, model));
                    let result = engine.write(batch, *durability);
                    if result.is_ok() && *durability == Durability::Synced {
                        self.durable = self.states.len() - 1;
                    }
                    result
                }
            };
            if result.is_err() {
                return false;
            }
        }
        true
    }

    /// Checks what is left after a crash: it must be the result of the first `n` batches
    /// for some `n`, and nothing durable may be missing.
    ///
    /// From then on, those batches are the whole history.
    fn check(&mut self, engine: &Engine<SimDisk>) -> Result<(), String> {
        let view = engine.read_view().map_err(|error| error.to_string())?;
        let found = contents(&view).map_err(|error| error.to_string())?;
        let survived = self
            .states
            .iter()
            .position(|(operations, _)| *operations == view.sequence())
            .ok_or("a batch survived in part (ST-2)")?;
        if survived < self.durable {
            return Err(format!(
                "{survived} batches survived, but {} were durable (ST-1)",
                self.durable
            ));
        }
        if found != self.states[survived].1 {
            return Err(format!("not the state after {survived} batches (ST-3)"));
        }
        self.states.truncate(survived + 1);
        // Recovery has written everything to tables, so all of it is durable now.
        self.durable = survived;
        Ok(())
    }
}

fn apply(batch: &WriteBatch, model: &mut Model) {
    for (key, value) in batch.iter() {
        match value {
            Some(value) => model.insert(key.to_vec(), value.to_vec()),
            None => model.remove(key),
        };
    }
}

/// What a run went through, to make sure that the test is not too gentle.
#[derive(Debug, Default)]
struct Coverage {
    crashes: u64,
    crashes_in_recovery: u64,
    torn_logs: u64,
    replayed_batches: u64,
    flushes: u64,
    compactions: u64,
    dropped_tombstones: u64,
    deleted_tables: u64,
}

/// How the engine is interrupted.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// Writes that were not synced may be gone.
    PowerFailure,
    /// The next program finds everything, but some of it is still not durable. If it relies
    /// on that, a power failure later on does the damage.
    Kill,
}

impl Stop {
    const ALL: [Self; 2] = [Self::PowerFailure, Self::Kill];

    fn random(rng: &mut Rng) -> Self {
        Self::ALL[rng.below(2) as usize]
    }

    fn at(self, disk: &SimDisk, operation: u64) {
        match self {
            Self::PowerFailure => disk.crash_at(operation),
            Self::Kill => disk.kill_at(operation),
        }
    }

    fn now(self, disk: &SimDisk) {
        match self {
            Self::PowerFailure => disk.crash(),
            Self::Kill => disk.kill(),
        }
    }
}

/// Runs a random workload, stops it at operation `stop_at`, recovers and checks the
/// result. Then does it again on the same disk, and again.
///
/// Returns `None` if the workload finished before it was stopped.
fn crash_run(
    seed: u64,
    (stop, stop_at): (Stop, u64),
    synced: u64,
    planted_bug: Option<SyncTarget>,
    coverage: &mut Coverage,
) -> Result<Option<()>, String> {
    let mut rng = Rng::from_seed(seed);
    let disk = SimDisk::new(rng.fork());
    if let Some(target) = planted_bug {
        disk.ignore_syncs(target);
    }
    let mut history = History::new();
    let steps = random_steps(&mut rng, 60, synced);

    // The first stop is at a fixed point, so that the caller can try every one of them.
    stop.at(&disk, stop_at);
    let finished = match open(&disk, &mut rng) {
        Ok(engine) => history.run(&engine, &steps),
        Err(Error::Io(_)) => false,
        Err(error) => return Err(error.to_string()),
    };
    if finished {
        return Ok(None);
    }
    // The next ones are random, and many of them hit recovery itself.
    for round in 0..3 {
        coverage.crashes += 1;
        disk.restart();
        if round < 2 {
            let limit = if rng.chance(1, 2) { RECOVERY } else { 200 };
            Stop::random(&mut rng).at(&disk, disk.operations() + rng.below(limit));
        }
        let start = disk.operations();
        let engine = match open(&disk, &mut rng) {
            Ok(engine) => engine,
            Err(Error::Io(_)) if disk.is_crashed() => {
                coverage.crashes_in_recovery += 1;
                continue;
            }
            Err(error) => return Err(error.to_string()),
        };
        let operations = disk.operations() - start;
        assert!(operations <= RECOVERY, "RECOVERY must be {operations}");
        let report = engine.recovery_report();
        coverage.torn_logs += u64::from(report.torn_bytes > 0);
        coverage.replayed_batches += report.replayed_batches;
        history.check(&engine)?;
        history.run(&engine, &random_steps(&mut rng, 60, synced));
        let stats = engine.stats().map_err(|error| error.to_string())?;
        coverage.flushes += stats.flushes;
        coverage.compactions += stats.compactions;
        coverage.dropped_tombstones += stats.dropped_tombstones;
        coverage.deleted_tables += stats.deleted_tables;
        // Rounds that were not stopped by then end between two operations.
        Stop::random(&mut rng).now(&disk);
    }
    disk.restart();
    let engine = open(&disk, &mut rng).map_err(|error| error.to_string())?;
    history.check(&engine)?;
    Ok(Some(()))
}

/// Tries to stop at every operation for each seed. Returns the first failure.
fn crash_everywhere(
    seeds: std::ops::Range<u64>,
    synced: u64,
    planted_bug: Option<SyncTarget>,
    coverage: &mut Coverage,
) -> Result<(), String> {
    for (seed, stop) in seeds.flat_map(|seed| Stop::ALL.map(|stop| (seed, stop))) {
        for at in 0.. {
            match crash_run(seed, (stop, at), synced, planted_bug, coverage) {
                Ok(Some(())) => {}
                Ok(None) => break,
                Err(error) => return Err(format!("seed {seed}, {stop:?} at {at}: {error}")),
            }
        }
    }
    Ok(())
}

/// Runs workloads that sync `synced` percent of all writes.
fn no_acknowledged_write_is_lost(synced: u64) {
    let mut coverage = Coverage::default();
    crash_everywhere(0..10, synced, None, &mut coverage).unwrap();
    println!("{coverage:#?}");
    // If the workload never did these things, the result above would mean little.
    for (count, minimum) in [
        (coverage.crashes, 2000),
        (coverage.crashes_in_recovery, 200),
        (coverage.torn_logs, 200),
        (coverage.replayed_batches, 2000),
        (coverage.flushes, 1000),
        (coverage.compactions, 500),
        (coverage.dropped_tombstones, 500),
        (coverage.deleted_tables, 500),
    ] {
        assert!(count >= minimum, "{coverage:#?}");
    }
}

#[test]
fn nothing_is_lost_if_every_write_is_synced() {
    no_acknowledged_write_is_lost(100);
}

#[test]
fn nothing_is_lost_if_half_of_the_writes_are_synced() {
    no_acknowledged_write_is_lost(50);
}

#[test]
fn nothing_is_lost_if_few_writes_are_synced() {
    no_acknowledged_write_is_lost(10);
}

/// Nothing is ever acknowledged as durable here, but what survives must still be a
/// prefix (`ST-3`), even across several log segments.
#[test]
fn a_prefix_survives_if_no_write_is_synced() {
    no_acknowledged_write_is_lost(0);
}

/// Tests the test: without these syncs the engine is broken, so the check must fail.
#[test]
fn a_missing_sync_is_noticed() {
    for target in [
        SyncTarget::Files(".wal"),
        SyncTarget::Files(".sst"),
        SyncTarget::Files("MANIFEST.tmp"),
        SyncTarget::Files("wal.tmp"),
        SyncTarget::Directory,
    ] {
        for synced in [100, 0] {
            let result = crash_everywhere(0..10, synced, Some(target), &mut Coverage::default());
            let error = result.expect_err(&format!("nobody misses the sync of {target:?}"));
            println!("{target:?}, {synced}% synced: {error}");
        }
    }
}

#[test]
fn a_failed_sync_stops_the_engine_and_loses_nothing() {
    for (seed, stop) in (0..12).flat_map(|seed| Stop::ALL.map(|stop| (seed, stop))) {
        for fail_at in 0.. {
            let mut rng = Rng::from_seed(seed);
            let disk = SimDisk::new(rng.fork());
            let mut history = History::new();
            let steps = random_steps(&mut rng, 60, 50);
            let engine = open(&disk, &mut rng).unwrap();
            disk.fail_sync_at(disk.operations() + fail_at);
            if history.run(&engine, &steps) {
                break;
            }
            // The disk works again, but the engine must not trust it.
            let mut batch = WriteBatch::new();
            batch.put("k", "v");
            let result = engine.write(&batch, Durability::Synced);
            assert!(matches!(result, Err(Error::Stopped)));
            assert!(matches!(engine.get(b"k"), Err(Error::Stopped)));
            assert!(matches!(engine.run_background_step(), Err(Error::Stopped)));

            // If only the program is killed, the next one can read data that the failed sync
            // has lost. It must not believe that this data is on the disk.
            stop.now(&disk);
            for round in 0..3 {
                disk.restart();
                if round < 2 {
                    disk.crash_at(disk.operations() + rng.below(RECOVERY));
                }
                let result = match open(&disk, &mut rng) {
                    Ok(engine) => history.check(&engine),
                    Err(_) if disk.is_crashed() => Ok(()),
                    Err(error) => Err(error.to_string()),
                };
                if let Err(error) = result {
                    panic!("seed {seed}, failed sync at {fail_at}, then {stop:?}: {error}");
                }
                disk.crash();
            }
        }
    }
}
