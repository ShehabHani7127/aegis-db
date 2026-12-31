//! What the integration tests share: a model of the engine, and random workloads.
//!
//! Tests that find a problem print the seed. The same seed repeats the same run.

#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test file is a crate of its own and uses a different part of this one"
)]

use std::collections::BTreeMap;

use aegis_env::Rng;
use aegis_sim::SimDisk;
use aegis_storage::{Durability, Engine, Options, ReadView, Result, WriteBatch};

/// What the database should contain. Obviously correct, unlike the engine.
pub type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Sizes so small that a short test exercises every part of the engine.
pub fn tiny_options() -> Options {
    Options {
        memtable_bytes: 1200,
        block_bytes: 128,
        table_bytes: 400,
        level0_compaction_files: 2,
        level0_stall_files: 3,
        level1_bytes: 1200,
        level_multiplier: 2,
        ..Options::default()
    }
}

pub fn open(disk: &SimDisk, rng: &mut Rng) -> Result<Engine<SimDisk>> {
    Engine::open(disk.clone(), tiny_options(), rng.fork())
}

/// One step of a workload.
#[derive(Clone, Debug)]
pub enum Step {
    Write(WriteBatch, Durability),
    Background,
}

/// A batch, along with its effect on the model.
pub fn random_batch(rng: &mut Rng) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for _ in 0..rng.range(1..5) {
        let key = random_key(rng);
        if rng.chance(1, 4) {
            batch.delete(key);
        } else {
            // Some values span several disk sectors, so that crashes can tear them.
            let max = if rng.chance(1, 10) { 1500 } else { 40 };
            let mut value = vec![0; rng.below(max) as usize];
            rng.fill(&mut value);
            batch.put(key, value);
        }
    }
    batch
}

/// There are few keys, so that overwriting and deleting them is common.
pub fn random_key(rng: &mut Rng) -> Vec<u8> {
    format!("key{:02}", rng.below(40)).into_bytes()
}

pub fn random_steps(rng: &mut Rng, count: usize, synced: u64) -> Vec<Step> {
    let step = |_| {
        if rng.chance(1, 4) {
            return Step::Background;
        }
        let durability = if rng.chance(synced, 100) {
            Durability::Synced
        } else {
            Durability::Buffered
        };
        Step::Write(random_batch(rng), durability)
    };
    (0..count).map(step).collect()
}

/// Reads the whole database, both by scanning and key by key, and checks that the two
/// agree.
pub fn contents<F: aegis_env::DiskFile>(view: &ReadView<F>) -> Result<Model> {
    let scanned: Model = view.scan(&[], None)?.collect::<Result<_>>()?;
    for key in 0..40 {
        let key = format!("key{key:02}").into_bytes();
        assert_eq!(view.get(&key)?.as_ref(), scanned.get(&key));
    }
    Ok(scanned)
}
