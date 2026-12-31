//! Micro-benchmarks of the storage engine on a real disk.
//!
//! Run them with `cargo bench --bench storage`. The database lives in `target/tmp`, so
//! the results depend on the disk that holds the repository.

#![allow(
    clippy::unwrap_used,
    missing_docs,
    reason = "a benchmark may just fail"
)]

use std::hint::black_box;
use std::path::Path;

use aegis_env::Rng;
use aegis_server::OsDisk;
use aegis_storage::{Durability, Engine, Options, WriteBatch};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

/// The number of keys in the database that is read.
const KEYS: u64 = 200_000;
const VALUE_LEN: usize = 100;

fn new_engine(name: &str) -> Engine<OsDisk> {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    // Start from nothing, whatever an earlier run left behind.
    let _ = std::fs::remove_dir_all(&path);
    let disk = OsDisk::open(path).unwrap();
    Engine::open(disk, Options::default(), Rng::from_seed(1)).unwrap()
}

fn key(n: u64) -> Vec<u8> {
    format!("user{n:012}").into_bytes()
}

/// A batch with one random key and value.
fn random_write(rng: &mut Rng) -> WriteBatch {
    let mut value = vec![0; VALUE_LEN];
    rng.fill(&mut value);
    let mut batch = WriteBatch::new();
    batch.put(key(rng.below(KEYS)), value);
    batch
}

fn writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("write");
    group.throughput(Throughput::Elements(1));
    for (name, durability) in [
        ("buffered", Durability::Buffered),
        ("synced", Durability::Synced),
    ] {
        let engine = new_engine(name);
        let mut rng = Rng::from_seed(1);
        // The time includes flushes and compactions, because without background steps
        // the writes do that work themselves.
        group.bench_function(name, |b| {
            b.iter(|| engine.write(&random_write(&mut rng), durability).unwrap());
        });
    }
}

fn reads(c: &mut Criterion) {
    let engine = new_engine("reads");
    let mut rng = Rng::from_seed(1);
    for n in 0..KEYS {
        let mut batch = WriteBatch::new();
        // Only even keys, so that odd ones are missing but within the key range.
        batch.put(key(2 * (n * 7919 % KEYS)), vec![0; VALUE_LEN]);
        engine.write(&batch, Durability::Buffered).unwrap();
    }
    engine.flush().unwrap();
    while engine.run_background_step().unwrap() {}
    println!("{:?}", engine.stats().unwrap());

    let mut group = c.benchmark_group("read");
    group.throughput(Throughput::Elements(1));
    group.bench_function("get existing key", |b| {
        b.iter(|| {
            let found = engine.get(&key(2 * rng.below(KEYS))).unwrap();
            assert!(black_box(found).is_some());
        });
    });
    group.bench_function("get missing key", |b| {
        b.iter(|| {
            let found = engine.get(&key(2 * rng.below(KEYS) + 1)).unwrap();
            assert!(black_box(found).is_none());
        });
    });
    group.throughput(Throughput::Elements(1000));
    group.bench_function("scan 1000 keys", |b| {
        b.iter(|| {
            let start = key(2 * rng.below(KEYS - 1000));
            let scan = engine.scan(&start, None).unwrap();
            assert_eq!(scan.take(1000).filter(Result::is_ok).count(), 1000);
        });
    });
}

criterion_group!(benches, writes, reads);
criterion_main!(benches);
