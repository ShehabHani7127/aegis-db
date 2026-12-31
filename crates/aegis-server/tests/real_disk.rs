//! Runs the storage engine on real files and with real threads. The simulator covers
//! neither.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use aegis_env::{Disk, DiskFile, Rng, read_file};
use aegis_server::OsDisk;
use aegis_storage::{Durability, Engine, Options, WriteBatch};

/// An empty directory for one test.
fn directory(test: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(test);
    if path.exists() {
        fs::remove_dir_all(&path).unwrap();
    }
    path
}

fn small_options() -> Options {
    Options {
        memtable_bytes: 32 << 10,
        table_bytes: 16 << 10,
        level1_bytes: 64 << 10,
        ..Options::default()
    }
}

#[test]
fn the_real_disk_keeps_the_promises_of_the_trait() {
    let path = directory("disk_contract");
    let disk = OsDisk::open(&path).unwrap();
    let mut file = disk.create("b").unwrap();
    file.append(b"hello ").unwrap();
    file.append(b"world").unwrap();
    file.sync().unwrap();
    assert_eq!(file.size().unwrap(), 11);
    let mut buf = [0; 5];
    file.read_at(6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    assert!(file.read_at(7, &mut buf).is_err(), "past the end");

    assert!(disk.create("b").is_err(), "the name is taken");
    assert!(disk.open("missing").is_err());
    disk.create("a").unwrap();
    assert_eq!(disk.list().unwrap(), ["a", "b"]);
    disk.rename("b", "a").unwrap();
    disk.sync_dir().unwrap();
    assert_eq!(disk.list().unwrap(), ["a"]);
    assert_eq!(read_file(&disk, "a").unwrap(), b"hello world");
    disk.remove("a").unwrap();
    assert_eq!(disk.list().unwrap(), [""; 0]);
}

#[test]
fn a_directory_can_be_used_only_once_at_a_time() {
    let path = directory("lock");
    let disk = OsDisk::open(&path).unwrap();
    assert!(OsDisk::open(&path).is_err());
    drop(disk);
    OsDisk::open(&path).unwrap();
}

#[test]
fn data_is_still_there_after_opening_the_database_again() {
    let path = directory("reopen");
    let key = |n: u32| format!("key{n:05}");
    for round in 0..3 {
        let disk = OsDisk::open(&path).unwrap();
        let engine = Engine::open(disk, small_options(), Rng::from_seed(round)).unwrap();
        for n in 0..2000 {
            let expected = (round > 0).then(|| format!("{}-{n}", round - 1).into_bytes());
            assert_eq!(engine.get(key(n).as_bytes()).unwrap(), expected);
        }
        for n in 0..2000 {
            let mut batch = WriteBatch::new();
            batch.put(key(n), format!("{round}-{n}"));
            engine.write(&batch, Durability::Buffered).unwrap();
        }
    }
}

/// Every batch writes the same value to two keys, so a view that sees them differ has
/// seen half a batch.
#[test]
fn threads_can_write_read_and_compact_at_the_same_time() {
    const WRITERS: u32 = 4;
    const BATCHES: u32 = 1500;

    let disk = OsDisk::open(directory("threads")).unwrap();
    let engine = &Engine::open(disk, small_options(), Rng::from_seed(1)).unwrap();
    let done = &AtomicBool::new(false);
    thread::scope(|scope| {
        let write = |writer: u32| {
            for n in 0..BATCHES {
                let mut batch = WriteBatch::new();
                for side in ["left", "right"] {
                    batch.put(format!("{side}-{writer}-{}", n % 100), format!("{n:0100}"));
                }
                let durability = if n % 100 == 0 {
                    Durability::Synced
                } else {
                    Durability::Buffered
                };
                engine.write(&batch, durability).unwrap();
            }
        };
        let read = || {
            while !done.load(Ordering::Relaxed) {
                let view = engine.read_view().unwrap();
                let side = |start: &[u8], end: &[u8]| -> Vec<_> {
                    let scan = view.scan(start, Some(end)).unwrap();
                    scan.map(|item| item.unwrap().1).collect()
                };
                assert_eq!(side(b"left", b"leftz"), side(b"right", b"rightz"));
            }
        };
        let compact = || {
            while !done.load(Ordering::Relaxed) {
                if !engine.run_background_step().unwrap() {
                    thread::yield_now();
                }
            }
        };
        scope.spawn(read);
        scope.spawn(read);
        scope.spawn(compact);
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| scope.spawn(move || write(w)))
            .collect();
        let results: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        // Let the other threads finish even if a writer failed.
        done.store(true, Ordering::Relaxed);
        assert!(results.iter().all(Result::is_ok));
    });
    assert_eq!(engine.scan(&[], None).unwrap().count(), 2 * 4 * 100);
    for writer in 0..WRITERS {
        for n in 0..100 {
            let value = engine.get(format!("left-{writer}-{n}").as_bytes()).unwrap();
            let last = BATCHES - 100 + n;
            assert_eq!(value, Some(format!("{last:0100}").into_bytes()));
        }
    }
    assert!(engine.stats().unwrap().compactions > 0);
}
