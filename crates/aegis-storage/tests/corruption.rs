//! Flips bits in every file of a database. Damage must be reported, and never returned
//! as if it were data. This covers `ST-7`.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::{Disk, Rng, read_file};
use aegis_sim::SimDisk;
use aegis_storage::{Durability, Error, WriteBatch};

use common::{Model, contents, open, random_batch};

/// Creates a database with several tables, and three batches that are only in the log.
///
/// Returns its contents, and what they would be without the last batch.
fn database(rng: &mut Rng) -> (SimDisk, Model, Model) {
    let disk = SimDisk::new(rng.fork());
    let engine = open(&disk, rng).unwrap();
    for _ in 0..80 {
        engine
            .write(&random_batch(rng), Durability::Buffered)
            .unwrap();
    }
    engine.flush().unwrap();
    // Only live files should be left. Damage to a file that is about to be deleted has no
    // effect, and nobody would report it.
    while engine.run_background_step().unwrap() {}
    engine
        .write(&random_batch(rng), Durability::Buffered)
        .unwrap();
    engine.flush().unwrap();
    let levels = engine.stats().unwrap().tables_per_level;
    assert!(levels[0] > 0 && levels[1..].iter().any(|&tables| tables > 0));
    let mut without_last = Model::new();
    for name in ["x", "y", "z"] {
        without_last = contents(&engine.read_view().unwrap()).unwrap();
        let mut batch = WriteBatch::new();
        batch.put(name, "only in the log");
        engine.write(&batch, Durability::Synced).unwrap();
    }
    let complete = contents(&engine.read_view().unwrap()).unwrap();
    (disk, complete, without_last)
}

/// Flips one bit in a copy of the database, then reads everything.
fn read_after_flip(disk: &SimDisk, name: &str, offset: usize) -> Result<Model, Error> {
    let disk = disk.duplicate();
    disk.flip_bit(name, offset, (offset % 8) as u8);
    let engine = open(&disk, &mut Rng::from_seed(offset as u64))?;
    contents(&engine.read_view()?)
}

/// Runs `check` on the outcome of a flip in every byte of every file with this suffix,
/// along with the contents without the last batch.
fn flip_every_byte(suffix: &str, check: impl Fn(Result<Model, Error>, &Model, usize)) {
    for seed in 0..3 {
        let (disk, _, without_last) = database(&mut Rng::from_seed(seed));
        let names = disk.list().unwrap();
        let names: Vec<_> = names.iter().filter(|name| name.ends_with(suffix)).collect();
        assert!(!names.is_empty());
        for name in names {
            for offset in 0..read_file(&disk, name).unwrap().len() {
                check(read_after_flip(&disk, name, offset), &without_last, offset);
            }
        }
    }
}

fn is_corruption(result: &Result<Model, Error>) -> bool {
    matches!(result, Err(Error::Corruption { .. }))
}

#[test]
fn damage_to_a_table_is_always_reported() {
    flip_every_byte(".sst", |found, _, offset| {
        assert!(is_corruption(&found), "undetected at offset {offset}");
    });
}

#[test]
fn damage_to_the_manifest_is_always_reported() {
    flip_every_byte("MANIFEST", |found, _, offset| {
        assert!(is_corruption(&found), "undetected at offset {offset}");
    });
}

/// The limitation described at the end of `DESIGN.md` section 4.4: if the last batch in
/// the log decays, it cannot be told apart from a torn write. Damage anywhere else is
/// reported.
#[test]
fn damage_to_the_log_is_reported_except_in_the_last_batch() {
    flip_every_byte(".wal", |found, without_last, offset| {
        assert!(
            is_corruption(&found) || found.as_ref().is_ok_and(|found| found == without_last),
            "undetected at offset {offset}"
        );
    });
}

/// Once the log has moved on to the next segment, even damage to the last batch of the
/// old one is noticed: the new segment knows where the old one ended.
#[test]
fn damage_to_a_sealed_log_segment_is_always_reported() {
    let mut rng = Rng::from_seed(1);
    let disk = SimDisk::new(rng.fork());
    let engine = open(&disk, &mut rng).unwrap();
    let sealed = loop {
        let batch = random_batch(&mut rng);
        engine.write(&batch, Durability::Buffered).unwrap();
        let names = disk.list().unwrap();
        let mut segments = names.into_iter().filter(|name| name.ends_with(".wal"));
        if let (Some(sealed), Some(_)) = (segments.next(), segments.next()) {
            break sealed;
        }
    };
    for offset in 0..read_file(&disk, &sealed).unwrap().len() {
        let found = read_after_flip(&disk, &sealed, offset);
        assert!(is_corruption(&found), "undetected at offset {offset}");
    }
}

#[test]
fn a_missing_file_is_reported_and_nothing_is_changed() {
    for seed in 0..5 {
        let mut rng = Rng::from_seed(seed);
        let (original, complete, _) = database(&mut rng);
        for missing in original.list().unwrap() {
            let disk = original.duplicate();
            disk.rename(&missing, "moved").unwrap();
            let names = disk.list().unwrap();
            let error = open(&disk, &mut rng).err().unwrap();
            println!("without {missing}: {error}");
            assert_eq!(disk.list().unwrap(), names);
            // The files that are left were not touched, so putting it back helps.
            disk.rename("moved", &missing).unwrap();
            let engine = open(&disk, &mut rng).unwrap();
            assert_eq!(contents(&engine.read_view().unwrap()).unwrap(), complete);
        }
    }
}
