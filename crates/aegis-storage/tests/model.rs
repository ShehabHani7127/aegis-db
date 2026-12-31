//! Compares the engine with a plain sorted map while flushes and compactions rearrange
//! everything underneath. This covers `ST-6`.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::{Disk, Rng};
use aegis_sim::{SimDisk, SimFile};
use aegis_storage::{Durability, Engine, Error, FilterPrefix, Options, ReadView, WriteBatch};

use common::{Model, contents, open, random_batch, random_key, tiny_options};

fn new_disk(rng: &mut Rng) -> SimDisk {
    SimDisk::new(rng.fork())
}

fn write(engine: &Engine<SimDisk>, model: &mut Model, batch: &WriteBatch) {
    engine.write(batch, Durability::Buffered).unwrap();
    for (key, value) in batch.iter() {
        match value {
            Some(value) => model.insert(key.to_vec(), value.to_vec()),
            None => model.remove(key),
        };
    }
}

fn check_random_scan(view: &ReadView<SimFile>, model: &Model, rng: &mut Rng) {
    let (start, end) = (random_key(rng), random_key(rng));
    let scan = view.scan(&start, Some(&end)).unwrap().map(Result::unwrap);
    let in_range = |key: &Vec<u8>| *key >= start && *key < end;
    let expected = model.iter().filter(|(key, _)| in_range(key));
    assert!(scan.eq(expected.map(|(key, value)| (key.clone(), value.clone()))));
}

#[test]
fn the_engine_behaves_like_a_sorted_map_and_old_views_never_change() {
    let mut max_depth = 0;
    for seed in 0..60 {
        println!("seed {seed}");
        let mut rng = Rng::from_seed(seed);
        let disk = new_disk(&mut rng);
        let engine = open(&disk, &mut rng).unwrap();
        let mut model = Model::new();
        let mut views = Vec::new();
        for _ in 0..400 {
            match rng.below(20) {
                0..12 => write(&engine, &mut model, &random_batch(&mut rng)),
                12..16 => {
                    engine.run_background_step().unwrap();
                }
                16 => engine.flush().unwrap(),
                17 => views.push((engine.read_view().unwrap(), model.clone())),
                18 if !views.is_empty() => {
                    // Check a view one last time, after a lot has happened to its files.
                    let chosen = rng.below(views.len() as u64) as usize;
                    let (view, then) = views.swap_remove(chosen);
                    assert_eq!(contents(&view).unwrap(), then);
                    check_random_scan(&view, &then, &mut rng);
                }
                _ => check_random_scan(&engine.read_view().unwrap(), &model, &mut rng),
            }
            let key = random_key(&mut rng);
            assert_eq!(engine.get(&key).unwrap(), model.get(&key).cloned());
        }
        for (view, then) in views {
            assert_eq!(contents(&view).unwrap(), then);
        }
        while engine.run_background_step().unwrap() {}
        assert_eq!(contents(&engine.read_view().unwrap()).unwrap(), model);
        let levels = engine.stats().unwrap().tables_per_level;
        max_depth = max_depth.max(levels.iter().rposition(|&tables| tables > 0).unwrap());
    }
    assert!(max_depth >= 3, "the trees were too shallow: {max_depth}");
}

#[test]
fn a_scan_is_not_disturbed_by_writes_and_compaction() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    let engine = open(&disk, &mut rng).unwrap();
    let mut model = Model::new();
    for _ in 0..200 {
        write(&engine, &mut model, &random_batch(&mut rng));
    }
    let mut found = Model::new();
    for item in engine.scan(&[], None).unwrap() {
        let (key, value) = item.unwrap();
        found.insert(key, value);
        for _ in 0..5 {
            write(&engine, &mut Model::new(), &random_batch(&mut rng));
        }
        engine.run_background_step().unwrap();
    }
    assert_eq!(found, model);
}

/// Files must not pile up: everything on disk belongs to the database once the views
/// are gone.
#[test]
fn unused_files_are_deleted_once_no_view_needs_them() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    let engine = open(&disk, &mut rng).unwrap();
    let mut model = Model::new();
    let mut fill = |engine: &Engine<SimDisk>| {
        for _ in 0..200 {
            write(engine, &mut model, &random_batch(&mut rng));
        }
        engine.flush().unwrap();
        while engine.run_background_step().unwrap() {}
    };
    let unused_tables = |engine: &Engine<SimDisk>| {
        let on_disk = disk.list().unwrap();
        let on_disk = on_disk.iter().filter(|name| name.ends_with(".sst")).count();
        let live: usize = engine.stats().unwrap().tables_per_level.iter().sum();
        on_disk - live
    };
    fill(&engine);
    let view = engine.read_view().unwrap();
    fill(&engine);
    assert!(unused_tables(&engine) > 0, "the view still needs its files");
    drop(view);
    while engine.run_background_step().unwrap() {}
    assert_eq!(unused_tables(&engine), 0);
    let segments = disk.list().unwrap();
    assert_eq!(
        segments
            .iter()
            .filter(|name| name.ends_with(".wal"))
            .count(),
        1
    );
}

/// Writes have to do the background work themselves if nobody else does.
#[test]
fn files_do_not_pile_up_without_background_steps() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    let engine = open(&disk, &mut rng).unwrap();
    let mut model = Model::new();
    let mut most_files = 0;
    for _ in 0..2000 {
        write(&engine, &mut model, &random_batch(&mut rng));
        most_files = most_files.max(disk.list().unwrap().len());
    }
    assert!(most_files < 40, "{most_files} files for at most 40 keys");
    assert_eq!(contents(&engine.read_view().unwrap()).unwrap(), model);
}

/// Without background steps, writes have to keep *every* level in shape. If they looked after
/// level 0 only, level 1 would grow forever, and each compaction would rewrite all of it.
#[test]
fn levels_keep_their_shape_without_background_steps() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    let engine = open(&disk, &mut rng).unwrap();
    for n in 0..5000 {
        let mut batch = WriteBatch::new();
        batch.put(format!("{:08}", n * 7919 % 100_003), vec![b'x'; 20]);
        engine.write(&batch, Durability::Buffered).unwrap();
    }
    let levels = engine.stats().unwrap().tables_per_level;
    println!("{levels:?}");
    // The limit is 1200 bytes, and a table has at least 400.
    assert!(levels[1] <= 10, "{levels:?}");
}

/// A few tombstones may stay, as long as there is something below them to hide. But most of
/// the 8200 have to go.
#[test]
fn tombstones_do_not_pile_up() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    let engine = open(&disk, &mut rng).unwrap();
    for _ in 0..200 {
        write(&engine, &mut Model::new(), &random_batch(&mut rng));
    }
    for _ in 0..200 {
        let mut batch = WriteBatch::new();
        batch.delete(random_key(&mut rng));
        for key in 0..40 {
            batch.delete(format!("key{key:02}"));
        }
        write(&engine, &mut Model::new(), &batch);
        engine.run_background_step().unwrap();
    }
    engine.flush().unwrap();
    while engine.run_background_step().unwrap() {}
    assert_eq!(engine.scan(&[], None).unwrap().count(), 0);
    let stats = engine.stats().unwrap();
    assert!(stats.dropped_tombstones > 0);
    assert!(
        stats.tables_per_level.iter().sum::<usize>() <= 20,
        "{stats:?}"
    );
}

#[test]
fn opening_with_another_filter_prefix_is_refused() {
    let mut rng = Rng::from_seed(1);
    let disk = new_disk(&mut rng);
    drop(open(&disk, &mut rng).unwrap());
    let options = Options {
        filter_prefix: FilterPrefix {
            id: 1,
            extract: |key| &key[..key.len().min(3)],
        },
        ..tiny_options()
    };
    let result = Engine::open(disk, options, rng);
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
}

#[test]
fn a_refused_batch_does_not_stop_the_engine() {
    let mut rng = Rng::from_seed(1);
    let engine = open(&new_disk(&mut rng), &mut rng).unwrap();
    let mut batch = WriteBatch::new();
    batch.put(vec![0; aegis_storage::MAX_KEY_LEN + 1], "");
    let result = engine.write(&batch, Durability::Synced);
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
    engine
        .write(&WriteBatch::new(), Durability::Synced)
        .unwrap();
    assert_eq!(engine.read_view().unwrap().sequence(), 0);
}
