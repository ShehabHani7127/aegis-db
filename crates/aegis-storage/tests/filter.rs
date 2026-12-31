//! Tests what the transaction layer relies on: scans that use the Bloom filters, and
//! removing entries during compaction.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use aegis_env::Rng;
use aegis_sim::SimDisk;
use aegis_storage::{
    CompactionFilter, Durability, Engine, FilterPrefix, Judge, Options, Verdict, WriteBatch,
};

use common::{Model, contents, random_batch, tiny_options};

fn open(options: Options, rng: &mut Rng) -> Engine<SimDisk> {
    let disk = SimDisk::new(rng.fork());
    Engine::open(disk, options, rng.fork()).unwrap()
}

#[test]
fn a_prefix_scan_finds_the_same_as_a_plain_scan() {
    for seed in 0..20 {
        println!("seed {seed}");
        let mut rng = Rng::from_seed(seed);
        // Keys look like "key07", so there are up to ten with the same prefix.
        let options = Options {
            filter_prefix: FilterPrefix {
                id: 1,
                extract: |key| &key[..key.len().min(4)],
            },
            ..tiny_options()
        };
        let engine = open(options, &mut rng);
        for _ in 0..100 {
            engine
                .write(&random_batch(&mut rng), Durability::Buffered)
                .unwrap();
            let view = engine.read_view().unwrap();
            for prefix in 0..5 {
                let start = format!("key{prefix}{}", rng.below(10));
                let end = format!("key{}", prefix + 1);
                let found = view.scan_prefix(start.as_bytes(), end.as_bytes()).unwrap();
                let expected = view.scan(start.as_bytes(), Some(end.as_bytes())).unwrap();
                assert!(found.map(Result::unwrap).eq(expected.map(Result::unwrap)));
            }
        }
    }
}

fn is_unwanted(value: &[u8]) -> bool {
    value.first().is_some_and(|byte| *byte < 100)
}

#[derive(Debug)]
struct DropUnwanted;

impl CompactionFilter for DropUnwanted {
    fn start(&self) -> Judge<'_> {
        Box::new(|_, value| {
            if is_unwanted(value) {
                Verdict::Drop
            } else {
                Verdict::Keep
            }
        })
    }
}

/// A dropped entry must not uncover an older value of the same key further down.
#[test]
fn dropping_an_entry_is_like_deleting_its_key() {
    let (mut filtered, mut deepest) = (0, None);
    for seed in 0..40 {
        println!("seed {seed}");
        let mut rng = Rng::from_seed(seed);
        let options = Options {
            compaction_filter: Some(Arc::new(DropUnwanted)),
            ..tiny_options()
        };
        let engine = open(options, &mut rng);
        let mut model = Model::new();
        for _ in 0..300 {
            let batch = random_batch(&mut rng);
            engine.write(&batch, Durability::Buffered).unwrap();
            engine.run_background_step().unwrap();
            for (key, value) in batch.iter() {
                match value {
                    Some(value) => model.insert(key.to_vec(), value.to_vec()),
                    None => model.remove(key),
                };
            }
            let found = contents(&engine.read_view().unwrap()).unwrap();
            for (key, value) in &found {
                assert_eq!(model.get(key), Some(value));
            }
            for (key, value) in &model {
                assert!(found.contains_key(key) || is_unwanted(value));
            }
        }
        let stats = engine.stats().unwrap();
        filtered += stats.filtered_entries;
        deepest = deepest.max(
            stats
                .tables_per_level
                .iter()
                .rposition(|&tables| tables > 0),
        );
    }
    assert!(filtered > 1000, "{filtered}");
    assert!(
        deepest >= Some(3),
        "there was hardly anything to uncover: {deepest:?}"
    );
}

const MARKER: &[u8] = b"everything after this in the group is gone";

/// Keys look like `group/number`. A marker hides the rest of its group.
#[derive(Debug)]
struct DropHidden;

impl CompactionFilter for DropHidden {
    fn start(&self) -> Judge<'_> {
        let mut hidden_group = None;
        Box::new(move |key, value| {
            if hidden_group == Some(key[0]) {
                Verdict::Drop
            } else if value == MARKER {
                hidden_group = Some(key[0]);
                Verdict::DropUnlessFollowed {
                    end: vec![key[0] + 1],
                }
            } else {
                Verdict::Keep
            }
        })
    }
}

/// The marker has to stay for as long as there is something to hide, in *any* table. The
/// rest of the group is not always further down: compaction may have moved the table with
/// the marker, and not yet its neighbour on the same level.
#[test]
fn a_marker_goes_only_after_everything_that_it_hides() {
    let mut vanished = 0;
    for seed in 0..100 {
        println!("seed {seed}");
        let mut rng = Rng::from_seed(seed);
        let options = Options {
            compaction_filter: Some(Arc::new(DropHidden)),
            ..tiny_options()
        };
        let engine = open(options, &mut rng);
        let mut model = Model::new();
        let mut used = BTreeSet::new();
        for _ in 0..200 {
            let mut batch = WriteBatch::new();
            for _ in 0..4 {
                // Like versions of a value, these keys are never overwritten.
                let key = format!("{}/{:04}", rng.below(5), rng.below(1000)).into_bytes();
                if !used.insert(key.clone()) {
                    continue;
                }
                let value = if rng.chance(1, 30) {
                    MARKER.to_vec()
                } else {
                    vec![b'x'; 60]
                };
                batch.put(key.clone(), value.clone());
                model.insert(key, value);
            }
            engine.write(&batch, Durability::Buffered).unwrap();
            engine.run_background_step().unwrap();

            let found = engine.scan(&[], None).unwrap();
            let found: Model = found.map(Result::unwrap).collect();
            let gone: Vec<_> = model
                .extract_if(.., |key, _| !found.contains_key(key))
                .collect();
            for (key, _) in gone.iter().filter(|(_, value)| value == MARKER) {
                let (group, end) = (vec![key[0]], vec![key[0] + 1]);
                // A marker may also go because an earlier one hides it.
                let mut earlier = found.range(group..key.clone());
                if earlier.any(|(_, value)| value == MARKER) {
                    continue;
                }
                // The write itself may have compacted before it added its own keys.
                let is_new = |key| batch.iter().any(|(new, _)| new == key);
                let mut hidden = found.range(key.clone()..end);
                assert_eq!(hidden.find(|(key, _)| !is_new(key.as_slice())), None);
                vanished += 1;
            }
        }
    }
    assert!(vanished > 100, "{vanished}");
}
