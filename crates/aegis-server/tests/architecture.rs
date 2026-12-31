//! Enforces the crate layering of `DESIGN.md` section 3.
//!
//! A layering rule that lives only in a document gets broken by accident. This test
//! reads the `Cargo.toml` of every crate and fails if one of them breaks a rule, for
//! example if production code starts to depend on the simulator.
//!
//! The rules are a pure function from a manifest to a list of violations, so the
//! checker is itself tested against manifests that are wrong on purpose.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use toml::{Table, Value};

/// The one crate that may use external crates and lift the determinism bans.
const EDGE_CRATE: &str = "aegis-server";

/// The simulator: every crate may test with it, no crate may ship it.
const SIMULATOR: &str = "aegis-sim";

/// The feature that lets tests switch off safety rules. No crate may ship it.
const PLANTED_BUGS: &str = "planted-bugs";

/// Each crate, with the workspace crates that its production code may depend on.
///
/// Changing this table is an architecture change: update `DESIGN.md` section 3 too.
const LAYERS: &[(&str, &[&str])] = &[
    ("aegis-env", &[]),
    ("aegis-storage", &["aegis-env"]),
    ("aegis-raft", &["aegis-env"]),
    ("aegis-sim", &["aegis-env"]),
    ("aegis-mvcc", &["aegis-env", "aegis-storage"]),
    ("aegis-sql", &["aegis-env", "aegis-mvcc"]),
    (
        "aegis-cluster",
        &["aegis-env", "aegis-storage", "aegis-mvcc", "aegis-raft"],
    ),
    (
        "aegis-server",
        &[
            "aegis-env",
            "aegis-storage",
            "aegis-mvcc",
            "aegis-raft",
            "aegis-cluster",
            "aegis-sql",
        ],
    ),
];

/// Returns every layering rule that `manifest`, the `Cargo.toml` of `krate`, breaks.
fn violations(krate: &str, manifest: &str) -> Vec<String> {
    let Some((_, allowed)) = LAYERS.iter().find(|(name, _)| *name == krate) else {
        return vec![format!("{krate}: not listed in LAYERS")];
    };
    let manifest: Table = match manifest.parse() {
        Ok(table) => table,
        Err(error) => return vec![format!("{krate}: invalid Cargo.toml: {error}")],
    };
    let mut found = Vec::new();

    for dep in dependency_names(&manifest, "dependencies") {
        if dep == SIMULATOR {
            found.push(format!("{krate}: production code depends on the simulator"));
        } else if is_internal(&dep) {
            if !allowed.contains(&dep.as_str()) {
                found.push(format!("{krate}: may not depend on {dep}"));
            }
        } else if krate != EDGE_CRATE {
            found.push(format!("{krate}: core crate uses external crate {dep}"));
        }
    }

    // Tests may add the simulator, but may not reach up to a higher layer: that would
    // be a dependency cycle, which Cargo tolerates for dev-dependencies.
    for dep in dependency_names(&manifest, "dev-dependencies") {
        if is_internal(&dep) && dep != SIMULATOR && !allowed.contains(&dep.as_str()) {
            found.push(format!("{krate}: tests may not depend on {dep}"));
        }
    }

    // The feature may exist, and tests may use it, but nothing may switch it on for others.
    let mut enabled = strings(manifest.get("features").into_iter().flat_map(values));
    let dependencies = manifest.get("dependencies").into_iter().flat_map(values);
    enabled.extend(strings(
        dependencies.filter_map(|spec| spec.get("features")),
    ));
    let names_it = |feature: &String| feature.split('/').next_back() == Some(PLANTED_BUGS);
    if enabled.iter().any(names_it) {
        found.push(format!("{krate}: production code enables {PLANTED_BUGS}"));
    }

    // Other places a dependency can hide. Core crates have no use for them.
    if krate != EDGE_CRATE {
        for table in ["build-dependencies", "target"] {
            if manifest.contains_key(table) {
                found.push(format!("{krate}: core crate has a [{table}] table"));
            }
        }
    }

    let inherits_lints = manifest
        .get("lints")
        .and_then(|lints| lints.get("workspace"))
        .and_then(Value::as_bool);
    if inherits_lints != Some(true) {
        found.push(format!("{krate}: does not inherit the workspace lints"));
    }
    found
}

fn values(table: &Value) -> impl Iterator<Item = &Value> {
    table
        .as_table()
        .into_iter()
        .flatten()
        .map(|(_, value)| value)
}

/// All strings in these lists.
fn strings<'a>(lists: impl Iterator<Item = &'a Value>) -> Vec<String> {
    let items = lists.filter_map(Value::as_array).flatten();
    items.filter_map(Value::as_str).map(str::to_owned).collect()
}

/// The real package names in a dependency table, seeing through `package = "..."` renames.
fn dependency_names(manifest: &Table, table: &str) -> Vec<String> {
    let Some(deps) = manifest.get(table).and_then(Value::as_table) else {
        return Vec::new();
    };
    deps.iter()
        .map(|(key, spec)| {
            let renamed = spec.get("package").and_then(Value::as_str);
            renamed.unwrap_or(key).to_owned()
        })
        .collect()
}

fn is_internal(name: &str) -> bool {
    name.starts_with("aegis-")
}

fn workspace_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.canonicalize().unwrap()
}

/// The directory name of every crate under `crates/`.
fn crates_on_disk() -> BTreeSet<String> {
    fs::read_dir(workspace_root().join("crates"))
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().join("Cargo.toml").is_file())
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect()
}

#[test]
fn every_crate_is_listed_and_every_listed_crate_exists() {
    let listed: BTreeSet<String> = LAYERS.iter().map(|(name, _)| (*name).to_owned()).collect();
    assert_eq!(crates_on_disk(), listed);
}

#[test]
fn every_crate_respects_the_layering() {
    let found: Vec<String> = crates_on_disk()
        .iter()
        .flat_map(|krate| {
            let path = workspace_root().join("crates").join(krate);
            let manifest = fs::read_to_string(path.join("Cargo.toml")).unwrap();
            violations(krate, &manifest)
        })
        .collect();
    assert!(found.is_empty(), "layering violations: {found:#?}");
}

/// Clippy uses the `clippy.toml` nearest to a crate, so a second one would silently
/// switch off the determinism bans for that crate.
#[test]
fn only_the_edge_crate_overrides_the_determinism_bans() {
    for krate in crates_on_disk() {
        let dir = workspace_root().join("crates").join(&krate);
        for file in ["clippy.toml", ".clippy.toml"] {
            if dir.join(file).exists() {
                assert_eq!(krate, EDGE_CRATE, "{krate} must not have its own {file}");
            }
        }
    }
}

/// The table itself must be a layering: a crate may only use crates listed before it.
#[test]
fn the_layer_table_has_no_cycles() {
    let mut below = BTreeSet::new();
    for (krate, allowed) in LAYERS {
        for dep in *allowed {
            assert!(below.contains(dep), "{krate} is listed before {dep}");
        }
        below.insert(*krate);
    }
}

// The remaining tests check the checker: each feeds it a manifest that is wrong on
// purpose and expects exactly that mistake to be reported.

fn check(krate: &str, dependencies: &str) -> Vec<String> {
    violations(krate, &format!("lints.workspace = true\n{dependencies}"))
}

#[test]
fn accepts_a_correct_manifest() {
    let manifest = "
        [dependencies]
        aegis-env.workspace = true
        aegis-storage = { path = '../aegis-storage' }
        [dev-dependencies]
        aegis-sim.workspace = true
        proptest = '1'
    ";
    assert_eq!(check("aegis-mvcc", manifest), Vec::<String>::new());
}

#[test]
fn rejects_shipping_the_simulator() {
    let found = check("aegis-server", "[dependencies]\naegis-sim.workspace = true");
    assert_eq!(
        found,
        ["aegis-server: production code depends on the simulator"]
    );
}

#[test]
fn rejects_a_dependency_on_a_higher_layer() {
    let found = check(
        "aegis-storage",
        "[dependencies]\naegis-mvcc.workspace = true",
    );
    assert_eq!(found, ["aegis-storage: may not depend on aegis-mvcc"]);
}

#[test]
fn rejects_tests_that_reach_up_a_layer() {
    let found = check(
        "aegis-sim",
        "[dev-dependencies]\naegis-raft.workspace = true",
    );
    assert_eq!(found, ["aegis-sim: tests may not depend on aegis-raft"]);
}

#[test]
fn rejects_external_crates_in_core_code() {
    let found = check("aegis-raft", "[dependencies]\ntokio = '1'");
    assert_eq!(found, ["aegis-raft: core crate uses external crate tokio"]);
}

#[test]
fn sees_through_renamed_dependencies() {
    let found = check(
        "aegis-raft",
        "[dependencies]\nhelper = { package = 'aegis-sim', path = '../aegis-sim' }",
    );
    assert_eq!(
        found,
        ["aegis-raft: production code depends on the simulator"]
    );
}

#[test]
fn rejects_dependencies_hidden_in_other_tables() {
    let found = check(
        "aegis-raft",
        "[target.'cfg(unix)'.dependencies]\nlibc = '1'",
    );
    assert_eq!(found, ["aegis-raft: core crate has a [target] table"]);
}

#[test]
fn rejects_planted_bugs_in_production() {
    let expected = |krate: &str| vec![format!("{krate}: production code enables planted-bugs")];
    let manifest = "
        [dependencies]
        aegis-raft = { workspace = true, features = ['planted-bugs'] }
    ";
    assert_eq!(check("aegis-cluster", manifest), expected("aegis-cluster"));
    for features in [
        "default = ['planted-bugs']",
        "chaos = ['aegis-raft/planted-bugs']",
    ] {
        let found = check("aegis-cluster", &format!("[features]\n{features}"));
        assert_eq!(found, expected("aegis-cluster"));
    }

    let fine = "
        [features]
        planted-bugs = []
        [dev-dependencies]
        aegis-raft = { workspace = true, features = ['planted-bugs'] }
    ";
    assert_eq!(check("aegis-cluster", fine), Vec::<String>::new());
}

#[test]
fn rejects_a_crate_that_opts_out_of_the_lints() {
    let found = violations("aegis-raft", "[dependencies]");
    assert_eq!(found, ["aegis-raft: does not inherit the workspace lints"]);
}

#[test]
fn rejects_an_unknown_crate() {
    let found = check("aegis-surprise", "");
    assert_eq!(found, ["aegis-surprise: not listed in LAYERS"]);
}
