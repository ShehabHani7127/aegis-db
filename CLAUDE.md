# AegisDB: guide for new sessions

A distributed transactional database in Rust, built from scratch, whose main feature is
deterministic simulation testing (DST) with a linearizability checker. It is a portfolio
project of a first-year CS student who must be able to defend every part in interviews.
**Teaching is part of the job**, not an extra.

## Current status

- **M0 (design and workspace): done.** The user approved the design decisions in section 14 of
  `DESIGN.md`.
- **M1 (storage engine): done and approved.** `aegis-storage`, plus the disk traits, the PRNG and
  the stable hash in `aegis-env`, the simulated disk in `aegis-sim`, the real one in
  `aegis-server`.
- **M2 (MVCC and transactions): done and approved.** `aegis-mvcc` has `Database` for one node, and
  `Snapshot` and `LockTable` for the shards of M5. `aegis-sim` has `check_serial_order`, the checker
  for transactions.
- **M3 (deterministic simulator): done and approved.** `aegis-env` has `Process`, the
  interface of a node. `aegis-sim` has `Simulation`, `Faults`, `History::check` (linearizability)
  and `run_seeds`. Its guinea pig is a quorum register in `crates/aegis-sim/tests/register`.
- **M4 (Raft): done, awaiting the user's review.** `aegis-raft` is the pure algorithm.
  `aegis-cluster` has `Replica`, which runs it on the storage engine for any `StateMachine`.
  `aegis-server` has `Node`, the `tokio` driver. `crates/aegis-cluster/tests/kv` is a test store with
  clients. The simulator and the real driver run the same code of it.
- **Next: M5, shards and two-phase commit** (`aegis-cluster`). Do not start it without a go-ahead.

Useful to know later:

- `crates/aegis-cluster/tests/rules` checks `RA-1` to `RA-9` after every event. M5 can reuse it for
  each group.
- Every written value must be unique, or the linearizability checker gives up more often.
- Look for planted bugs only with seeds that the correct program passes (`SEEDS` in the chaos test).
- The feature `planted-bugs` of `aegis-raft` is for tests. The architecture test keeps it out of
  production code.
- `Config::leader_timeout` is separate from the election timeout, because a leader that steps down
  early hides bugs in reads.
- M5: a node will run several replicas on one engine. Each `Replica::work` does its own fsync now. To
  share it, collect their writes in one batch.
- M5: `crates/aegis-mvcc/tests/prepared.rs` is a small model of a shard with overlapping commits.
- M5: garbage collection relies on `TX-3`. Installing a shard snapshot writes old versions after
  new ones, so it must not run at the same time (DESIGN.md section 5.6).
- M5: `Watermark` in `garbage.rs` knows only one shard so far.

## How to work

- One milestone at a time. **Stop after each one and summarize. Wait for approval.**
- Read the matching section of `DESIGN.md` before coding. If the code shows that the design is
  wrong, change `DESIGN.md` in the same commit.
- At the end of a milestone: run the checks below, commit, update this file and the status table
  in `README.md`, add a `LEARNING.md` section, push, and confirm that CI is green.
- A `LEARNING.md` section explains in simple language what was built, why, and the hardest bug
  or tradeoff. It ends with 5 interview questions.

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```

## Honesty rules

- Never invent a number, fake a passing test or stub out a core algorithm.
- Every number in `README.md` and `REPORT.md` comes from a script in this repository.
- The checker's answer "unknown" is never counted as a pass.
- Say what does not work. Limitations go in DESIGN.md section 13 and later in `REPORT.md`.

## Architecture rules

`crates/aegis-server/tests/architecture.rs` and `clippy.toml` enforce the first three.

1. Dependencies follow DESIGN.md section 3.1. `aegis-sim` is only ever a dev-dependency.
2. Core crates (all except `aegis-server`) use no external crates in production code.
   Dev-dependencies are fine.
3. Core crates never touch the real clock, disk, network, threads or randomness, and never use
   `HashMap` or `HashSet`. A node is a `Process`: it is given the time and its messages.
4. Raft and the shard state machine are plain functions from events to effects. `async` is
   allowed only in the transaction coordinator and the SQL executor, and never names `tokio`.
5. No correctness argument may depend on a clock. Timeouts affect progress only.
6. Persist before promise: fsync the state before sending a message that depends on it.
7. A failed `fsync` is fatal. Never retry it.
8. File formats have a version field, and a test with fixed bytes.

Named invariants (`ST-*`, `TX-*`, `RA-*`, `TP-*`, `DET-*`) are defined in `DESIGN.md`. Mention
the name in the test that checks it.

## Conventions

- Rust version is pinned in `rust-toolchain.toml`. Upgrade it in a commit of its own.
- `unsafe` is forbidden. Every public item has a doc comment.
- `unwrap` and `expect` are lint errors outside tests. For a broken invariant, use `expect`
  under `#[expect(clippy::expect_used, reason = "...")]`.
- Integration tests with helper functions need `#![allow(clippy::unwrap_used, reason = "...")]`
  at the top, because Clippy's exemption only covers `#[test]` functions.
- Shared dependency versions go in `[workspace.dependencies]` in the root `Cargo.toml`.
- Never call `sleep` in a test.
- Random tests take a seed from a fixed range, and print it when they fail. A test with faults
  counts what happened and fails if it was too gentle (see `Coverage` in
  `crates/aegis-storage/tests/crash.rs`).
- Before trusting a new test, plant the bug it should catch and watch it fail. Check that the test
  you *expected* to fail is the one that did. After fixing a bug, take the fix out again and check
  that the test which found it still does.
- If a chaos test fails, it prints a command with `AEGIS_SEEDS` that repeats the run with a trace.
- The hashes in the two tests `the_trace_is_the_same_on_every_machine` change with every change of
  the simulator, and the one in `aegis-cluster` also with Raft and the storage engine. Update them
  then. If nothing was changed, a different hash is a bug.
