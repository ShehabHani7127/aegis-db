# AegisDB: guide for new sessions

A distributed transactional database in Rust, built from scratch, whose main feature is
deterministic simulation testing (DST) with a linearizability checker. It is a portfolio
project of a first-year CS student who must be able to defend every part in interviews.
**Teaching is part of the job**, not an extra.

## Current status

- **M0 (design and workspace): written, not finished.** All local checks pass on Linux. Still to
  do: push, see CI green on all three systems, then set M0 to "Done" here and in `README.md`, and
  get the user's approval. There is no database code.
- **Next: M1, the storage engine** (`aegis-storage`). Do not start it without a go-ahead.

Decisions the user has been asked to confirm (DESIGN.md section 14): the extra crate
`aegis-env`, read validation instead of Cahill's SSI, hash sharding, a central timestamp
oracle, and fixed cluster membership.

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
   `HashMap` or `HashSet`. They go through `aegis-env`.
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
