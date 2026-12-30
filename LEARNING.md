# Learning log

One section per milestone: what was built, why it was built that way, the hardest problem, and
five interview questions to practise. Read the section, close it, then try the questions aloud.

---

## M0: Design and workspace

### What was built

There is no database yet. M0 produced three things:

1. **`DESIGN.md`**, the plan: file formats, protocols, and the rules that must always hold.
2. **A Cargo workspace** with eight crates, one per layer of the database.
3. **Guard rails**: tests, lints and CI that stop us from breaking the plan by accident.

It is worth doing this first because some decisions are nearly impossible to change later. You
cannot add determinism to a finished database. One hidden `Instant::now()` deep in the code is
enough to ruin it.

### The five ideas to understand

**1. Deterministic simulation.** A distributed bug may need a crash in the one millisecond
between two disk writes. You could run a real cluster for a year and never see it. So we treat
the cluster as a game with a random number generator. Time, network and disk are fake, and one
number, the *seed*, decides everything. If seed 4217 breaks the database, seed 4217 breaks it
again every time, on every machine. A bug that you can repeat is a bug that you can fix.

**2. Sans-I/O.** To make that work, the core code must not do anything "real". Our Raft code
never opens a socket. It is a function: an event goes in ("this message arrived"), and a list of
effects comes out ("save this, send that"). Somebody else, the *driver*, carries them out. In
tests the driver is the simulator. In production it is `tokio`. The Raft code is the same.

**3. Dependencies point in one direction.** Where should the `Disk` trait live? In the simulator?
Then the real database would depend on its own test tool. In the storage engine? Then the
simulator would depend on the code it is testing. So there is a small crate below both,
`aegis-env`, that contains only the interfaces. This is called *dependency inversion*: both sides
depend on an interface, and not on each other.

**4. Rules that a machine checks.** "Please don't use `HashMap`" in a document will be forgotten.
(`HashMap` iterates in a different order in every process, which would break replay.) So Clippy
rejects it, and a test reads every `Cargo.toml` to check the layering. That test is itself tested
with manifests that are wrong on purpose. A checker that never complains might just be broken.

**5. Never promise what is not on disk.** This one rule explains much of the design. Do not tell
the client "committed" before the fsync. Do not send a Raft vote before saving it. Do not delete
the old log before the new file is safe. `write()` only hands data to the operating system. Only
`fsync()` makes it survive a power cut.

### The hardest tradeoff: how to make transactions serializable

*Serializable* means that the result is as if transactions ran one at a time. There are two good
ways to get it from snapshots:

- **Cahill's SSI**, used by PostgreSQL, looks for dangerous patterns of dependencies between
  transactions. It aborts fewer of them, but has to remember a lot, even about transactions that
  have finished.
- **Read validation**, used by FoundationDB, asks one question at commit: "has anything I read
  changed?" It aborts more often than strictly needed, but it is simple, and each shard can answer
  for its own keys.

We chose read validation. The deciding argument comes from M5: when a transaction spans shards,
"check your own keys" still works, while a dependency graph spread over several machines is much
harder. We accept more retries in return for something we can explain and verify.

### The most surprising bug, found before writing any Rust

The commit protocol in section 8 of the design looked right on paper. To be careful, it was tried
in a small throwaway script that ran random transactions while messages were delayed and
duplicated and coordinators died. Each safety rule was then switched off in turn, to see whether
the script would notice.

One rule could be removed without any failure: "remember finished transactions for a while". So
was it unnecessary? No. The *test* was too gentle. When duplicated messages were allowed to stay
around for longer, the missing rule corrupted data: a late copy of an old message locked a key a
second time, and an old value was written over a newer one.

There are two lessons. A passing test tells you nothing until you know it is able to fail. And
"I can't see why we need this rule" is not evidence that we don't. That is why the design demands
planted bugs and coverage counters in section 9.7. The script itself was not kept. M5 will repeat
the experiment against the real code.

### Words worth knowing

| Word | Meaning |
|---|---|
| WAL | Write-ahead log. Write down what you are about to do before you do it |
| LSM tree | Collect writes in memory, write them out as sorted files, merge the files later |
| Tombstone | A marker that says "this key was deleted" |
| Torn write | A crash in the middle of a write, so that only part of it is on disk |
| Quorum | A majority. Any two majorities share at least one node, which is why Raft works |
| Linearizable | Each operation seems to happen at one instant between its start and its end |
| Idempotent | Doing it twice has the same effect as doing it once |
| Invariant | A statement that must be true at all times, whatever happens |

### Interview questions

Try to answer each one in about two minutes. The sections of `DESIGN.md` that help are in
brackets.

1. What is deterministic simulation testing, and what kinds of bug can it *not* find? [9, 13]
2. After a crash, the last record in the write-ahead log has a bad checksum. When is it right to
   throw it away, when is it dangerous, and how does AegisDB tell the difference? [4.4]
3. Two transactions each read both `x` and `y`. One writes `x`, the other writes `y`. Why can
   snapshot isolation give a wrong result here, and how does read validation prevent it? [5.3]
4. In classic two-phase commit, a coordinator that crashes can block everyone. Why does that not
   happen in AegisDB? What is the exact instant at which a transaction is committed? [8.1, 8.4]
5. Why does AegisDB use a central timestamp oracle instead of the clocks of its machines? What does
   that cost? [7.4, 13]
