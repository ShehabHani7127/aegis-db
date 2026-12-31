# AegisDB design

This document says what AegisDB is, how each part works, and why it is built that way.
It was written in milestone M0, before any database code. When an implementation shows
that something here is wrong, the document changes in the same commit as the code. Sections
3 to 6 and 9 describe what was built in M1 to M4. The other sections are still plans.

Rules that the code must never break have short names, such as `ST-1` or `TP-3`. Tests
refer to them by name, so you can go from a failing test to the reason behind it.

1. [Goals and non-goals](#1-goals-and-non-goals)
2. [The system in one picture](#2-the-system-in-one-picture)
3. [Crates and boundaries](#3-crates-and-boundaries)
4. [Storage engine](#4-storage-engine)
5. [Transactions on one node](#5-transactions-on-one-node)
6. [Raft](#6-raft)
7. [Shards and timestamps](#7-shards-and-timestamps)
8. [Two-phase commit](#8-two-phase-commit)
9. [Deterministic simulation testing](#9-deterministic-simulation-testing)
10. [SQL](#10-sql)
11. [Server, dashboard and benchmarks](#11-server-dashboard-and-benchmarks)
12. [How each milestone is verified](#12-how-each-milestone-is-verified)
13. [Known limitations](#13-known-limitations)
14. [Decision log](#14-decision-log)
15. [References](#15-references)

---

## 1. Goals and non-goals

AegisDB is a distributed key-value database with ACID transactions and a small SQL layer.
It makes three promises:

- **Durability.** Once a client is told "committed", the data survives any crash that
  leaves a majority of each Raft group's disks intact.
- **Strict serializability.** Transactions behave as if they ran one at a time, in an
  order that agrees with real time. If T1 is acknowledged before T2 starts, T2 sees T1.
- **Consistency over availability.** A shard that cannot reach a majority of its replicas
  stops answering. It never answers wrongly.

The main point of the project is to *check* those promises. The whole cluster runs inside
a simulator that injects crashes, partitions and disk faults from a seed. A separate
checker then decides whether what the clients saw was legal.

**What can go wrong, and what we promise about it**

| Fault | Promise |
|---|---|
| A process crashes at any instant | No acknowledged data is lost |
| Messages are lost, delayed, duplicated or reordered | Safe. Progress may slow down |
| The network splits, including one-way splits | Safe. The minority side stops serving |
| A write is torn in half by a crash | Detected by checksum and discarded, because it was never acknowledged |
| `fsync` returns an error | The node stops at once (section 4.7) |
| Stored bytes rot | Detected by checksum, with one exception (section 4.4). The node stops instead of serving bad data |
| Clocks drift or jump | Always safe. No correctness argument here uses a clock |
| A node lies on purpose (Byzantine) | Not covered |
| A disk reports `fsync` success without storing the data | Not covered |

**Non-goals.** These are left out on purpose: adding or removing nodes at run time,
splitting or moving shards, joins and secondary indexes, authentication and encryption,
and compression.

---

## 2. The system in one picture

```mermaid
flowchart TB
    client["Client: SQL shell, dashboard, benchmark"]

    subgraph node["Every node runs all of these layers"]
        direction TB
        sql["SQL parser and executor<br/>aegis-sql"]
        gw["Gateway: transaction coordinator, shard routing<br/>aegis-cluster"]
        subgraph replicas["Shard replicas hosted on this node"]
            direction LR
            r1["Shard 1<br/>Raft + state machine"]
            r2["Shard 4<br/>Raft + state machine"]
            r3["Meta group<br/>timestamp oracle"]
        end
        mvcc["MVCC: versions, locks, validation<br/>aegis-mvcc"]
        lsm["One LSM engine per node: WAL, MemTable, SSTables<br/>aegis-storage"]
    end

    peers["Other nodes"]

    client --> sql --> gw --> replicas --> mvcc --> lsm
    gw <-->|"RPC"| peers
    replicas <-->|"Raft messages"| peers
```

A client may connect to any node. That node becomes the **gateway** for the transaction:
it finds the right shards, buffers the writes, and drives the commit. The gateway holds no
state that matters, so losing it is always safe (section 8).

The default deployment has 5 nodes and 8 data shards. Each shard has 3 replicas, spread as
evenly as possible over the nodes. One extra Raft group, the **meta group**, hands out
timestamps. It has 5 replicas, because every transaction needs it.

---

## 3. Crates and boundaries

### 3.1 Layering

A solid arrow means "production code may depend on". Arrows that follow from others are left
out. Any crate may use `aegis-sim` in its tests.

```mermaid
flowchart BT
    env["aegis-env<br/>interfaces, PRNG"]
    storage["aegis-storage"] --> env
    raft["aegis-raft"] --> env
    sim["aegis-sim<br/>simulator, checkers"] --> env
    mvcc["aegis-mvcc"] --> storage
    sql["aegis-sql"] --> mvcc
    cluster["aegis-cluster"] --> mvcc
    cluster --> raft
    server["aegis-server<br/>tokio, real disk"] --> cluster
    server --> sql

    cluster -. "tests only" .-> sim
    storage -. "tests only" .-> sim
```

`crates/aegis-server/tests/architecture.rs` reads every `Cargo.toml` and fails if:

- a crate depends on something its layer does not allow,
- production code depends on the simulator,
- a core crate (any crate except `aegis-server`) uses an external crate,
- production code switches on `planted-bugs`, the feature that lets tests break safety rules, or
- a crate other than `aegis-server` lifts the determinism bans of section 9.2.

**Why `aegis-env` exists.** The storage engine needs a disk interface in M1. The simulator
must implement it, and so must the real server. If the interface lived in `aegis-sim`, the
production database would depend on its own test harness. If it lived in `aegis-storage`,
the simulator would depend on the code it tests. A small crate below both avoids the
problem. It is the one crate that was not in the original project outline.

### 3.2 The core does no I/O

Core code never opens a socket, starts a thread or looks at a clock. A complete node is a
**`Process`**: a program that is told what happened, and answers with what it wants to send.

```rust
trait Process {
    /// Reacts to an event.
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal>;
    /// When it wants to receive `Event::Wake`. Asked again after every event.
    fn wake_at(&self) -> Option<Time>;
}
enum Event<'a> { Wake, Message { from: NodeId, bytes: &'a [u8] } }
impl Outbox { fn send(&mut self, to: NodeId, bytes: Vec<u8>); }
```

This style is called *sans-I/O*. A small loop around the program, the **driver**, delivers the
messages, keeps the time and wakes the program when it asks for it. There are two drivers: one
in `aegis-sim`, which owns fake time and a fake network, and one in `aegis-server`, built on
`tokio` (section 3.5). The program cannot tell which one it is running on.

Three rules belong to this interface:

- **Messages may leave at any moment**, even if a later step of the same call fails. So whatever
  a message promises has to be durable before the message goes into the outbox (`RA-6`).
- **`Fatal` is final.** After an error, such as a failed fsync, the program is never called
  again. It has to start anew from what is on its disk.
- **A wake-up time that has passed means "as soon as you have nothing else for me"**. A program
  can use this to collect several messages and make them durable with one fsync.

Raft goes one step further. It does not even use the disk, but says what should be stored and in
which order (the shard state machine of M5 will do the same):

```rust
impl Raft {
    fn tick(&mut self, now: Time);
    fn receive(&mut self, now: Time, from: NodeId, message: Message);
    fn propose(&mut self, command: &[u8]) -> Result<Position, Refused>;
    fn read(&mut self, number: u64) -> Result<(), Refused>;
    /// What to do now. Calling it again means that all of this is done, and durable.
    fn take_output(&mut self) -> Option<Output>;
}
struct Output {                       // to be carried out from top to bottom
    write: Write,                     // vote, log entries, snapshot, and whether to sync
    messages: Vec<(NodeId, Message)>, // only after the write is durable (RA-6)
    committed: Vec<Entry>,            // apply these
    reads: Vec<u64>,                  // then these may read
    failed_reads: Vec<u64>,
    wants_snapshot: bool,             // for a follower that is far behind
}
```

A `Replica` in `aegis-cluster` carries this out on the storage engine. The order of the fields is
the safety rule. An earlier sketch had single effects and a separate "this is stored now" event,
which left it to the caller to get the order right.

The usual alternative is to write everything as `async` code on `tokio` and replace the
runtime in tests. That is harder to control: task scheduling, timers and socket behaviour
all become hidden inputs. With sans-I/O there is nothing hidden to replace.

### 3.3 What a program gets from outside

| What | How | In the simulator | In the real server |
|---|---|---|---|
| Time | The `now` of each event | A number, different on each machine | The operating system's monotonic clock |
| Messages | `Event::Message` and `Outbox` | A queue with seeded loss, delay and partitions | TCP over `tokio` |
| Randomness | A `Rng` with a seed | The seed of the run | A seed from the operating system |
| Disk | The `Disk` trait | Files in memory that can tear, lose or corrupt writes | `std::fs`, with `fsync` |

An earlier version of this design had a `Clock` and a `Transport` trait that programs would
call. Passing the time and the messages in and out is simpler. There is no object to share, and
a function that takes `now` as an argument cannot secretly look at the clock again.

The disk is different. A program calls it directly, because the order of writes and fsyncs is
part of its logic:

```rust
/// Durable storage. Nothing survives a crash until `sync` returns Ok.
trait Disk {
    type File: DiskFile;
    fn create(&self, name: &str) -> Result<Self::File>;     // fails if the name is taken
    fn open(&self, name: &str) -> Result<Self::File>;
    fn rename(&self, from: &str, to: &str) -> Result<()>;   // atomic
    fn remove(&self, name: &str) -> Result<()>;
    fn list(&self) -> Result<Vec<String>>;                  // sorted
    fn sync_dir(&self) -> Result<()>;                       // makes create/rename/remove durable
}
trait DiskFile {
    fn append(&mut self, bytes: &[u8]) -> Result<()>;
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()>;
    fn size(&self) -> Result<u64>;
    fn sync(&mut self) -> Result<()>;
}
```

### 3.4 Where `async` is allowed

Code that must react to anything at any time, such as Raft, is written as an event handler.
Code that is a sequence of steps, such as "prepare on every shard, then get a timestamp,
then record the decision", is much clearer as an `async fn`. So the transaction coordinator
and the SQL executor are `async`, generic over a trait for requests with answers, and never
mention `tokio`. Both come in M5 and M6:

```rust
// Sketch, to be decided in M5.
trait Rpc { async fn call(&self, to: NodeId, request: Request) -> Result<Response, RpcError>; }
```

An `async fn` compiles to a state machine that does nothing until it is polled. So a small
`Process` can own it and poll it when an answer arrives. That is deterministic, and the
simulator needs no changes for it.

### 3.5 The real driver

`Node` in `aegis-server` runs a `Process` on a real machine.

- **The program has a thread of its own**, because it waits for its disk. The connections are
  `tokio` tasks on other threads, so an fsync never holds up the network.
- **Messages that are waiting go before a wake-up that is due**, but at most 256 in a row. This is
  what makes several messages share one fsync. A unit test checks both halves of the rule.
- **Queues are bounded, and a full one loses messages.** Programs have to live with lost messages
  anyway. Waiting for one slow receiver would punish all the others.
- **There is one connection per direction.** If it breaks, the sender opens a new one, after a
  pause that grows from 10 ms to 1 s. Whatever is sent during the pause is lost.
- **Stopping a node is like `kill -9`.** The program is not told, so there is no clean way to stop
  that would be tested less than a crash.

A connection starts with a *hello*: the bytes `AEGS`, a version, the number of the cluster, the
sender and the receiver. A node accepts only messages from its own cluster, from a node it knows,
and to itself. Then each message follows its length (`u32`) and a 64-bit checksum. TCP has a
checksum too, but with 16 bits it misses some damage.

---

## 4. Storage engine

### 4.1 Shape

A log-structured merge-tree (LSM) turns random writes into sequential ones. Writes are
collected in memory, then written out as sorted files that are never modified, only merged.

```mermaid
flowchart TB
    w["Write batch"]
    subgraph memory["In memory"]
        direction LR
        mem["MemTable, sorted"] -->|"full at 4 MiB"| imm["Immutable MemTable"]
    end
    subgraph disk["On disk"]
        direction LR
        wal["WAL"]
        l0["Level 0<br/>files may overlap"] -->|"compact"| l1["Level 1: 10 MiB<br/>no overlap"]
        l1 -->|"compact"| l2["Level 2: 100 MiB<br/>no overlap, and so on"]
    end
    w -->|"1. append and fsync"| wal
    w -->|"2. insert"| mem
    imm -->|"3. flush, later"| l0
```

A **point read** looks in the MemTable, then the immutable MemTable, then every level 0
file from newest to oldest, then at most one file in each deeper level. It stops at the
first match. Bloom filters let it skip most files that do not hold the key.

A **scan** merges sorted iterators over all of those sources.

The API is small:

```rust
impl Engine {
    fn write(&self, batch: &WriteBatch, durability: Durability) -> Result<()>;  // atomic
    fn read_view(&self) -> Result<ReadView>;        // the database as it is now, frozen
    fn run_background_step(&self) -> Result<bool>;  // one flush, compaction or clean-up
}
impl ReadView {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<Scan>;
    fn scan_prefix(&self, start: &[u8], end: &[u8]) -> Result<Scan>;  // uses the Bloom filters
}
```

`Durability::Synced` waits for an fsync. `Durability::Buffered` does not, so a crash may lose
the write, but only together with everything after it (`ST-3`).

`run_background_step` replaces a background thread. The engine says what work exists and
the driver decides when it runs. The simulator can therefore crash the machine in the
middle of a compaction, at a point chosen by the seed. If nobody calls it, writes do the work
themselves once it cannot wait any longer.

A **read view** keeps the MemTables and files it reads from alive. Compaction can replace
those files in the meantime, and they are deleted only when the last view is gone.

### 4.2 Sequence numbers

Every operation gets the next number from a 64-bit counter. Inside the engine a key is
really the triple `(key, sequence, kind)`, sorted by key ascending and then by sequence
*descending*, so the newest entry for a key comes first. `kind` is 1 for a put and 2 for a
delete. A delete is stored as a marker, a **tombstone**, because older values for the key
may still sit in files deeper down.

The MemTable keeps every version of a key, because a read view may be older than the newest
write. An SSTable holds only the newest version it was given, so each key appears in it once.

### 4.3 WAL segment format

The WAL is a series of files named `<segment id>.wal`. A new segment starts whenever the
MemTable is rotated. All integers are little-endian. `CRC` means CRC-32C, the variant of
CRC32 that uses the Castagnoli polynomial. Modern CPUs have instructions for it.

**Segment header, 36 bytes**

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 8 | `magic` | ASCII `AEGISWAL` |
| 8 | 4 | `version` | 1 |
| 12 | 4 | `salt` | Random for each segment, mixed into every record's checksum |
| 16 | 8 | `segment_id` | Must match the file name |
| 24 | 8 | `first_seq` | Sequence number the first record must have |
| 32 | 4 | `crc` | CRC of bytes 0 to 31 |

**Record: 24-byte header, then the payload**

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 4 | `crc` | CRC of the salt followed by every byte of the record after this field |
| 4 | 4 | `len` | Payload length |
| 8 | 8 | `seq` | Sequence number of the first operation in the batch |
| 16 | 8 | `durable_seq` | Highest sequence number known to be fsynced when this record was written |
| 24 | `len` | `payload` | One write batch |

**Payload.** `count: u32`, then `count` operations. Each operation is `kind: u8`,
`key_len: u32`, the key and, for a put only, `value_len: u32` and the value.

One batch is one record, so one checksum covers it all. After a crash a batch is either
completely there or not there at all.

**Worked example.** Segment 1 with salt `0x5A17C0DE`, holding one batch that puts `k1` = `v1`
and deletes `k0`. M1 will use these exact bytes as a test.

```text
header   41 45 47 49 53 57 41 4c   magic "AEGISWAL"
         01 00 00 00               version 1
         de c0 17 5a               salt
         01 00 00 00 00 00 00 00   segment_id 1
         01 00 00 00 00 00 00 00   first_seq 1
         6a 7c 7c cd               crc
record   c0 6b 2e cb               crc
         18 00 00 00               len 24
         01 00 00 00 00 00 00 00   seq 1
         00 00 00 00 00 00 00 00   durable_seq 0
         02 00 00 00               2 operations
         01  02 00 00 00  6b 31    put, key "k1"
             02 00 00 00  76 31    value "v1"
         02  02 00 00 00  6b 30    delete, key "k0"
```

### 4.4 Recovery: torn tail or corruption?

A crash can leave a damaged record at the end of the WAL. That is normal: the write was in
progress, nobody was told it succeeded, and it can be thrown away. But a damaged record can
also mean that the disk corrupted data we *did* acknowledge. Throwing that away would lose
it silently. Many log formats cannot tell the two cases apart.

`durable_seq` is how AegisDB tells them apart. Every record states how far the log was
already durable when it was written. Suppose recovery expects sequence `e` next and finds a
damaged record there. It then searches the rest of the segment for valid records:

- If a later record says `durable_seq >= e`, the damaged record had been fsynced. This is
  corruption. Recovery stops with an error and changes nothing.
- If none does, there is no evidence that the record was ever durable. It is treated as a
  torn tail, and the log ends there, even if valid records follow. They were written after
  the lost one, so keeping them would leave a hole.

The salt makes the search safe. Without it, a user could store a value that looks exactly
like a WAL record, and the search might believe it.

A crash can also hit while a new segment is being created. So a segment accepts records only
after its header and its directory entry have been fsynced. If the last segment has a damaged
header and nothing after it, the crash came during creation and the segment is empty. If there
is data after a damaged header, that is corruption.

The last record of a segment has no successor in the same file. Here the next segment helps.
Because of `ST-4`, a segment normally starts exactly where the one before it ended. So if a
segment ends early and the next one does not start at that very point, the missing records were
fsynced, and this is corruption too. Only after an earlier recovery does the next segment
start right after a torn tail, and then that is correct.

The full recovery procedure:

1. Read the manifest (section 4.6) and open the SSTables it names. It also names the oldest
   WAL segment still needed.
2. Check that no segment from there on is missing, and replay them in order into a MemTable.
   Each segment must continue at the sequence number that the log has reached so far.
3. Write the valid part of the last segment and the manifest again, each to a new file that
   replaces the old one (see below).
4. Delete SSTables that the manifest does not mention. A crash left them behind.
5. Flush the MemTable to a level 0 file and create a fresh segment. Never append to a recovered
   segment: valid records after the torn point could come back to life in the next recovery.
6. Install a manifest that names the new file and the new segment. Delete the old segments.

Steps 1 and 2 only read, so a corrupted database is left exactly as it was found. A crash
during recovery is harmless: until step 6 installs the manifest, the old one is still valid, and
the next attempt starts over.

**What can be read is not always durable (`ST-8`).** Step 3 is there because a program can also be
killed while the machine keeps running. The next program then finds everything the first one
wrote, because it is still in the operating system's page cache. Some of it may never have been
fsynced, and nothing says so. Calling `fsync` now would not be safe either: if an earlier `fsync`
had failed, Linux considers the lost pages clean and does not write them again. Only a new copy is
certain to reach the disk.

Without step 3, a kill followed by a power failure during recovery could leave a new segment that
continues a log whose end was lost, and the database refused to open. A lost rename of the manifest
was as bad: step 4 deleted SSTables that the older manifest, which was the durable one, still
needed. M1 had both bugs. They were found in M3, when the simulated disk learned what a killed
program leaves behind. Older segments and SSTables need no copy, because they were fsynced before
anything referred to them (`ST-4`, `ST-5`).

**What this cannot detect.** If the very last fsynced batch rots and nothing was written
after it, it looks exactly like a torn write. No local log can tell the difference
(Alagappan et al., 2018). Section 13 lists this as a limitation.

### 4.5 SSTable format

An SSTable (sorted string table) is written once and never changed.

```text
+--------------+-----+--------------+--------------+-------------+----------------+
| data block 0 | ... | data block n | filter block | index block | footer, 64 B   |
+--------------+-----+--------------+--------------+-------------+----------------+
```

Every block is followed by its 4-byte CRC, which is checked on every read from disk.

- **Data block**, about 4 KiB. Sorted entries, then an array with the `u32` offset of each
  entry, then the `u32` entry count. The offset array allows binary search in the block. An
  entry is `seq: u64`, followed by the operation in the same form as in the WAL.
- **Index block**, with the same offset array at the end. It has one entry per data block: the
  block's `offset: u64`, its `len: u32` without the CRC, `key_len: u32` and its last key. A
  binary search here finds the only block that can contain a key.
- **Filter block**. A Bloom filter over the keys: `probes: u32`, then the bit array.

**Footer, 64 bytes**

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 + 4 | `filter_offset`, `filter_len` |
| 12 | 8 + 4 | `index_offset`, `index_len` |
| 24 | 8 | `entry_count` |
| 32 | 8 + 8 | `min_seq`, `max_seq` |
| 48 | 4 | `version` |
| 52 | 4 | `crc` of bytes 0 to 51 |
| 56 | 8 | `magic`, ASCII `AEGISSST` |

**Bloom filter.** With 10 bits per key and 7 probes, theory gives a false positive rate of
`(1 - e^(-7/10))^7`, about 0.82%. The unit test in `bloom.rs` measures 0.81%. The probes come
from one 64-bit hash, split into two halves `a` and `b`: probe `i` is bit
`(a + i * (b | 1)) mod bit_count`.

**The filter has to match how MVCC reads.** MVCC stores `key + timestamp` as the engine key
and asks for "the newest version at or before time T". A filter over the full engine key is
useless for that, because the reader does not know the exact timestamp. So the engine takes
a *prefix function* at start-up and builds the filter over prefixes. MVCC passes one that
cuts off the timestamp. This is easy to miss, and expensive to fix once files exist. The
manifest records which function was used, and a database cannot be opened with another one.

### 4.6 Manifest

The manifest lists the live SSTables of each level (id, size, smallest and largest key) and
the oldest WAL segment still needed. It is the single source of truth about which files
exist. It is rewritten in full on every change: write `MANIFEST.tmp`, fsync it, rename it to
`MANIFEST`, fsync the directory. A rename is atomic, so a crash leaves either the old list
or the new one.

| Size | Field |
|---:|---|
| 8 | `magic`, ASCII `AEGISMAN` |
| 4 | `version` |
| 4 | `filter_id`, which prefix function the Bloom filters use |
| 8 | `next_table_id` |
| 8 | `first_segment`, the oldest WAL segment still needed |
| 8 | `next_seq`, the first sequence number that is not in an SSTable |
| 4 | Number of levels. For each level: `table_count: u32`, then its tables |
| 4 | `crc` of everything before it |

Each table is `id`, `size`, `entry_count`, `min_seq` and `max_seq` as `u64`, then the smallest
and the largest key, each with a `u32` length in front.

A flush therefore happens in this order, and the order is what makes it safe:

1. Write the SSTable, fsync it, fsync the directory.
2. Install a manifest that includes the new SSTable and no longer needs the old WAL segment.
3. Delete the old WAL segment.

A database is new if the directory has no manifest. No write is accepted before the first
manifest exists, so if there is data but no manifest, it was lost, and opening fails.

### 4.7 A failed fsync is fatal

If `fsync` returns an error, the node stops. It does not retry. On Linux a failed `fsync` can
mark the unsaved pages as clean, so that a second call succeeds although the data never
reached the disk. This is what PostgreSQL ran into in 2018. The only trustworthy move is to
crash and recover from what is actually on disk.

### 4.8 Leveled compaction

Level 0 is compacted once it has 4 files, and level `n` once it exceeds its size limit. The
engine picks one file (all of them, for level 0), merges it with the overlapping files in
the next level, and writes new files there. Within a level it picks files round-robin by key
range, so that every range gets its turn.

If compaction falls behind, writes have to wait for it: when level 0 has 12 files, or when a
deeper level is more than twice as large as it should be. The second condition was missing in M1.
Without it, a database whose driver never ran a background step pushed everything into level 1,
which grew without limit and was rewritten as a whole each time.

A compaction may drop an entry only if:

- the compaction has seen a newer entry for the same key, or
- the entry is a tombstone, and no deeper level can contain the key, or
- the **compaction filter** says so. This is a hook for the layer above, which uses it to collect
  old versions (section 5.6). A filtered entry is treated like a tombstone from then on, so the
  second rule still decides when it may really disappear.

Many engines also have to ask whether an open snapshot still needs the old entry. Here a read
view holds on to the old *files*, so compaction can ignore views completely. The price is that a
view kept open for a long time also keeps disk space.

Forgetting the condition about deeper levels is the classic LSM bug: the tombstone disappears while an old
value survives further down, and deleted data comes back.

### 4.9 Storage invariants

| Name | Rule |
|---|---|
| `ST-1` | A batch acknowledged as durable is present after every later crash, however often the program or the machine stops |
| `ST-2` | A batch is atomic: after a crash all of it is visible or none of it |
| `ST-3` | What survives is a prefix. If batch `n` survived, so did every batch before it |
| `ST-4` | A WAL segment is fully fsynced before the next segment accepts a record |
| `ST-5` | Files are deleted only after a durable manifest stops mentioning them |
| `ST-6` | Compaction never changes the result of a read, except for entries that the filter removed |
| `ST-7` | Corrupted bytes are reported as an error, never returned as data |
| `ST-8` | Recovery relies on what it has read only after making it durable itself |

`ST-3` matters beyond this section. The Raft layer writes applied data *without* an fsync, and
`ST-3` is what makes that safe (section 6.4).

---

## 5. Transactions on one node

### 5.1 Versions

MVCC (multi-version concurrency control) never overwrites a value. Each commit writes a new
version tagged with its commit timestamp. The engine key is:

```text
01  ++  shard (u32, big-endian)  ++  escape(user_key)  ++  big_endian(u64::MAX - timestamp)
```

- `01` marks a version, and the shard is always 0 until M5. Section 7.2 lists the other kinds.
- The timestamp is inverted so that newer versions sort first.
- `escape` replaces each `00` byte with `00 FF` and ends the key with `00 01`. Without this,
  the timestamp bytes of key `a` could sort among the versions of key `ab`.

The stored value is `01` followed by the user's value, or a single `00` for a delete marker.

To read a key at timestamp `T`, the engine looks for the first engine key at or after the one for
`T`. Every level may hold versions of the same key, so all of them have to be asked, but the
Bloom filters skip most tables. They are built from the engine key *without* the timestamp.

Every commit also stores its own timestamp under a fixed name, in the same batch. After a restart
the counter goes on from there, so no two commits ever get the same timestamp.

### 5.2 Life of a transaction

1. **Begin.** Take a unique timestamp from the oracle. It is both the transaction's id and
   its snapshot, `start_ts`.
2. **Read.** Return the transaction's own buffered write if there is one, otherwise the
   newest version at or before `start_ts`. Remember what was read, including the *ranges*
   that were scanned.
3. **Write.** Keep the write in memory. Nobody else can see it, so dirty reads are
   impossible.
4. **Commit.** Validate, take a `commit_ts`, and write all versions as one engine batch.
5. **Abort.** Forget the buffer. Nothing reached the disk.

### 5.3 Validation

| Isolation level | At commit, abort if |
|---|---|
| Snapshot isolation | a key that I **wrote** has a version newer than `start_ts` |
| Serializable, the default | a key or range that I **read** has a version newer than `start_ts` |

Snapshot isolation allows **write skew**. Two doctors are on call, and at least one must
stay. Each checks that the other is on call, and each signs off. They wrote *different*
rows, so there is no write conflict, and now nobody is on call. Read validation catches
this: whichever doctor commits second has read a row that has since changed.

Two details keep the number of needless aborts down. Reading a key that the transaction itself has
written is not a read in this sense. And a scan that stops after `limit` keys depends only on the
range up to the last key it returned.

Recording ranges, not only keys, is what prevents **phantoms**. If I scanned "all accounts
of Alice" and someone adds one, the new key was not in my list of keys, but it is inside my
range.

| Anomaly | Prevented by |
|---|---|
| Dirty read | Writes stay private until commit |
| Non-repeatable read | All reads use the same `start_ts` |
| Lost update | Validation, at both levels |
| Write skew | Read validation (serializable only) |
| Phantom | Range validation (serializable only) |

**Why this is serializable.** If validation passes, nothing the transaction read changed
between `start_ts` and `commit_ts`. Doing all of its reads at `commit_ts` would have given
the same results. So the transaction behaves as if it ran entirely at the instant
`commit_ts`, and ordering transactions by `commit_ts` gives a serial order. Read-only
transactions behave as if they ran at `start_ts` and need no validation.

### 5.4 Is this really "SSI"?

It is serializable isolation built on snapshots, but it is not the algorithm that the name
usually refers to. Cahill's SSI, which PostgreSQL uses, tracks read-write dependencies and
aborts only when they form a dangerous pattern. AegisDB validates the read set at commit, as
FoundationDB does. Yabandeh and Gómez Ferro (2012) analyse this approach.

| | Read validation (AegisDB) | Cahill SSI (PostgreSQL) |
|---|---|---|
| Unnecessary aborts | More: any changed read aborts | Fewer |
| State to keep | None after commit | Read locks that outlive the transaction |
| Across shards | Each shard checks its own keys | Dependencies would have to be tracked across shards |

The last row decides it. The same check has to work inside two-phase commit in M5.

### 5.5 Prepare, commit, abort

`LockTable` in `aegis-mvcc` splits a commit into separate steps, because M5 needs them apart:

- `prepare(txn)` validates, then locks: a **write lock** on each key written and a **read
  lock** on each key or range read. It answers yes or no and never waits for another
  transaction's lock, so deadlock is impossible.
- `commit(txn, commit_ts)` turns the buffered writes into versions and releases the locks.
- `abort(txn)` releases the locks.

A write lock conflicts with any lock on the same key. Read locks do not conflict with each
other.

Validation asks the engine whether a newer version exists. Nothing has to be remembered about
transactions that have finished, and after a crash the answer is the same as before. The price is
that a range is read a second time at commit.

**On a single node**, commit runs all the steps under one mutex. Begin takes its timestamp under
the same mutex, so it can never see a commit half done. Reads do not need the mutex at all.

**When the steps overlap**, as they will in M5, three more rules are needed. A reader has to wait
for a write lock of a transaction that began before it, reads have to be locked as well as
writes, and `commit_ts` must be chosen after `prepare`. Section 8.3 explains why.
`tests/prepared.rs` runs overlapping commits, and shows that leaving out any one of these rules
gives wrong results.

### 5.6 Garbage collection

Old versions pile up, so each store keeps a **watermark**, a timestamp that only moves
forward. No transaction with `start_ts` at or below it may read or prepare any more. For each
key, compaction may then drop every version older than the newest one at or below the
watermark. On a single node, the watermark is always just below the oldest open transaction. In a
cluster it will follow the time instead, and it gets a second job in section 8.5.

**Delete markers need care.** If the newest version at or below the watermark is a delete marker,
it can go as well, because "deleted" and "never existed" look the same. But only if no older
version is left anywhere, or that one would come back to life. It is tempting to apply the rule
for tombstones and look only in *deeper* levels. That is wrong here. The versions of a key are
different engine keys, so compaction may put them into neighbouring tables of the same level, and
then move only the table with the marker further down. The older version is now *above* it.

So the filter answers "drop it, unless the database may contain a key in this range", and the
engine checks every table outside the compaction, on all levels, and the MemTables too.

This relies on `TX-3`: nobody writes an older version after a newer one. A shard that installs a
snapshot in M5 breaks that rule, and will have to keep garbage collection away until it is done.

### 5.7 Transaction invariants

| Name | Rule |
|---|---|
| `TX-1` | A transaction sees its own writes, plus exactly the commits with `commit_ts <= start_ts` |
| `TX-2` | Committed transactions are serializable in `commit_ts` order |
| `TX-3` | The versions of a key are written in increasing `commit_ts` order |
| `TX-4` | An aborted transaction leaves no visible trace |
| `TX-5` | Garbage collection never changes the result of a read above the watermark |

---

## 6. Raft

Raft keeps identical copies of a log on several nodes. If every node applies the same log to
the same starting state with deterministic code, every node ends up in the same state. The
implementation follows the Raft paper, plus four additions from Ongaro's thesis: pre-vote,
check-quorum, a no-op entry at the start of each term, and ReadIndex. `aegis-raft` contains the
algorithm, and `Replica` in `aegis-cluster` connects it to the storage engine.

### 6.1 Roles

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> PreCandidate: election timeout
    PreCandidate --> Candidate: a majority would vote for me
    PreCandidate --> Follower: a leader is alive, or a higher term is seen
    Candidate --> Leader: votes from a majority
    Candidate --> PreCandidate: election timeout, votes were split
    Candidate --> Follower: higher term, or a leader for this term
    Leader --> Follower: higher term, or lost contact with the majority
```

**Pre-vote** asks "would you vote for me?" before raising the term. Without it, a node that
was cut off keeps raising its term, and disrupts a healthy leader when it reconnects.
A node also says no if it has heard from a leader recently.

**Check-quorum** makes a leader step down when it has not heard from a majority for a while
(`leader_timeout`). Then its clients look for another one. This only helps with progress. An old
leader that stays is harmless, because it can neither commit nor read.

### 6.2 State

| State | Stored where | Purpose |
|---|---|---|
| `current_term`, `voted_for` | Disk, before any message that depends on it | At most one vote per term, even across a crash |
| `log[]` | Disk | The replicated commands |
| `snapshot_index`, `snapshot_term` | Disk | What the discarded start of the log contained |
| `commit_index` | Memory, relearned after a restart | The highest entry known to be on a majority |
| `applied_index` | Disk, in the same batch as the applied data | Where to resume applying |
| `next_index[]`, `match_index[]` | Leader's memory | Replication progress of each follower |

The part of the log that was not discarded yet is also in memory, for fast access.

### 6.3 Safety invariants

The simulator can see all nodes at once, so it checks `RA-1` to `RA-9` after **every event**,
not only at the end of a run. `RA-10` is about what clients see, so the linearizability
checker covers it.

| Name | Rule |
|---|---|
| `RA-1` | Election safety: at most one leader per term |
| `RA-2` | Leader append-only: a leader never changes or removes entries of its own log |
| `RA-3` | Log matching: if two logs agree on the term at an index, they are identical up to it |
| `RA-4` | Leader completeness: a committed entry is in the log of every later leader |
| `RA-5` | State machine safety: no two nodes apply different entries at the same index |
| `RA-6` | Persist before promise: see below |
| `RA-7` | `current_term` never decreases, and a node votes at most once per term |
| `RA-8` | A leader counts replicas only for entries of its own term. Older ones commit along with them |
| `RA-9` | `applied_index <= commit_index <= last_index`. The first two never move backwards while a node is up. `last_index` can, when a follower drops uncommitted entries |
| `RA-10` | Reads are linearizable, through ReadIndex |

**`RA-6` in detail.** A message can be a promise, and a crash must not break a promise.

| Before sending | This must be fsynced |
|---|---|
| A vote for someone | `current_term` and `voted_for` |
| A request for votes | `current_term` and the vote for myself |
| "I have these entries" | Those entries |
| Counting myself towards the majority, as leader | My own copy of the entry |

**`RA-8` in detail.** This is the trap in figure 8 of the Raft paper. An entry from an older
term can sit on a majority and still be overwritten by a later leader. It becomes safe only
once an entry from the *current* term, placed after it, is on a majority. The no-op entry at
the start of each term makes that happen quickly.

### 6.4 The log lives in the same engine

All replicas on a node share one LSM engine, each under its own key prefix (section 7.2). As
a result:

- One fsync can make log entries of several shards durable at once.
- Applied data and `applied_index` go into one atomic batch, so an entry is never applied
  twice or skipped after a crash.
- That batch needs no fsync of its own. If a crash loses it, the log entries are still there
  and are applied again. Deleting old log entries is safe for the same reason: the deletion
  comes later in the WAL than the applied data, so by `ST-3` it cannot survive without it.

The price is that data is written to the WAL twice, once as a log entry and once when it is
applied. Section 13 lists this as a known cost.

### 6.5 Snapshots

When a replica's log grows past a limit, it discards entries from the start until half of the limit
is left, but only entries that it has applied. The state is already in the engine, so no separate
file is needed. The position of the last discarded entry is the new *base* of the log.

A follower that needs older entries gets the whole state instead. The leader reads it from one
frozen read view and sends it in parts, each after the answer to the one before. The follower
collects the parts in memory and installs them as one atomic batch, together with the new base and
`applied_index`. If its own log contains the position of the snapshot, it keeps what comes after,
because it may have promised to have it. If not, it discards its whole log. A shard therefore has
to fit in memory while it is being transferred.

If entries cannot be committed, they cannot be discarded either. A leader whose log has grown to
four times the limit accepts no more commands (`Refused::Busy`).

### 6.6 Linearizable reads

A leader cannot simply answer from its own state. It may have been replaced without knowing
it. With **ReadIndex**, it notes its `commit_index`, confirms with a round of heartbeats that a
majority still follows it, waits until it has applied that far, and then reads. It may do so
only after committing an entry in its own term, because until then its `commit_index` may be
out of date.

Leader leases would save that round trip, but they depend on clocks behaving. AegisDB
promises to be safe no matter what clocks do, so it does not use them.

**Rounds.** Many reads can share a round. The leader numbers its rounds of heartbeats, and every
answer repeats the number. A read that arrives now waits for a round that starts later. There is
one trap: a new leader starts to count at 1 again, so an answer from an earlier term must not repeat
a number. Such answers use a message of their own (`Outdated`) that contains nothing but the new
term. The test `a_round_of_an_earlier_term_confirms_nothing` shows what would go wrong.

### 6.7 Bringing followers up to date

A new leader does not know where the logs of its followers begin to differ. For each one it is in
one of three modes:

| Mode | When | What it sends |
|---|---|---|
| Probe | The two logs may differ | One message at a time |
| Stream | They are known to be the same so far | New entries, without waiting for answers |
| Snapshot | The follower needs entries that are gone | Parts of the state |

If a follower refuses, its answer contains a hint: its last entry that is not after the place where
the leader tried. The leader looks for its own last entry that is not after the hint, and tries
there. So each message skips a whole term, not just one entry. By log matching (`RA-3`), the leader
never goes back further than necessary.

### 6.8 What a client learns

A command that was proposed ends in one of three ways: **done**, with the answer of the state
machine, **failed**, if another entry was committed in its place, or **unknown**, for example if the
leader was replaced. A client that gets no answer has to ask again, and then a command can be in
the log twice.

So the state machine has to recognise repeated commands. Each client numbers its commands, and the
state contains the last number and the last answer for each client. Because this is part of the
replicated state, it survives a change of the leader. The test store in
`crates/aegis-cluster/tests/kv` does this. In M5, transaction ids will do the same job.

---

## 7. Shards and timestamps

### 7.1 Routing

`shard = hash(key) % shard_count`, with a hash function that is written down and never
changes. The shard count is fixed when the cluster is created.

The alternative is to split the keyspace into ranges, as CockroachDB does. Ranges make scans
cheap, but they work well only if hot ranges are split and moved automatically, and that is a
project of its own. Fixed ranges would leave most shards empty and one overloaded. With
hashing, the load spreads evenly without any extra machinery.

The price is that a range scan must ask *every* shard and merge the sorted results. Routing
sits behind one type, `ShardMap`, so range partitioning could replace it later.

### 7.2 Key layout inside one node's engine

The first byte of an engine key says what it is. The next four are the shard id, big-endian.

| Prefix | Rest of the key | Value |
|---|---|---|
| `00` format | nothing, not even a shard id | The version of this layout |
| `01` data | escaped user key, inverted `commit_ts` | A committed version, or a delete marker |
| `02` lock | escaped user key | Write lock: transaction id and the new value |
| `03` participant | transaction id | Prepared (with its read set and coordinator shard) or Finished |
| `04` decision | transaction id | Pending, Committed at `commit_ts`, or Aborted, plus the list of participants |
| `05` raft log | log index | Term and command |
| `06` raft meta | field name | Term, vote, `applied_index`, snapshot point, watermark |

Read locks are kept in memory for fast lookup and rebuilt from the `03` records at start-up.

### 7.3 Commands

These are the only commands in a data shard's log. Every replica runs the same check in the
same order, so all replicas reach the same answer. The vote is computed when the entry is
*applied*, not when it is proposed.

| Command | Effect |
|---|---|
| `Prepare` | Validate and lock (section 5.5), then record the vote |
| `Decide` | On the coordinator shard only: record commit or abort, unless already decided |
| `Resolve` | Apply a decision: write the versions or discard them, then release the locks |
| `AdvanceWatermark` | Raise the garbage collection watermark |

### 7.4 The timestamp oracle

All timestamps come from one counter, replicated by the meta group. Its only command is
`AllocTimestamps(n)`. Requests that arrive while one allocation is being replicated are
answered together by the next one, so many transactions share one round of consensus.

The property the design relies on is this: **if one allocation finishes before another
begins, the first gets the smaller timestamp.** Consensus gives us that without any clock.

Google's Spanner uses GPS and atomic clocks for this job, and CockroachDB uses hybrid clocks plus
extra checks. A central counter is simpler and always safe, but it costs a round trip per
timestamp and will eventually limit throughput. M6 will measure where that limit is.

---

## 8. Two-phase commit

### 8.1 The problem, and the usual flaw

A transaction that moves money from shard A to shard B must happen on both or on neither.
Two-phase commit (2PC) first asks every shard "can you commit?", and tells them to commit only
if all say yes. The well-known flaw is the coordinator. If it crashes after the votes, the
shards hold locks and do not know the outcome.

AegisDB removes that flaw by **keeping the decision in a Raft group, not in the coordinator's
memory**. One of the participating shards, the shard of the first key written, is the
*coordinator shard*. The transaction is committed at the instant its log applies
`Decide(commit)`. The gateway only drives the steps. If it dies, any other node can finish the
job.

### 8.2 The normal case

```mermaid
sequenceDiagram
    autonumber
    participant G as Gateway
    participant T as Timestamp oracle
    participant A as Shard A (coordinator shard)
    participant B as Shard B
    Note over G: start_ts was taken at BEGIN, writes are buffered
    par Phase 1
        G->>A: Prepare(reads, writes, participants)
        A-->>G: yes, replicated and locked
    and
        G->>B: Prepare(reads, writes)
        B-->>G: yes, replicated and locked
    end
    G->>T: AllocTimestamps
    T-->>G: commit_ts
    G->>A: Decide(commit, commit_ts)
    Note over A: Commit point: this entry is applied
    A-->>G: decided
    Note over G: The client is told "committed"
    par Phase 2, in the background
        G->>A: Resolve(commit, commit_ts)
    and
        G->>B: Resolve(commit, commit_ts)
    end
```

If any shard votes no, the gateway sends `Decide(abort)`, and `Resolve` releases the locks.

A transaction that writes nothing skips all of this. Its reads at `start_ts` are already
consistent.

**Cost.** A commit waits for three rounds of consensus, one after another: prepare, timestamp
and decide. A transaction on a single shard follows the same path. It is tempting to give that
case a one-round shortcut, but the obvious version is wrong. If `commit_ts` is chosen before
the locks are in place, a reader with a later timestamp can miss the write. The shortcut stays
out until the slow version has been proven under chaos testing.

### 8.3 Why the result is strictly serializable

Three facts work together:

1. **Locks are taken before `commit_ts` is chosen.** So a transaction that prepares after
   another one has released its locks always gets a larger `commit_ts`.
2. **Read locks are held too, not only write locks.** Suppose T1 read `x`, and T2 wants to
   write `x`. If T2 could prepare while T1 is still undecided, T2 might receive the *smaller*
   `commit_ts`. T1 would then be ordered after a write that it never saw. The read lock makes
   T2 abort instead.
3. **A reader never skips a lock that could matter.** If it finds a write lock held by a
   transaction with a smaller `start_ts`, that transaction may already have committed below
   the reader's snapshot. The reader has to find out (section 8.4) before it answers. Locks
   of transactions with a larger `start_ts` can be ignored, because `commit_ts` is always
   larger than `start_ts`.

Real-time order follows from the oracle: a transaction that starts after another was
acknowledged gets a larger timestamp.

### 8.4 Recovery

```mermaid
stateDiagram-v2
    [*] --> Pending: Prepare is applied on the coordinator shard
    [*] --> Aborted: Decide(abort) arrives before Prepare
    Pending --> Committed: first Decide says commit
    Pending --> Aborted: first Decide says abort
    Committed --> [*]: every participant is Finished and the watermark has passed
    Aborted --> [*]: the watermark has passed
```

Anyone who runs into an old lock, a reader or a shard leader with a timer, asks the
coordinator shard for the decision:

| Answer | What to do |
|---|---|
| Committed or Aborted | Send `Resolve` with that outcome |
| Pending or unknown, and the lock is recent | Wait and ask again |
| Pending or unknown, and the lock is old | Propose `Decide(abort)`, then follow whatever was decided |
| Unknown, and the transaction is below the watermark | Resolve as aborted. A Committed record is kept until every participant has confirmed, so it would still be there |

The last row is valid only for a shard that still holds a lock. A gateway or client that asks
this late gets the answer "unknown", because the transaction may well have committed and been
cleaned up since.

**The first `Decide` in the log wins.** If a slow gateway proposes commit while a recovering
node proposes abort, Raft puts one of them first and the other has no effect. Both then learn
the same answer. "Old" is judged by a local clock. A wrong clock can abort a healthy
transaction, but it can never cause a wrong result.

| Crash of the gateway | State left behind | Outcome |
|---|---|---|
| Before any `Prepare` | Nothing | Never happened |
| After some or all `Prepare`s | Locks, decision Pending | Recovery aborts it |
| After `Decide(commit)`, before replying | Decision Committed | Recovery completes it. The client saw no answer |
| During phase 2 | Some shards resolved | Recovery resolves the rest |

A shard leader can also crash at any of these points. The new leader has the same log, so the
state is the same. Every command is idempotent, so the gateway just sends it again.

In the third row the client does not know whether its transaction committed. No database can
avoid this. The client can ask for the outcome by transaction id, and the checker in section
9.6 treats such an operation as "may or may not have happened".

### 8.5 Late duplicates, and when it is safe to forget

The network can deliver a copy of an old message long afterwards. Suppose a transaction was
aborted by recovery and all trace of it was deleted. Then late copies of its `Prepare` and its
`Decide(commit)` reach the coordinator shard. The shard would treat it as a new transaction and
commit it, there only. Half of an aborted transaction would appear.

Remembering every transaction forever would prevent this, but needs unlimited space. The
watermark from section 5.6 solves it:

- After `Resolve`, a participant keeps a small Finished record. A `Prepare` for a transaction
  that is already Finished or decided changes nothing.
- A shard rejects any `Prepare` whose `start_ts` is at or below its watermark.
- A shard deletes its record of a transaction only when the watermark has passed that
  transaction's `start_ts`. On the coordinator shard, a Committed record also has to wait
  until every participant has confirmed.
- `Decide(commit)` works only on an existing Pending record.

So a shard either remembers a transaction or refuses to hear about it again. All of these rules
are needed. The Finished record looks redundant, but without it a late `Prepare` can lock keys
a second time, and the `Resolve` that follows writes an old version on top of newer ones. M5
plants each of these bugs on purpose and must catch it.

The shard leader proposes a new watermark now and then, using an oracle timestamp that it saved
a minute or so earlier. Its clock decides only *when* that happens.

### 8.6 Invariants

| Name | Rule |
|---|---|
| `TP-1` | A decision is written once and never changes |
| `TP-2` | Commit is decided only if every participant voted yes |
| `TP-3` | `commit_ts` is allocated after the last yes vote was applied |
| `TP-4` | A participant that voted yes keeps its locks until it learns the decision |
| `TP-5` | A shard prepares a given transaction at most once, however often it is asked |
| `TP-6` | Every command can be delivered twice with the same effect as once |
| `TP-7` | Timeouts affect progress, never correctness |

---

## 9. Deterministic simulation testing

### 9.1 Architecture

```mermaid
flowchart TB
    seed["Seed: one u64"] --> prng["PRNG, split into independent streams"]

    subgraph sim["One thread, no real I/O"]
        prng --> queue["Event queue<br/>ordered by simulated time, then insertion order"]
        queue -->|"next event"| nodes["All nodes: the real Raft, MVCC, LSM and 2PC code"]
        nodes -->|"effects"| world["Simulated world<br/>clock, network, disks"]
        world -->|"future events"| queue
        nemesis["Nemesis: crashes, partitions,<br/>torn writes, fsync errors"] --> world
        prng --> nemesis
        clients["Simulated clients"] <--> nodes
    end

    nodes --> inv["Invariant checks<br/>after every event"]
    clients --> hist["History of calls and results"]
    hist --> lin["Linearizability checker"]
    sim --> trace["Trace: every event, as bytes"]
```

The loop takes the earliest event, moves the clock to its time, runs it, and queues whatever
it causes. Nothing ever waits. An hour of simulated time in which little happens passes in an
instant, so rare timing bugs can be hunted at high speed.

`Simulation` in `aegis-sim` is this loop. It runs *servers*, which have a disk and can crash, and
*clients*, which never crash, so they can remember what they were told. Both are ordinary
programs (section 3.2) and share the same bad network. A test can look at all of them after every
event. When a program returns an error although nothing was done to its disk, the run fails.

M3 tests the simulator with a small replicated store, because Raft does not exist yet
(`crates/aegis-sim/tests/register`). It is the quorum register of Attiya, Bar-Noy and Dolev, which
is linearizable without any consensus, but can only read and write. From M4 on, the same simulator
runs Raft with the real storage engine (`crates/aegis-cluster/tests/chaos.rs`).

### 9.2 Determinism rules

One hidden input is enough to break replay, so the rules are enforced by tools where possible.

| Name | Banned in core crates | Why | Use instead | Enforced by |
|---|---|---|---|---|
| `DET-1` | `HashMap`, `HashSet` | Iteration order differs per process | `BTreeMap`, `BTreeSet` | Clippy |
| `DET-2` | `Instant`, `SystemTime`, `sleep` | Real time | The `now` of each event | Clippy |
| `DET-3` | Starting threads | The OS schedules them | Events and the driver | Clippy |
| `DET-4` | `std::fs`, `std::net` | Real I/O | The `Disk` trait, events and the outbox | Clippy |
| `DET-5` | Randomness from the OS | Differs per run | The seeded PRNG | Clippy, and the ban on external crates |
| `DET-6` | Floating point in decisions, addresses as values | May differ per platform | Integers, explicit ids | Review, and the check below |
| `DET-7` | Environment variables | Differ per machine | Options passed as arguments | Clippy |

The bans are in `clippy.toml` in the workspace root. Clippy cannot list all of `std::fs` at
once, so it names the entry points that matter.

The final check is direct. The simulator writes every event to a trace, with a hash of every
message and of every change of a disk. One test runs 50 seeds twice and compares the traces byte
by byte. Another compares the hashes of four traces with stored values, on Linux, macOS and
Windows. If two traces differ, `first_difference` finds the first line that does, which is close
to the hidden input.

**Independent random streams.** Network, disk, nemesis and workload each get their own PRNG,
derived from the seed. If they shared one, adding a single random call to the disk would change
every network delay after it, and small code changes would make old seeds useless.

### 9.3 Fault model

| Part | Faults |
|---|---|
| Network | Loss, delay, duplication, reordering, partitions between any groups, one-way partitions, and links cut in no particular pattern |
| Machine | Power failure, at any event or in the middle of any disk operation, also during recovery. Each 512-byte sector not yet fsynced independently survives, is lost, or is torn. New files and renames may vanish if the directory was not fsynced |
| Program | Killed at the same moments. The page cache survives, so unsynced data can be read, but is still not durable |
| All servers | The same at once, as in a data centre without power |
| Disk, while running | `fsync` errors, after which the unsynced data may be gone, although a later `fsync` succeeds |
| Clock | Each machine has its own offset and speed, and its clock can jump forward |

**Every run is hostile in its own way.** `Faults::random` leaves out about half of the faults, and
gives the others a random strength. The workload varies too. If everything went wrong all the
time, one fault would hide the bugs that another one reveals: in a network that is always split,
nobody gets far enough to be hurt by a disk. This is known as *swarm testing* (Groce et al., 2012).

**Hunting the leader.** Random faults rarely hit the right server at the right moment. In half of the
runs with Raft, somebody looks for the leader again and again, and then cuts it off, turns it off or
kills it.

**After the storm, calm.** Each run ends with a time without faults. Then everything has to work
again, and a new client reads all keys one last time. This catches programs that are safe only
because they are stuck, and writes that were lost without anybody noticing.

Bit flips in stored data are tested for the storage engine alone (`tests/corruption.rs`), not in
clusters.

### 9.4 Checking single-key histories

A client records when each operation started and ended, and what it returned. The history is
**linearizable** if every operation can be placed at one instant between its start and its end,
so that the results match a plain, single-copy map.

The checker is a search, following Wing and Gong with Lowe's improvements, as in Porcupine:

1. Pick an operation that could come next: one that started before any other pending operation
   ended.
2. Apply it to a model of the database. If the result does not match what the client saw, try
   another one.
3. Continue until every operation is placed, or go back when stuck.
4. Remember each pair (operations placed so far, model state) and never explore it twice.

The problem is NP-complete, so the worst case is exponential. Splitting the history by key
keeps the searches small. If one still exceeds its budget, the result is reported as
**unknown**. Unknown is never counted as a pass.

**Unanswered calls are the expensive part.** Each may have happened at any time or not at all, and
chaos produces many of them. Two steps before the search remove most of this uncertainty. They work
best if every written value is unique, so the workloads make sure of that:

- If only one call can have written a value, and somebody saw it, then that call took effect before
  the observation ended. So it has a latest possible end after all.
- If nobody saw the value, the call can be left out, because it explains nothing.

For the second step, every answer has to say exactly what was seen. A failed `CompareAndSet` that
only says "it was something else" could be explained by any unseen write. In M4, ten of the first
200 runs ended as unknown for this reason. So a failed one now returns the value it found, as in
etcd. This makes the check both stricter and cheaper.

Both steps are exact, not approximations. A test compares the checker with a simple brute-force version
on 60,000 small histories, half of them with values that are not unique. The effect is large: of
1,500 correct runs of the store from section 9.1, 70 end as unknown without these steps, and none
with them.

If a history is not linearizable, neither is any longer one that begins with it. So binary search
finds the first impossible answer, and the error message shows the history up to that point.

### 9.5 Checking transactions

Multi-key transactions cannot be split by key, so the search above would explode. But each
committed transaction carries a timestamp, and the database *claims* that this is the serial
order. Checking a claimed order is easy:

1. Sort by timestamp and replay the transactions against a plain map.
2. Every read must match the replay.
3. If one transaction finished before another started, it must come first in the order.

`check_serial_order` in `aegis-sim` does this. M2 already uses it. It takes `O(n log n)` time. It is also a sound proof: if all three steps succeed, a legal
serial order exists, because we are holding one. A bug in the timestamps cannot fool it. It
would only make the check fail.

The bank workload adds an end-to-end test. Transfers move money between accounts on different
shards, and every snapshot must show the same total.

### 9.6 Operations without an answer

If a request times out, it may have happened, may happen later, or may never happen. The
checker accepts all three. Treating a timeout as a failure is a common mistake in home-made
checkers, and it leads to false alarms. For transactions, the test looks up the outcome by
transaction id once the faults have stopped.

### 9.7 Testing the tester

"1,000 seeds passed" means nothing if the simulator cannot find bugs. Two safeguards:

- **Planted bugs.** Test-only switches turn real safety rules off. The suite must catch every one
  of them within a fixed number of seeds. The store of M3 has ten, for example sending a
  confirmation before the fsync, counting a duplicate answer twice, or trusting the clock. Raft has
  14 (`crates/aegis-raft/src/bug.rs`), such as voting twice, or committing entries of an older term
  by counting (`RA-8`). M5 will add more, such as taking no read locks in `Prepare`, or forgetting
  finished transactions too early.
- **Coverage counters.** Each run counts events such as leader changes, snapshots installed,
  torn records found, and transactions finished by recovery. The suite fails if any of these
  never happened, because then the test was too gentle to prove anything.

Two rules follow from mistakes we made in M4:

- **Planted bugs are searched with the same seeds that the correct program passes.** At first the
  search went further. Four bugs were then "found" by one seed, at which the test itself was wrong.
- **One planted Raft bug cannot be found by chaos.** A follower that commits more than the leader has
  confirmed does harm only if the leader's first message to it has no entries. Ours always has some,
  and they remove everything wrong. The rule is still needed, because a follower must not rely on
  how its leader was written. So a test writes that message by hand.

### 9.8 Reproducing a failure

A failing seed prints a command that runs it again with the full trace, such as:

```bash
AEGIS_SEEDS=42 cargo test -p aegis-sim --test chaos a_correct_store_survives_everything -- --nocapture
```

With a range, such as `AEGIS_SEEDS=1000..2000`, the same tests run other seeds than usual. CI uses
this to try 20,000 new seeds on every push, for the store of M3 and for Raft. If a seed ever finds a
real bug, it goes into a list that is run on every commit. So far there is none: the mistakes that we
made in Raft without wanting to were found by reading the code again before its first run.

---

## 10. SQL

The lexer and the recursive-descent parser are written by hand. The subset is small on purpose:

```text
statement = create | insert | select | update | delete | "BEGIN" | "COMMIT" | "ROLLBACK" ;
create    = "CREATE" "TABLE" name "(" column { "," column } ")" ;
column    = name ( "INT" | "TEXT" | "BOOL" ) [ "PRIMARY" "KEY" ] ;
insert    = "INSERT" "INTO" name [ "(" names ")" ] "VALUES" row { "," row } ;
select    = "SELECT" ( "*" | names ) "FROM" name [ where ] ;
update    = "UPDATE" name "SET" name "=" expr { "," name "=" expr } [ where ] ;
delete    = "DELETE" "FROM" name [ where ] ;
where     = "WHERE" expr ;
expr      = comparisons, AND, OR, NOT, + and - over columns and literals ;
```

A row is one key-value pair. The key is the table id followed by the primary key, encoded so
that byte order equals value order. The value holds the other columns. Table definitions are
rows of a built-in catalog table, so `CREATE TABLE` is transactional too.

`WHERE` on the primary key becomes a point read. Any other condition scans the table and
filters. A statement outside `BEGIN` ... `COMMIT` is a transaction of its own.

The executor uses an `async` transaction trait defined in `aegis-mvcc`. A single-node store and
the cluster both implement it, so SQL can be tested without a cluster.

---

## 11. Server, dashboard and benchmarks

**Network.** Section 3.5 describes the connections between nodes. The encoding of the messages is
written by hand, because a serialization library would be an external dependency in core crates.

**Local cluster.** One command starts a control process, which starts 5 node processes. The
dashboard's "kill node" is a real `SIGKILL` (or its Windows equivalent). "Partition" tells the
nodes' transport layers to drop frames from chosen peers. All endpoints bind to `127.0.0.1`
only, because an open port that can kill the database should not be reachable from outside.

**Benchmarks** follow these rules:

- Every number in `README.md` and `REPORT.md` is generated by a script in this repository into
  `results/`, together with the hardware, OS and commit it was measured on.
- `fsync` stays on. A benchmark that turns it off says so in its title.
- Load is sent at a fixed rate, and latency is measured from when a request *should* have been
  sent. Otherwise a stalled server also stalls the load generator, and the worst latencies are
  never recorded. This mistake is known as coordinated omission.
- Results from the simulator are never reported as performance.

**Starting values.** These are tunable, and are not yet measured to be optimal.

| Parameter | Value | Parameter | Value |
|---|---|---|---|
| MemTable size | 4 MiB | Nodes | 5 |
| Data block size | 4 KiB | Data shards | 8 |
| SSTable target size | 2 MiB | Replicas per data shard | 3 |
| Level 0 compaction trigger | 4 files | Meta group replicas | 5 |
| Level 1 size limit | 10 MiB, then 10x per level | Raft heartbeat | 100 ms |
| Bloom filter | 10 bits per key, 7 probes | Raft election timeout | 500 to 1000 ms, random |

---

## 12. How each milestone is verified

| Milestone | Evidence that it is done |
|---|---|
| M0 Design | Workspace builds. The architecture test passes on Linux, macOS and Windows |
| M1 Storage | `tests/crash.rs`: random workloads, a crash at **every** disk operation in turn, more crashes during recovery, comparison with a model. The same test must fail when fsyncs are left out. `tests/model.rs`: views stay correct during compaction. `tests/corruption.rs`: a bit flip in every byte of every file. Together they check `ST-1` to `ST-7` |
| M2 MVCC | `tests/anomalies.rs`: one test per anomaly in section 5.3, including that write skew and phantoms *do* happen under snapshot isolation. `tests/interleavings.rs`: random interleavings with compaction and crashes. A model predicts every read and the outcome of every commit, and the history goes through the check of section 9.5, which must reject histories under snapshot isolation. `tests/prepared.rs`: overlapping commits, with rules left out on purpose. Together they check `TX-1` to `TX-5` |
| M3 Simulator | `tests/chaos.rs`: the same seed gives the same trace byte for byte, and the same hash on three operating systems. 1,000 seeds with faults find nothing wrong with a correct store, and all ten planted bugs are found. The linearizability checker accepts and rejects known histories, and agrees with brute force on 60,000 small ones |
| M4 Raft | `crates/aegis-cluster/tests/chaos.rs`: 2,000 seeds with faults, on the real storage engine. `RA-1` to `RA-9` are checked after every event, and every history is linearizable, none unknown. 14 planted bugs are found with the same seeds, and one with a message written by hand. While a minority crashes, answers keep coming. `crates/aegis-raft/tests/scenarios.rs`: one test per rule, such as figure 8 of the paper. `crates/aegis-server/tests/cluster.rs`: the same programs over TCP with real files, while leaders are killed |
| M5 Cluster | At least 500 seeds of cross-shard transfers with the total conserved. All planted 2PC bugs are caught |
| M6 SQL and benchmarks | Parser and executor tests. One script regenerates every table in `results/` |
| M7 Dashboard and report | A fresh clone starts a 5-node cluster and the dashboard with one command |

CI runs formatting, Clippy and all tests on Linux, macOS and Windows for every push. From M3 on
it also runs a fixed set of seeds and a batch of new ones (section 9.8).

---

## 13. Known limitations

These are accepted from the start and will be repeated in `REPORT.md`:

- **Fixed membership.** Nodes and shards cannot be added or removed. A node that loses its disk
  cannot be replaced safely, because it would forget the votes it has cast.
- **Corruption of the last fsynced batch** looks like a torn write (section 4.4). On that node
  it goes unnoticed. If the same data were lost on a majority, it would be gone.
- **The network trusts everybody.** There is no encryption and no password. Whoever can reach the
  port of a node can pretend to be another node.
- **A dead machine is noticed late.** If a machine vanishes without closing its connections, or a
  cable is cut, TCP may take minutes to try again after the repair. Until then, messages in that
  direction are lost.
- **A leader waits for its own fsync before it sends new entries.** Doing both at once is safe and
  would make commands faster, but then the order in section 3.2 would no longer be a simple list.
- **The recent log is in memory**, up to 16 MiB for each replica, or 64 MiB if nothing can be
  committed.
- **Every synced write does its own fsync.** Writers wait in line for the log. Sharing one fsync
  between several waiting writers (group commit) is left for later, if benchmarks show the need.
- **One background job at a time.** A flush has to wait for a running compaction, and a write
  has to wait for the flush once the MemTable is full. Such a write is slow.
- **No block cache.** Every read of an SSTable goes to the operating system and checks a CRC.
- **Windows cannot fsync a directory**, so there a new file name may be lost in a power cut
  shortly after it was created.
- **Commits on a single node run one at a time**, including their fsync, and a transaction cannot
  begin during that time. In a cluster the Raft log takes over this role.
- **Old versions go only when a compaction comes by.** Versions that sank to a deep level while an
  old transaction was open stay there until enough new data has been written. Until then, scans
  have to step over them.
- **The timestamp oracle is a bottleneck** and adds a round trip to every transaction.
- **Commits take three rounds of consensus**, even on one shard (section 8.2).
- **High contention causes aborts.** Conflicting transactions abort and retry instead of
  waiting in line, so a very hot key can starve slow transactions.
- **Scans ask every shard**, because keys are hashed.
- **Data is written to the WAL twice** (section 6.4).
- **A shard has to fit in memory** while a snapshot is transferred (section 6.5).
- **Simulation tests the core, not the edges.** The `tokio` driver, the real disk code and the
  operating system are outside the simulator and need ordinary integration tests.
- **In the simulator, work takes no time.** A program reacts to an event in one instant, and disks
  answer at once. So the simulator cannot show what happens when a disk is slow, or when requests
  arrive faster than they are handled.
- **The linearizability checker can give up** on a long history with many unanswered calls,
  above all if the history is wrong. The test then fails with "unknown" and does not say why.
- **Passing seeds are evidence, not proof.** They show that no bug was found in the schedules
  that were tried.

---

## 14. Decision log

| Decision | Alternative | Why |
|---|---|---|
| Core without I/O, two drivers | `async` everywhere with a fake runtime | No hidden inputs, and each part can be tested as a plain function |
| Programs are given the time and messages | `Clock` and `Transport` traits that they call | Nothing to share, and no way to look at the clock twice. The disk stays a trait, because the order of its operations is part of the logic |
| Recovery writes the log and manifest again | Trust what can be read, or call `fsync` again | A killed program leaves data in the page cache that may never reach the disk. Costs one extra copy of the last segment when opening |
| Quorum register to test the simulator | Wait for Raft in M4 | The simulator has to find known bugs before it can be trusted with unknown ones |
| Extra crate `aegis-env` | Traits in `aegis-sim` or `aegis-storage` | Production code must not depend on its test harness |
| `BTreeMap` as MemTable | Skip list | One writer per engine, so lock-free inserts gain little, and a fast skip list needs `unsafe` |
| `durable_seq` in each WAL record | Stop silently at the first bad record | Tells most corruption apart from a torn write |
| Read views keep files alive | Compaction keeps versions that snapshots need | Compaction does not depend on readers. Costs disk space while a view is open |
| Seeded tests with our own PRNG | The `proptest` crate | The same seeds drive the workload and the faults, and a run is one number. Failing inputs are not made smaller automatically |
| Rewrite the whole manifest | Log of edits, as in LevelDB | Far simpler, and cheap with a few hundred files |
| No compression, no shared key prefixes | Both, as in RocksDB | Simpler format. Costs disk space, which can be measured later |
| Read validation at commit | Cahill's SSI | Works per shard, so it fits two-phase commit |
| Validate against the stored versions | Keep recent commits in memory | Nothing to rebuild after a crash, and every replica gives the same answer. Ranges are read twice |
| Collect old versions during compaction | A separate clean-up job | Compaction reads and writes the data anyway |
| Abort on a lock conflict | Wait, and detect deadlocks | Deadlock cannot happen, at the price of more retries |
| Central timestamp oracle | Hybrid logical clocks | Safety never depends on clocks |
| Decision record in a Raft group | Coordinator's local log | A dead coordinator cannot block a transaction |
| Hash sharding | Range sharding | Even load without splitting and moving shards |
| ReadIndex | Leader leases | Leases depend on clocks |
| One ordered `Output` from Raft | Single effects, and an event when something is stored | The safe order is part of the type. Costs some speed (section 13) |
| Snapshots are sent from the live state | Snapshot files | Nothing to create, and nothing to clean up. The state has to fit in memory |
| Planted bugs behind a Cargo feature | Copies of the code with bugs | The tests run the real code. The architecture test keeps the feature out of production |
| Full queues lose messages | Wait for the receiver | A slow node cannot slow down the others |
| One thread per program | Run programs on the threads of `tokio` | An fsync would stop all connections on that thread |
| Pinned Rust version | `stable` | Lints and builds do not change on their own |

---

## 15. References

- D. Ongaro, J. Ousterhout. *In Search of an Understandable Consensus Algorithm.* USENIX ATC
  2014. Also D. Ongaro's PhD thesis, *Consensus: Bridging Theory and Practice*, Stanford 2014.
- J. Zhou et al. *FoundationDB: A Distributed Unbundled Transactional Key Value Store.* SIGMOD
  2021. Simulation testing and read validation.
- D. Peng, F. Dabek. *Large-scale Incremental Processing Using Distributed Transactions and
  Notifications* (Percolator). OSDI 2010. Timestamp oracle and lock recovery.
- H. Berenson et al. *A Critique of ANSI SQL Isolation Levels.* SIGMOD 1995. Snapshot isolation
  and write skew.
- M. Cahill, U. Röhm, A. Fekete. *Serializable Isolation for Snapshot Databases.* SIGMOD 2008.
- M. Yabandeh, D. Gómez Ferro. *A Critique of Snapshot Isolation.* EuroSys 2012.
- J. Wing, C. Gong. *Testing and Verifying Concurrent Objects.* Journal of Parallel and
  Distributed Computing, 1993.
- G. Lowe. *Testing for Linearizability.* Concurrency and Computation: Practice and Experience,
  2017. The Porcupine checker builds on it.
- H. Attiya, A. Bar-Noy, D. Dolev. *Sharing Memory Robustly in Message-Passing Systems.* Journal
  of the ACM, 1995. The quorum register that tests the simulator.
- H. Howard, R. Abraham. *Raft does not Guarantee Liveness in the face of Network Faults.* 2020.
  Why pre-vote and check-quorum belong together.
- A. Groce et al. *Swarm Testing.* ISSTA 2012. Why each run should leave out some faults.
- R. Alagappan et al. *Protocol-Aware Recovery for Consensus-Based Storage.* FAST 2018.
  Corruption versus crashes in replicated logs.
- A. Rebello et al. *Can Applications Recover from fsync Failures?* USENIX ATC 2020.
