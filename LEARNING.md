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

---

## M1: The storage engine

### What was built

A key-value store for one machine that survives crashes. You give it a batch of puts and deletes.
When it says "synced", that batch is safe, whatever happens next. The code is in
`crates/aegis-storage`, and every part of it was written from scratch.

**The journey of a write:**

1. The batch is appended to the **write-ahead log** (WAL) with a checksum, and fsynced.
2. It is inserted into the **MemTable**, a sorted map in memory. Now readers can see it.
3. When the MemTable is full, it is written to disk as a sorted, immutable file, an **SSTable**.
   The part of the log that held the same data is then deleted.
4. **Compaction** merges small files into larger ones and throws away overwritten values.

**The journey of a read:** look in the MemTable, then in the files, from the newest to the oldest,
and stop at the first match. That sounds slow with many files. Two things make it fast. A **Bloom
filter** says "certainly not in this file" without reading it, and a **binary search** in the
index finds the one 4 KiB block that can hold the key.

A good order for reading the code: `wal.rs`, `memtable.rs`, `table.rs`, `view.rs`, `engine.rs`,
`compaction.rs`, `recovery.rs`. Then `tests/crash.rs`.

### Why it was built that way

**Why a log *and* sorted files?** Sorted files are good for reading, but inserting into the middle
of one is slow. Appending to a log is fast, but searching it is slow. An LSM tree uses the log
for safety, memory for sorting, and writes sorted files in one go.

**Why are SSTables never modified?** Because then a crash cannot damage one that was finished. All
the difficult questions move to one small file, the **manifest**, which lists the files that
count. It is replaced with an atomic rename. At any moment, either the old list or the new list
is valid, and never something in between.

**Why does the order of steps matter so much?** Look at a flush: write the new file, fsync it, fsync
the directory, replace the manifest, and only then delete the old log. Swap any two of these
steps, and there is a moment when a crash loses data. "fsync the directory" surprises most
people: a file's *name* is stored in the directory, and it needs an fsync of its own.

**Why keep deleted keys as tombstones?** An older value may still sit in a file further down. If you
simply forget the key, that old value becomes visible again. The marker can go only when no
deeper level could hold the key.

**Why do read views hold on to files?** A long scan has to see one consistent state while compaction
replaces files underneath. We never delete a file while someone is reading it. In Rust this is
almost free: files are shared through `Arc`, and we delete one when its count drops to one.

### The hardest bug: a rule in our own design was wrong

A crash often leaves a half-written record at the end of the log. That is harmless, and recovery
drops it. But the same damage in the *middle* means that the disk has lost data we promised to
keep. The M0 design had a simple rule: damage is fine in the last log file, and corruption in any
other.

It sounds right. Now follow this story:

1. The machine crashes. Log file 3 ends in a torn record. That is normal.
2. Recovery starts. It drops the torn record and creates log file 4 for new writes.
3. **The machine crashes again**, before recovery has finished.
4. Recovery starts again. It finds torn file 3, and file 3 is *no longer the last one*. According
   to the rule, the database is corrupted, and it refuses to open.

All the data is there, and the user cannot get to it. The rule that replaced it asks a better
question: does the next file start exactly where the valid part of this one ends? After a normal
switch it starts after the *complete* file, so a gap means corruption. After a recovery it starts
right at the torn point, so all is well.

To be sure, we put the old rule back and ran the crash tests. Four of the six failed within seconds,
with exactly this story. The lesson: **recovery code can crash too.** The interesting bugs are not
in the first crash, but in the second.

### How do we know that it works?

`tests/crash.rs` runs a random workload on a simulated disk. It counts the disk operations, then
runs the same workload again and again and crashes at operation 0, 1, 2, and so on. After every
crash, the contents must equal the state after the first *n* batches, for some *n* that includes
everything acknowledged as synced. Then it crashes again, often during recovery. At the end of M1,
one run of the tests went through 36,570 crashes, 12,096 of them during recovery, in a few
seconds.

But a test that passes might just be blind. So we tested the tests, in two ways:

- **Left-out fsyncs.** The simulated disk can pretend to do an fsync without doing it. The suite
  has to notice, and a test makes sure that it does.
- **Planted bugs.** We broke the engine in 18 small ways, one at a time, such as a wrong
  comparison or two swapped steps. The tests caught 17. The one that survived was the very check
  from the story above: it worked, but no test would have noticed if somebody had removed it. Now
  there is one, and all 18 are caught.

A failing test found one more problem. If nobody called the background step, the engine never
deleted files it no longer needed, and the disk would slowly fill up.

### Words worth knowing

| Word | Meaning |
|---|---|
| Write amplification | How often the same data is written to disk. Compaction pays with extra writes for faster reads |
| Page cache | Memory where the operating system keeps written data until it reaches the disk. A power cut empties it |
| Checksum (CRC) | A short number computed from data. If the data changes by accident, it almost never matches |
| Mutation testing | Breaking code on purpose to see whether the tests notice |

### Interview questions

1. Walk me through what happens between `write(batch, Synced)` and its return. At which instant is
   the data safe, and at which instant can readers see it? [`engine.rs`, 4.1]
2. You write a new file and call `fsync` on it. The machine loses power. After the reboot the file
   does not exist. How is that possible, and what was missing? [4.6]
3. Why must compaction sometimes keep a tombstone? When may it be dropped? [4.8]
4. A Bloom filter says "maybe". What does it cost if it is wrong, and why can it never be wrong in
   the other direction? How large is the error with 10 bits per key? [4.5]
5. `fsync` returns an error. Why is "try again" the wrong answer? [4.7]

---

## M2: MVCC and transactions

### What was built

Transactions: a group of reads and writes that behaves as if nobody else were using the database.
You can now write `begin`, `get`, `scan`, `put`, `delete`, `commit` and `abort`, from many threads
at once. The code is in `crates/aegis-mvcc`.

**The main idea is to never overwrite anything.** MVCC stands for *multi-version concurrency
control*. Every commit gets a number, its **timestamp**, and writes new versions next to the old
ones:

| Key | Version 12 | Version 7 | Version 3 |
|---|---|---|---|
| `alice` | 80 | | 100 |
| `bob` | | *deleted* | 50 |

A transaction that began at time 9 reads the newest version up to 9. So it sees Alice with 100 and
no Bob, however many commits happen in the meantime. That is its **snapshot**. Readers never block
writers, and writers never block readers.

A timestamp has nothing to do with a clock. It is a counter: 1, 2, 3.

A good order for reading the code: `key.rs`, `snapshot.rs`, `read_set.rs`, `locks.rs`,
`database.rs`, `garbage.rs`. Then `tests/anomalies.rs`, which reads like a list of stories.

### Why snapshots alone are not enough

Two doctors are on call, and at least one has to stay. Both open the app at the same moment. Each
sees that the other is there, and each signs off. Now nobody is on call.

No write was lost, because they changed *different* rows. Each transaction was fine on its own, but
the two together were not. This is called **write skew**, and databases that offer only snapshot
isolation allow it.

Our fix is one question at commit: **has anything that I read changed since I began?** If so, the
transaction aborts and has to try again. If not, then doing all the reads *now* would give the same
results. So the whole transaction might as well have happened at this one instant. When every
transaction happens at an instant, they run one after the other, and that is what *serializable*
means.

There is a trap. "What I read" includes what was *not* there. If you check that a room has no
booking and then book it, somebody else's new booking is a key you have never seen. That is a
**phantom**. So we do not only remember keys, but also the ranges that were searched.

### The trap in garbage collection

Old versions have to go at some point. A version can go when no open transaction can still see it.
Compaction rewrites the files anyway, so it leaves those versions out.

Delete markers are the hard part. When Bob's deletion is old enough, the marker can go as well, but
only if no older version of Bob is left. Otherwise that one becomes visible, and Bob is back from
the dead.

In M1 we had the same problem with tombstones, and the rule was "look in the deeper levels". The
obvious thing is to use that rule again. **It is wrong here:**

1. In the storage engine, `bob@7` and `bob@3` are two *different* keys that happen to be neighbours.
2. So compaction may put them into two neighbouring files on the same level.
3. Later it moves only the first file down a level. The marker `bob@7` is now *below* `bob@3`.
4. Is there anything deeper than the marker? No. So the marker is dropped, and `bob@3` is visible.

We noticed this before writing the code, and check every file that is not part of the compaction.
Then we planted the wrong rule to be sure. The very first seed found it.

The lesson: a rule comes with assumptions. "Older data is deeper" was true for one key in M1. It
stopped being true when a layer above gave the keys a new meaning.

### The hardest bug: a test that could not see

We planted 27 bugs in the new code, and the tests caught every one. That looked perfect. But for one
of them, the *wrong* test had failed. The test written for exactly that bug had passed.

It turned out that this test never had data below level 1, so there was nothing that could have come
back to life. And the reason was a real flaw in the storage engine from M1. If nobody called the
background step, writes only looked after level 0. Everything was pushed into level 1, which grew
forever, and every compaction rewrote all of it:

| Number of files in each level after 5,000 writes | L0 | L1 | L2 | L3 | L4 | L5 | L6 |
|---|---|---|---|---|---|---|---|
| Before | 2 | 552 | 0 | 0 | 0 | 0 | 0 |
| After | 2 | 1 | 3 | 7 | 15 | 60 | 466 |

No data was ever wrong, so no test had complained. It would just have become slower and slower.

The lesson: "a test failed" is not enough. Ask whether it failed **for the reason you expected**. A
surprise means that you have not understood something yet.

### How do we know that it works?

- `tests/anomalies.rs` has one short story per anomaly. For write skew and phantoms, it also shows
  that they *do* happen under snapshot isolation. That proves the story really contains the problem.
- `tests/interleavings.rs` runs up to five transactions at once in a random order, with compaction
  and crashes in between. A simple model predicts every single read, and also whether each commit
  must succeed or abort. One run has 16,202 commits, 5,355 conflicts and 600 crashes. In the end, a
  checker replays all transactions one after the other and compares what they saw.
- The checker is tested too: it gets 50 histories from snapshot isolation, and rejects all 50.
- `tests/prepared.rs` looks ahead to M5, where many commits overlap. It also leaves out each of the
  three locking rules in turn, and each time the result is wrong by the second seed.

### Words worth knowing

| Word | Meaning |
|---|---|
| Isolation level | How much transactions may notice of each other |
| Optimistic concurrency control | Do the work first, check for conflicts at the end. Good when conflicts are rare |
| Watermark | A timestamp below which nobody reads any more, so old versions can go |
| Read set | Everything a transaction has read, including empty ranges |

### Interview questions

1. Two transactions read the same counter and both add 1. Show step by step what happens in AegisDB.
   Would snapshot isolation be enough here? [5.3]
2. Explain write skew with an example of your own. Why does checking for write conflicts not
   catch it? [5.3]
3. Why is the transaction serializable if nothing that it read has changed before it commits? Why do
   read-only transactions not need the check? [5.3]
4. The timestamp in the key is inverted, and zero bytes are escaped. What would go wrong without
   each of these? [5.1]
5. When may a delete marker be removed? Why is it not enough to look in the deeper levels? [5.6]

---

## M3: The deterministic simulator

### What was built

A fake world in which a whole cluster runs in a single thread. It has fake clocks, a fake network and
fake disks, and all of them misbehave. The code is in `crates/aegis-sim`.

**The main idea is that one number decides everything.** That number is the *seed*. It determines how
long each message takes, which ones get lost, and who loses power at which moment. If something goes
wrong with seed 4711, then seed 4711 will go wrong in the same way tomorrow, on any computer. For
distributed systems this is almost a superpower, because their bugs normally cannot be repeated.

The simulator itself is a simple loop:

1. Take the earliest event from a list of future events.
2. Set the clock to the time of that event.
3. Let the program react. It may send messages, which become new events in the list.

Nobody ever waits. The 1,000 runs of our main test last 20 seconds each, so more than 5 hours in
total. On our development machine they take less than 3 seconds.

A good order for reading the code: `process.rs` in `aegis-env`, then `simulation.rs`, `network.rs`,
`faults.rs` and `linear.rs`. Then `tests/register/mod.rs`, a small database to try it on.

### Why the program must not know

The trick works only if the program has no other source of surprises. So a program (a `Process`) never
asks what time it is, and never opens a connection. It is a function that is *told*: "It is now 12.5,
and this message arrived." It answers: "Then send these two messages, and wake me at 13.0."

In production, a real server will do the talking. In a test, the simulator does. The program cannot
tell the difference, so what we test is what we run.

How do we know that no surprise is left? The simulator writes down everything that happens. We run
the same seed twice and compare the two texts, byte by byte. We also compare a fingerprint of them
on Linux, macOS and Windows.

### What does "correct" mean?

The clients write down what they asked and what they were told. Then a checker asks: **could one
simple computer, doing one thing at a time, have given these answers?** If so, the history is called
*linearizable*.

| Client A | Client B | Client C | Fine? |
|---|---|---|---|
| writes 1, done | | then reads 1 | Yes |
| writes 1, still waiting | reads 1 | | Yes, the write has already happened |
| writes 1, still waiting | reads 1 | then reads *nothing* | No! A value cannot become old again |

The third line is a real mistake in many systems. No single answer is wrong, only the combination.

Now imagine that A never gets an answer. Did the write happen? A cannot know. It may even happen
later, because the message may still be on its way. The checker has to accept all of these. Treating
"no answer" as "it failed" is a classic mistake.

### The bug it found in our own code

Until now, our fake disk knew only one kind of accident: the power fails. In M3 we added a second
one, a **killed program**. It sounds more harmless, because the computer keeps running, and
everything the program wrote is still there. That is exactly the trap:

1. The program writes to its log, and is killed before the fsync.
2. The next program starts and reads the log. Everything looks fine. But the data is only in the
   *memory* of the operating system, not on the disk.
3. It believes what it sees, and creates a new log file that begins with "I continue after write 2".
4. Now the power fails. Writes 1 and 2 are gone, but the new file is there.
5. The next start finds a file that continues something that does not exist. The database says
   "corrupted" and refuses to open.

This was in our storage engine since M1, through more than 36,000 simulated crashes. None of them
could find it, because we had never thought of this kind of accident. With kills, the test found it
at once.

Then we looked for more of the same kind and found a second bug, in how files are deleted. The rule
we broke has a name now, `ST-8`: **being able to read something does not mean that it is on the
disk.** Recovery now writes what it has read again before it relies on it.

There was a last surprise. After the fix, we took it out again to see whether the main crash test
would complain. It did not! Recovery had become longer, and the random crashes now came too early to
hit the dangerous spot. **A fix can blind the very test that found the bug.** The test now checks
this itself.

### The hardest problem: the checker gave up

Checking a history means trying different orders. With good chaos, many calls get no answer, and
each of those may have happened at any time or never. Every one of them doubles the possibilities.
Out of 1,500 correct runs, the checker gave up on 70.

We tried two clever ways to skip work during the search. We measured both, and neither was good: one
even made normal histories slower. So we threw them away.

What worked was thinking *before* searching. Every value is written only once. So if somebody read
the value 17, then the write of 17 must have happened before that read ended, answer or not. And if
nobody ever saw 17, it does not matter whether it was written. Almost all of the uncertainty
disappears. The checker no longer gives up on any of these runs, and checking all of them takes 0.1
seconds instead of 14.

The lesson: measure your clever ideas, and be ready to delete them.

### How do we know that it works?

A simulator that finds nothing is either running a correct program or is blind. So we gave it a small
replicated store with **ten bugs that can be switched on**, all of them mistakes that people really
make. At first two were hardly ever found, or never. Each of them taught us something:

- Our faults were too polite. Machines failed only one at a time, and never in the middle of a write.
- Our clients were too much alike. Some bugs show only if a client is impatient, or alone.

So now every run is different: other faults, other numbers of servers, other habits. This is called
*swarm testing*. All ten bugs are found, the slowest one by seed 660.

One run of the correct store goes through 133,160 calls, 5,342 network partitions, 1,440 power
failures and 1,449 kills. We also planted 28 bugs in the simulator and the checker. 23 were caught.
The other five showed gaps in our tests, and are caught now.

### Words worth knowing

| Word | Meaning |
|---|---|
| Seed | The number from which all "random" decisions follow |
| Deterministic | Same input, same result, every time |
| Linearizable | Looks like a single computer that does one thing at a time |
| Quorum | Enough machines that any two groups of this size have a member in common, usually a majority |
| Page cache | Memory where the operating system keeps file contents before they reach the disk |

### Interview questions

1. What is deterministic simulation testing, and what must a program *not* do to make it possible? Name
   three hidden inputs. [9.2]
2. A client writes a value and gets no answer. What may have happened? What would go wrong if a checker
   treated this as "the write failed"? [9.6]
3. Give a history in which every single answer looks reasonable, but which is not linearizable. [9.4]
4. A program is killed with `kill -9`, and later the power fails. Why can this lose more than the power
   failure alone would lead you to expect? How does recovery protect itself? [4.4]
5. Your simulator ran 10,000 seeds and found nothing. How do you convince somebody that this means
   something? [9.7]

---

## M4: Raft consensus

### What was built

Until now, a broken disk meant that the data was gone. Now several machines keep the same data, and
the group goes on as long as more than half of them are alive. The hard part is not copying. It is
**agreeing**: which command comes first, and which ones really count, while machines crash and
messages get lost.

There are three pieces:

| Piece | Where | Its job |
|---|---|---|
| `Raft` | `aegis-raft` | The algorithm. It decides, but touches neither disk nor network |
| `Replica` | `aegis-cluster` | Does what `Raft` says, with our storage engine |
| `Node` | `aegis-server` | Runs a program on a real machine, with TCP and a real clock |

A good order for reading the code: `log.rs` and `message.rs` in `aegis-raft`, then `raft.rs`, then
`replica.rs`. After that, `tests/scenarios.rs` tells the famous problem cases one by one.

### Raft in five minutes

All machines keep a list of commands, the **log**. If two machines execute the same list from the
start, they end up in the same state. So the only question is how to get the same list everywhere.

1. **One machine is the leader.** Clients send their commands to it. It adds them to its log and
   sends them to the others.
2. **A command counts when a majority has it on disk.** Then it is *committed*, and the client gets
   its answer.
3. **If the leader goes silent, the others elect a new one.** Each election has a number, the
   *term*. Each machine has one vote per term.
4. **Nobody votes for a machine whose log is behind its own.**

Why is nothing ever lost? Because **any two majorities share a member**. A committed command is on a
majority. A new leader has votes from a majority. So at least one voter has the command, and by rule
4 this voter chooses only somebody who has it too. Almost everything in Raft follows from this one
thought.

### Why it was built that way

**The order is a list, not a habit.** A machine that says "you have my vote" and forgets this in a
crash may vote twice, and then there are two leaders. So everything must be on disk *before* the
message leaves. `Raft` returns an `Output`: first what to write, then what to send, then what to
execute. Whoever goes through it from top to bottom cannot get it wrong.

**The leader has to ask before it reads.** A leader that was cut off does not know that there is a
new one. If it answered from its own state, clients could see old data. So it first asks the others
"do you still follow me?", and a majority has to say yes. One question can serve many reads.

**Clients number their commands.** A client that gets no answer asks again. But the first try may
have worked, and then the command would be executed twice. So the state remembers the last command of
each client. If the same number comes again, it only repeats the answer.

**Two worlds, one program.** The simulator and `Node` run exactly the same servers. In one test,
three real servers talk over TCP while their leaders are killed. It worked the first time it ran,
because the simulator had already gone through far worse.

### The hardest bug: a number that meant two things

When the leader asks "do you still follow me?", it numbers the question, and the answer repeats the
number. In our first version, this could go wrong:

1. A leader asks question 5 in term 1. The message is slow.
2. The leader loses its position, and later wins again, in term 3. It counts from 1 again.
3. Now the old question 5 arrives somewhere. The receiver says "you are outdated, it is term 3", and
   politely repeats the number 5.
4. The leader is in term 3, sees an answer from term 3 to question 5, and counts it. But its own
   question 5 of term 3 was never answered. A read could be allowed that should have waited.

No test had found it, because nothing had run yet. It showed up when we read the code again and asked
for every message: *what exactly does this number promise, and who could misunderstand it?* Now
such an answer contains no number at all, and a test plays through the whole story.

### The test that lied to us

Our tests plant bugs on purpose, to see whether the chaos finds them. At one point all of them were
found. That was great, until we saw that four different bugs had been found by the *same* seed, with
the same message: "server 1 is behind".

We ran this seed without any bug, and it failed too! The test had stopped a moment too early, while
the last command was still on its way. So it was the test that was wrong, not Raft, and those four
bugs had not been found at all.

Now a planted bug counts only if it is found with a seed that the correct program passes. Then the
real work began, because each hidden bug showed something that our chaos was missing:

- **Nobody attacked the leader.** Random accidents rarely hit the right machine. Now half of the runs
  have a hunter that goes after the leader.
- **One safety net hid another.** Reading without asking was never caught, because a leader that was
  cut off gave up too quickly to do any harm. Now it sometimes stays much longer.
- **We checked too little.** A follower that forgets a promise does no damage most of the time. Now we
  compare what the leader believes with what the followers really have, after every event.
- **One bug cannot be found by chaos at all**, because our own leader never sends the message that
  triggers it. We thought about it until we could explain why, and wrote that message by hand.

### How do we know that it works?

| What | Result |
|---|---|
| Runs with chaos | 2,000 seeds. No rule broken, and every history is linearizable |
| What happened in them | 9,325 elected leaders, 109,116 committed entries, 11,380 partitions, 5,832 power failures, 5,690 kills, 4,545 installed snapshots |
| Old leaders that did not know about their successor | 499 times |
| Planted bugs | 14 found with the same seeds, 13 of them by seed 61 or earlier. The slowest needs seed 959 |

These numbers are printed by the chaos test. CI also tries 20,000 new seeds on every push.

The first of these searches failed, at its seed number 18,729. No answer was wrong, but a client had
waited for more than a second in a world without faults. We repeated the seed on our own machine and
saw why. A server had started an election, written down "term 2", and crashed in the same instant.
When it came back, the leader was still in term 1. It saw the higher number and stepped down, just as
Raft demands, and the group needed a new election. So Raft was right, and our test was too impatient.
Without the seed, this would have been a test that "sometimes fails, just run it again".

We also planted 22 other mistakes by hand, mostly in the code around Raft. 20 were noticed. One of the others only
made the database slower, by deleting the same entries again and again, and has a test now. The last
one turned out to change nothing.

What this does not show: how fast it is (that comes in M6), and what happens in networks that we did
not imagine. Passing seeds are evidence, not proof.

### Words worth knowing

| Word | Meaning |
|---|---|
| Term | The number of an election period. A higher one always wins |
| Majority (quorum) | More than half. Any two of them share a member |
| Committed | On the disks of a majority, so it can never be lost |
| No-op | An empty command that a new leader adds first, to be able to commit what came before |
| Pre-vote | Asking "would I win?" before really starting an election |
| ReadIndex | Asking the others "am I still the leader?" before a read |
| Snapshot | The whole state, for a machine that has missed too much |

### Interview questions

1. Why does Raft need a majority, and not just two copies? How many machines may fail in a group of 3,
   4 or 5, and what does this say about groups with an even number? [6.3]
2. A command is on three of five machines, but was added in an *earlier* term. Why may the leader not
   simply call it committed? Draw figure 8 of the Raft paper. [6.3]
3. A follower votes, crashes, and starts again. What must have been on its disk, and what could happen
   if it was not? [6.3]
4. A leader has the newest data in memory. Why can it not answer a read at once? What does ReadIndex
   do, and why do we not use leases? [6.6]
5. A client sends "add 10 to my account" and gets no answer. What should it do, and what must the
   database do so that nobody gets 20? [6.8]
