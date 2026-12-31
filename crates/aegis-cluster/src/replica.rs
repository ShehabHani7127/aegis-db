//! One member of a Raft group, with its log and its state in the storage engine.

use std::collections::BTreeMap;
use std::sync::Arc;

use aegis_env::{Disk, DiskFile, NodeId, Rng, Time};
use aegis_raft::{Config, Entry, Message, Output, Position, Raft, Refused};
use aegis_storage::{Durability, Engine, Error, ReadView, Result, WriteBatch};

use crate::keys::GroupId;
use crate::store::Store;

/// What a group replicates.
///
/// Every replica applies the same commands in the same order. All of them have to end up in
/// the same state, so [`apply`](Self::apply) may depend on nothing but the state and the
/// command: not on the time, on random numbers, or on the server it runs on.
///
/// The whole state is in the storage engine, under keys made by [`keys::data`](crate::keys::data).
/// This way it can be sent to another replica as it is.
pub trait StateMachine {
    /// Adds the effect of a command to the batch, and returns an answer for whoever proposed
    /// it. A command must not fail, except when the disk does. If it makes no sense, it has no
    /// effect, and the answer says so.
    fn apply<F: DiskFile>(
        &mut self,
        state: &ReadView<F>,
        command: &[u8],
        batch: &mut WriteBatch,
    ) -> Result<Vec<u8>>;

    /// Answers a question without changing anything.
    fn read<F: DiskFile>(&self, state: &ReadView<F>, query: &[u8]) -> Result<Vec<u8>>;
}

/// What became of a command or a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It is done, and this is what the state machine said. A command is now on a majority of
    /// the disks.
    Done(Vec<u8>),
    /// It has no effect, and never will have one. It is safe to try again.
    Failed,
    /// It may have an effect now, later, or never.
    Unknown,
}

/// One copy of a replicated state machine.
///
/// It decides nothing by itself: the owner tells it about messages and the time, and then calls
/// [`work`](Self::work).
#[derive(Debug)]
pub struct Replica<D: Disk, M> {
    engine: Arc<Engine<D>>,
    machine: M,
    raft: Raft,
    store: Store,
    /// The last entry whose effect is in the engine.
    applied: u64,
    /// Commands that were proposed here and are not decided yet, by index: the term and the
    /// ticket.
    commands: BTreeMap<u64, (u64, u64)>,
    /// Questions that wait for permission, by ticket.
    reads: BTreeMap<u64, Vec<u8>>,
    /// Answers for the next call of `work`.
    answers: Vec<(u64, Answer)>,
    /// Something has happened since the last call of `work`.
    pending: bool,
}

impl<D: Disk, M: StateMachine> Replica<D, M> {
    /// Continues with what is in the engine. If there is nothing, this is a new replica.
    ///
    /// Everything that can be read from the engine must be durable. This is always true right
    /// after it was opened (`ST-8`).
    pub fn open(
        engine: Arc<Engine<D>>,
        group: GroupId,
        config: Config,
        machine: M,
        rng: Rng,
    ) -> Result<Self> {
        let (store, stored) = Store::load(&engine, group)?;
        let applied = stored.applied;
        let raft = Raft::new(config, stored, rng).ok_or_else(|| Error::Corruption {
            file: format!("the log of group {}", group.0),
            detail: "it contradicts itself".to_owned(),
        })?;
        Ok(Self {
            engine,
            machine,
            raft,
            store,
            applied,
            commands: BTreeMap::new(),
            reads: BTreeMap::new(),
            answers: Vec::new(),
            pending: true,
        })
    }

    /// The consensus part, for observers.
    #[must_use]
    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    /// The index of the last entry whose effect is part of the state.
    #[must_use]
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// The storage engine.
    #[must_use]
    pub fn engine(&self) -> &Engine<D> {
        &self.engine
    }

    /// When to call [`tick`](Self::tick) and [`work`](Self::work). A time that has passed
    /// means that there is work to do, but that it makes sense to handle other events first
    /// if there are any.
    #[must_use]
    pub fn wake_at(&self) -> Time {
        if self.pending {
            Time::default()
        } else {
            self.raft.wake_at()
        }
    }

    /// Time has passed.
    pub fn tick(&mut self, now: Time) {
        self.raft.tick(now);
        self.pending = true;
    }

    /// A message from another replica has arrived.
    pub fn receive(&mut self, now: Time, from: NodeId, message: Message) {
        self.raft.receive(now, from, message);
        self.pending = true;
    }

    /// Asks the group to execute a command. The answer will come with this ticket. This may
    /// take forever if the group has no leader, so the caller has to know when to give up.
    /// The caller must not use a ticket twice.
    pub fn propose(&mut self, ticket: u64, command: &[u8]) -> std::result::Result<(), Refused> {
        let Position { term, index } = self.raft.propose(command)?;
        self.pending = true;
        if let Some((_, displaced)) = self.commands.insert(index, (term, ticket)) {
            // The other command is no longer in this log. But another replica may still have it,
            // and become the leader.
            self.answers.push((displaced, Answer::Unknown));
        }
        Ok(())
    }

    /// Asks the state machine a question. The answer will contain the effect of every command
    /// that was answered before this call, no matter which replica gave the answer.
    pub fn read(&mut self, ticket: u64, query: Vec<u8>) -> std::result::Result<(), Refused> {
        self.raft.read(ticket)?;
        self.reads.insert(ticket, query);
        self.pending = true;
        Ok(())
    }

    /// Does everything that has to be done, and returns the answers that are known now, along
    /// with their tickets.
    ///
    /// All events since the last call share a single sync. Nothing is sent before everything
    /// it relies on is durable (`RA-6`). After an error, this replica must not be used any
    /// more.
    pub fn work(&mut self, send: &mut dyn FnMut(NodeId, Message)) -> Result<Vec<(u64, Answer)>> {
        while let Some(output) = self.raft.take_output() {
            self.carry_out(output, send)?;
        }
        self.pending = false;
        Ok(std::mem::take(&mut self.answers))
    }

    fn carry_out(&mut self, output: Output, send: &mut dyn FnMut(NodeId, Message)) -> Result<()> {
        let mut batch = WriteBatch::new();
        let write = &output.write;
        self.store
            .add(write, &self.engine.read_view()?, &mut batch)?;
        let durability = if write.must_sync {
            Durability::Synced
        } else {
            Durability::Buffered
        };
        self.engine.write(&batch, durability)?;
        if let Some(snapshot) = &write.snapshot {
            self.applied = snapshot.position.index;
            // Whatever these commands did is part of the snapshot, but not their answers.
            let later = self.commands.split_off(&(snapshot.position.index + 1));
            let skipped = std::mem::replace(&mut self.commands, later);
            self.answers
                .extend(skipped.into_values().map(|(_, t)| (t, Answer::Unknown)));
        }

        for (to, message) in output.messages {
            send(to, message);
        }

        for entry in output.committed {
            let Position { term, index } = entry.position;
            let reply = self.apply(entry)?;
            if let Some((proposed, ticket)) = self.commands.remove(&index) {
                // There is one place in the log for each command. If something else is there,
                // the command is gone.
                let answer = if proposed == term {
                    Answer::Done(reply)
                } else {
                    Answer::Failed
                };
                self.answers.push((ticket, answer));
            }
        }

        for ticket in output.reads {
            if let Some(query) = self.reads.remove(&ticket) {
                let view = self.engine.read_view()?;
                let reply = self.machine.read(&view, &query)?;
                self.answers.push((ticket, Answer::Done(reply)));
            }
        }
        for ticket in output.failed_reads {
            if self.reads.remove(&ticket).is_some() {
                self.answers.push((ticket, Answer::Failed));
            }
        }

        if output.wants_snapshot {
            let index = self.applied;
            let term = self.raft.log().term_at(index).unwrap_or_default();
            let position = Position { term, index };
            let snapshot = self.store.snapshot(&self.engine.read_view()?, position)?;
            self.raft.provide_snapshot(&snapshot);
        }
        Ok(())
    }

    /// Changes the state and the applied index in one step, so that no entry is applied twice
    /// or left out after a crash. This needs no sync: if it is lost, the entry is still in the
    /// log, and will be applied again.
    fn apply(&mut self, entry: Entry) -> Result<Vec<u8>> {
        let mut batch = WriteBatch::new();
        let reply = match &entry.command {
            Some(command) => {
                let view = self.engine.read_view()?;
                self.machine.apply(&view, command, &mut batch)?
            }
            None => Vec::new(),
        };
        self.store.set_applied(entry.position.index, &mut batch);
        self.engine.write(&batch, Durability::Buffered)?;
        self.applied = entry.position.index;
        Ok(reply)
    }
}
