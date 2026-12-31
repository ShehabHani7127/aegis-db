//! A group of members without a simulator. The test decides which message arrives when.

use std::collections::BTreeSet;
use std::time::Duration;

use aegis_env::{NodeId, Rng, Time};
use aegis_raft::{
    Body, Config, Entry, Log, Message, Output, Position, Raft, Role, Snapshot, Stored,
};

/// The shortest time after which a follower starts an election.
pub(crate) const TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) struct Member {
    pub(crate) raft: Raft,
    pub(crate) disk: Stored,
    /// The state machine: a list of all commands so far. It is on the disk, too.
    pub(crate) state: Vec<u8>,
    /// What a power failure leaves of the last two.
    durable: (Stored, Vec<u8>),
    pub(crate) reads: Vec<u64>,
    pub(crate) failed_reads: Vec<u64>,
}

pub(crate) struct Group {
    pub(crate) members: Vec<Member>,
    pub(crate) now: Time,
    /// Messages that were sent and have not arrived: sender, receiver, message.
    pub(crate) network: Vec<(usize, usize, Message)>,
    configure: fn(&mut Config),
}

impl Group {
    pub(crate) fn new(size: usize) -> Self {
        Self::with_config(size, |_| ())
    }

    pub(crate) fn with_config(size: usize, configure: fn(&mut Config)) -> Self {
        let mut group = Self {
            members: Vec::new(),
            now: Time::default(),
            network: Vec::new(),
            configure,
        };
        for id in 0..size {
            let member = Member {
                raft: group.boot(id, size, Stored::default()),
                disk: Stored::default(),
                state: Vec::new(),
                durable: Default::default(),
                reads: Vec::new(),
                failed_reads: Vec::new(),
            };
            group.members.push(member);
        }
        group
    }

    fn boot(&self, id: usize, size: usize, stored: Stored) -> Raft {
        let mut config = Config::new(node(id), (0..size).map(node));
        config.election_timeout = TIMEOUT;
        (self.configure)(&mut config);
        let mut raft = Raft::new(config, stored, Rng::from_seed(id as u64)).unwrap();
        raft.tick(self.now);
        raft
    }

    /// The power fails, so the member forgets everything that is not safely on its disk.
    pub(crate) fn restart(&mut self, id: usize) {
        let (disk, state) = self.members[id].durable.clone();
        let raft = self.boot(id, self.members.len(), disk.clone());
        let member = &mut self.members[id];
        (member.raft, member.disk, member.state) = (raft, disk, state);
    }

    pub(crate) fn raft(&mut self, id: usize) -> &mut Raft {
        &mut self.members[id].raft
    }

    pub(crate) fn wait(&mut self, time: Duration) {
        self.now = self.now + time;
    }

    /// Does what a member asks for.
    pub(crate) fn work(&mut self, id: usize) {
        let member = &mut self.members[id];
        while let Some(output) = member.raft.take_output() {
            let messages = member.carry_out(output);
            let messages = messages.into_iter().map(|(to, message)| {
                // Every message goes through its encoding.
                let message = Message::decode(&message.encode()).unwrap();
                (id, to.0 as usize, message)
            });
            self.network.extend(messages);
        }
    }

    pub(crate) fn tick(&mut self, id: usize) {
        let now = self.now;
        self.raft(id).tick(now);
        self.work(id);
    }

    pub(crate) fn receive(&mut self, from: usize, to: usize, message: Message) {
        let now = self.now;
        self.raft(to).receive(now, node(from), message);
        self.work(to);
    }

    /// Removes the messages from the network for which this is true, and returns them.
    pub(crate) fn intercept(
        &mut self,
        wanted: impl Fn(usize, usize, &Message) -> bool,
    ) -> Vec<(usize, usize, Message)> {
        self.network
            .extract_if(.., |(from, to, message)| wanted(*from, *to, message))
            .collect()
    }

    /// Delivers messages among these members until none is left. All others are lost.
    pub(crate) fn deliver(&mut self, connected: &[usize]) {
        self.deliver_if(|from, to, _| connected.contains(&from) && connected.contains(&to));
    }

    /// Delivers the messages for which this is true until none is left. All others are lost.
    pub(crate) fn deliver_if(&mut self, arrives: impl Fn(usize, usize, &Message) -> bool) {
        while !self.network.is_empty() {
            let (from, to, message) = self.network.remove(0);
            if arrives(from, to, &message) {
                self.receive(from, to, message);
            }
        }
    }

    /// Makes a member the leader, with the votes of the others that are connected.
    pub(crate) fn elect(&mut self, id: usize, connected: &[usize]) {
        // The first attempt may only make a leader step down, or teach the member a new term.
        for _ in 0..4 {
            // Everybody forgets the old leader.
            self.wait(2 * TIMEOUT);
            self.intercept(|_, _, _| true);
            self.tick(id);
            for _ in 0..2 {
                for &voter in connected.iter().filter(|&&other| other != id) {
                    self.exchange(id, voter);
                    if self.raft(id).role() == Role::Leader {
                        // What it sends now is up to the test.
                        self.intercept(|_, _, m| !matches!(m.body, Body::Append { .. }));
                        return;
                    }
                }
            }
        }
        panic!("{id} was not elected");
    }

    /// Delivers what one member has sent to another, and then the answers.
    fn exchange(&mut self, a: usize, b: usize) {
        for (sender, receiver) in [(a, b), (b, a)] {
            let messages = self.intercept(|from, to, _| (from, to) == (sender, receiver));
            for (from, to, message) in messages {
                self.receive(from, to, message);
            }
        }
    }

    pub(crate) fn propose(&mut self, id: usize, command: u8) -> Position {
        self.raft(id).propose(&[command]).unwrap()
    }

    /// Lets the leader send a heartbeat.
    pub(crate) fn heartbeat(&mut self, id: usize) {
        self.wait(Duration::from_millis(100));
        self.tick(id);
    }

    /// The terms of all entries, starting with the base.
    pub(crate) fn terms(&self, id: usize) -> Vec<u64> {
        let log = self.members[id].raft.log();
        let entries = log.from(0).iter().map(|entry| entry.position.term);
        [log.base().term].into_iter().chain(entries).collect()
    }

    pub(crate) fn roles(&self) -> Vec<Role> {
        self.members.iter().map(|m| m.raft.role()).collect()
    }
}

impl Member {
    /// Returns the messages.
    fn carry_out(&mut self, output: Output) -> Vec<(NodeId, Message)> {
        let write = output.write;
        let disk = &mut self.disk;
        disk.vote = write.vote.unwrap_or(disk.vote);
        if let Some(index) = write.truncate {
            disk.entries.retain(|entry| entry.position.index < index);
        }
        disk.base = write.base.unwrap_or(disk.base);
        let base = disk.base.index;
        disk.entries.extend(write.entries);
        disk.entries.retain(|entry| entry.position.index > base);
        if let Some(snapshot) = write.snapshot {
            self.state = snapshot.data.to_vec();
            disk.applied = snapshot.position.index;
        }
        if write.must_sync {
            self.durable = (disk.clone(), self.state.clone());
        }
        for Entry { position, command } in output.committed {
            assert_eq!(
                position.index,
                disk.applied + 1,
                "entries are applied in order"
            );
            disk.applied = position.index;
            self.state
                .extend(command.iter().flat_map(|command| command.iter()));
        }
        // What is on the disk is always the same as what the member believes to be there.
        let stored: Vec<_> = disk.entries.iter().collect();
        assert_eq!(stored, self.raft.log().from(0).iter().collect::<Vec<_>>());
        assert_eq!(disk.base, self.raft.log().base());

        self.reads.extend(output.reads);
        self.failed_reads.extend(output.failed_reads);
        if output.wants_snapshot {
            let index = disk.applied;
            let term = self.raft.log().term_at(index).unwrap();
            self.raft.provide_snapshot(&Snapshot {
                position: Position { term, index },
                data: self.state.clone().into(),
            });
        }
        output.messages
    }
}

pub(crate) fn node(id: usize) -> NodeId {
    NodeId(id as u32)
}

/// Whether the logs agree on everything they both contain.
pub(crate) fn same(a: &Log, b: &Log) -> bool {
    let both: BTreeSet<u64> = [a.last().index, b.last().index].into();
    let (start, end) = (a.base().index.max(b.base().index), both.first());
    end.is_some_and(|&end| (start..=end).all(|index| a.term_at(index) == b.term_at(index)))
}
