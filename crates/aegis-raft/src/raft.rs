//! The state machine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::mem;

use aegis_env::{NodeId, Rng, Time};

use crate::bug::Bug;
use crate::config::Config;
use crate::log::{Entry, Log, Position};
use crate::message::{Body, Message};
use crate::progress::{Mode, Progress, Snapshot, Transfer};

/// What a member has to remember forever, except for its log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Vote {
    /// The latest term the member has seen.
    pub term: u64,
    /// The candidate that got its vote in this term.
    pub candidate: Option<NodeId>,
}

/// What a member finds on its disk when it starts. A new one finds nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stored {
    /// The latest vote.
    pub vote: Vote,
    /// The end of the part of the log that was discarded.
    pub base: Position,
    /// All entries after the base.
    pub entries: Vec<Entry>,
    /// The last entry that the state machine has applied.
    pub applied: u64,
}

/// Work to be done, in the order of the fields. See [`Raft::take_output`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Output {
    /// First, store this, all of it or nothing.
    pub write: Write,
    /// Then send these messages.
    pub messages: Vec<(NodeId, Message)>,
    /// Then apply these entries to the state machine.
    pub committed: Vec<Entry>,
    /// Then answer these reads from the state machine.
    pub reads: Vec<u64>,
    /// These reads cannot be answered, because this member is no longer the leader.
    pub failed_reads: Vec<u64>,
    /// Finally, call [`Raft::provide_snapshot`].
    pub wants_snapshot: bool,
}

/// Changes to what is stored.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Write {
    /// The messages in the same output rely on these changes. They have to survive a power
    /// failure before the first message is sent (`RA-6`).
    pub must_sync: bool,
    /// Replace the vote.
    pub vote: Option<Vote>,
    /// Replace the state of the state machine.
    pub snapshot: Option<Snapshot>,
    /// Discard the log up to this position. Entries after it stay.
    pub base: Option<Position>,
    /// Remove all entries from this index on, before adding the new ones.
    pub truncate: Option<u64>,
    /// Add these entries.
    pub entries: Vec<Entry>,
}

/// What a member is doing at the moment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// It does what the leader says.
    Follower,
    /// It asks whether an election has a chance.
    PreCandidate,
    /// It wants to be the leader.
    Candidate,
    /// It decides what is added to the log.
    Leader,
}

/// Why a member does not accept a command or a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// Only the leader can do this. This is who it is, as far as this member knows.
    NotLeader(Option<NodeId>),
    /// Too many commands are waiting to be committed.
    Busy,
}

/// One member of a group that agrees on a log.
///
/// It does nothing by itself. Tell it what happens with [`tick`](Self::tick),
/// [`receive`](Self::receive), [`propose`](Self::propose) and [`read`](Self::read), and then do
/// what [`take_output`](Self::take_output) says.
#[derive(Debug)]
pub struct Raft {
    config: Config,
    rng: Rng,
    /// The time of the latest event.
    now: Time,
    vote: Vote,
    log: Log,
    /// Everything up to this index is on a majority of the disks and will never change.
    commit: u64,
    /// Everything up to this index has been handed out to be applied.
    applied: u64,
    state: State,
    /// The leader of the current term, if known.
    leader: Option<NodeId>,
    /// When the leader was last heard of.
    heard: Time,
    /// When the next election starts, unless a leader shows up. Unknown before the first event.
    election: Option<Time>,
    /// A snapshot that is being received.
    incoming: Option<Incoming>,
    /// The next output, as far as it is known already.
    output: Output,
    /// Entries from this index on are not part of any output yet.
    unsaved: u64,
}

#[derive(Debug)]
enum State {
    Follower,
    PreCandidate(Votes),
    Candidate(Votes),
    Leader(Leader),
}

/// Who has voted for this member. The count is only used by a planted bug.
#[derive(Debug, Default)]
struct Votes {
    voters: BTreeSet<NodeId>,
    count: usize,
}

#[derive(Debug)]
struct Leader {
    followers: BTreeMap<NodeId, Progress>,
    /// Goes up whenever a message is sent to all followers. A follower that answers the
    /// messages of a round had not moved on to a later term when that round began.
    round: u64,
    /// Everybody has to get a message now, even if there is nothing new.
    broadcast: bool,
    next_heartbeat: Time,
    /// The index of the first entry of this term.
    first: u64,
    /// Reads, along with the round that has to be confirmed first.
    reads: VecDeque<(u64, u64)>,
    snapshots: u64,
}

#[derive(Debug)]
struct Incoming {
    /// The leader's term, and its number for the snapshot.
    from: (u64, u64),
    position: Position,
    data: Vec<u8>,
}

impl Raft {
    /// Starts a member with what is on its disk. Returns `None` if that makes no sense.
    ///
    /// # Panics
    ///
    /// Panics if the member is not in its own list of members.
    #[must_use]
    pub fn new(config: Config, stored: Stored, rng: Rng) -> Option<Self> {
        assert!(
            config.members.contains(&config.id),
            "a member must be in its own group"
        );
        let log = Log::new(stored.base, stored.entries)?;
        let last = log.last();
        let possible = (stored.base.index..=last.index).contains(&stored.applied);
        if !possible || last.term > stored.vote.term {
            return None;
        }
        Some(Self {
            config,
            rng,
            now: Time::default(),
            vote: stored.vote,
            unsaved: last.index + 1,
            log,
            // What was applied must have been committed. The rest will be learned again.
            commit: stored.applied,
            applied: stored.applied,
            state: State::Follower,
            leader: None,
            heard: Time::default(),
            election: None,
            incoming: None,
            output: Output::default(),
        })
    }

    /// This member.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.config.id
    }

    /// The current term.
    #[must_use]
    pub fn term(&self) -> u64 {
        self.vote.term
    }

    /// What this member is doing.
    #[must_use]
    pub fn role(&self) -> Role {
        match self.state {
            State::Follower => Role::Follower,
            State::PreCandidate(_) => Role::PreCandidate,
            State::Candidate(_) => Role::Candidate,
            State::Leader(_) => Role::Leader,
        }
    }

    /// The leader of the current term, if this member knows it.
    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    /// The log.
    #[must_use]
    pub fn log(&self) -> &Log {
        &self.log
    }

    /// The last index that is known to be committed.
    #[must_use]
    pub fn commit(&self) -> u64 {
        self.commit
    }

    /// The last index that was handed out to be applied.
    #[must_use]
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// As the leader: up to which index another member is known to have the same log, on disk.
    #[must_use]
    pub fn matched(&self, member: NodeId) -> Option<u64> {
        let State::Leader(leader) = &self.state else {
            return None;
        };
        leader
            .followers
            .get(&member)
            .map(|follower| follower.matched)
    }

    /// When to call [`tick`](Self::tick), at the latest.
    #[must_use]
    pub fn wake_at(&self) -> Time {
        match &self.state {
            State::Leader(leader) => leader.next_heartbeat,
            _ => self.election.unwrap_or_default(),
        }
    }

    /// Time has passed.
    pub fn tick(&mut self, now: Time) {
        self.now = now;
        if let State::Leader(leader) = &mut self.state {
            if now < leader.next_heartbeat {
                return;
            }
            leader.next_heartbeat = now + self.config.heartbeat_interval;
            leader.broadcast = true;
            // A leader that nobody answers cannot do anything useful. If it steps down, its
            // clients will look for a better one.
            let timeout = self.config.leader_timeout;
            let recent = |follower: &&Progress| now < follower.heard + timeout;
            let reachable = 1 + leader.followers.values().filter(recent).count();
            if reachable < self.config.majority() {
                self.follow(None);
            }
            return;
        }
        match self.election {
            // After a start, give the leader a chance to say hello.
            None => self.restart_election_timer(),
            Some(time) if now >= time => self.campaign(),
            Some(_) => {}
        }
    }

    /// Adds a command to the log. If it is committed, it will be part of an [`Output`] with the
    /// position that is returned here. If something else is committed at that index, the
    /// command is lost for good.
    pub fn propose(&mut self, command: &[u8]) -> Result<Position, Refused> {
        if !matches!(self.state, State::Leader(_)) {
            return Err(Refused::NotLeader(self.leader));
        }
        if self.log.bytes() >= 4 * self.config.max_log_bytes {
            return Err(Refused::Busy);
        }
        Ok(self.append(Some(command)))
    }

    /// Asks for permission to read from the state machine. The number will appear in
    /// [`Output::reads`] as soon as it is certain that the state machine contains every
    /// command that was committed before this call (`RA-10`).
    pub fn read(&mut self, number: u64) -> Result<(), Refused> {
        let State::Leader(leader) = &mut self.state else {
            return Err(Refused::NotLeader(self.leader));
        };
        // The round that is about to begin. Answers to earlier ones prove nothing: they may
        // have been sent before a new leader was elected.
        leader.reads.push_back((number, leader.round + 1));
        leader.broadcast = true;
        Ok(())
    }

    /// A message has arrived. Messages may be lost, delayed, reordered and duplicated.
    pub fn receive(&mut self, now: Time, from: NodeId, message: Message) {
        self.now = now;
        if from == self.config.id || !self.config.members.contains(&from) {
            return;
        }
        let Message { term, body } = message;
        if term > self.vote.term {
            self.vote = Vote {
                term,
                candidate: None,
            };
            self.output.write.vote = Some(self.vote);
            self.follow(None);
        } else if term < self.vote.term {
            match body {
                Body::PreVote { .. }
                | Body::RequestVote { .. }
                | Body::Append { .. }
                | Body::Chunk { .. } => {
                    self.send(from, Body::Outdated);
                    return;
                }
                _ if self.config.has(Bug::TrustOldAnswers) => {}
                _ => return,
            }
        }

        match body {
            // The new term is all there is to learn from this.
            Body::Outdated => {}
            Body::PreVote { last } => {
                let leader_is_alive = match self.state {
                    State::Leader(_) => true,
                    _ => {
                        self.leader.is_some()
                            && self.now < self.heard + self.config.election_timeout
                    }
                };
                let granted = !leader_is_alive && self.is_complete(last);
                self.send(from, Body::PreVoteReply { granted });
            }
            Body::RequestVote { last } => self.vote_for(from, last),
            Body::PreVoteReply { granted } => {
                if granted
                    && let State::PreCandidate(votes) = &mut self.state
                    && votes.add(from, &self.config)
                {
                    self.run_for_leader();
                }
            }
            Body::Vote { granted } => {
                if granted
                    && let State::Candidate(votes) = &mut self.state
                    && votes.add(from, &self.config)
                {
                    self.lead();
                }
            }
            Body::Append {
                round,
                previous,
                commit,
                entries,
            } => {
                self.obey(from);
                self.append_from_leader(from, round, previous, commit, entries);
            }
            Body::Chunk {
                round,
                snapshot,
                position,
                offset,
                data,
                end,
            } => {
                self.obey(from);
                let reply = self.receive_chunk(round, snapshot, position, offset, &data, end);
                self.send(from, reply);
            }
            Body::Accepted { round, matched } => {
                if let Some(follower) = self.answer_of(from, round) {
                    follower.0.accepted(matched, follower.1.base().index);
                    self.advance_commit();
                }
            }
            Body::Rejected {
                round,
                previous,
                hint,
            } => {
                if let Some(follower) = self.answer_of(from, round) {
                    go_back(follower.0, follower.1, previous, hint);
                }
            }
            Body::ChunkReceived {
                round,
                snapshot,
                offset,
            } => {
                if let Some((follower, _)) = self.answer_of(from, round)
                    && let Mode::Snapshot(Some(transfer)) = &mut follower.mode
                    && transfer.number == snapshot
                    && offset != transfer.offset
                {
                    transfer.offset = offset.min(transfer.snapshot.data.len() as u64);
                    transfer.waiting = false;
                }
            }
        }
    }

    /// Returns what has to be done now, or `None` if there is nothing.
    ///
    /// By calling this method again, the caller says that it has done *everything* in the
    /// previous output, and that `write` is durable if it had to be. If something goes wrong,
    /// the caller must drop the `Raft` and create a new one from what is on the disk.
    ///
    /// It is a good idea to handle several events before calling this. They will then share
    /// one write to the disk.
    pub fn take_output(&mut self) -> Option<Output> {
        // Whatever was in the previous output is durable now, so it counts.
        self.advance_commit();
        self.discard_old_entries();
        self.replicate();
        self.confirm_reads();

        let mut output = mem::take(&mut self.output);
        let write = &mut output.write;
        if self.unsaved <= self.log.last().index {
            write.entries = self.log.from(self.unsaved).to_vec();
            self.unsaved = self.log.last().index + 1;
        }
        write.must_sync = write.vote.is_some()
            || write.snapshot.is_some()
            || write.truncate.is_some()
            || !write.entries.is_empty();
        if self.config.has(Bug::NoSync) {
            write.must_sync = false;
        }
        if self.config.has(Bug::SendBeforeWrite) && !output.messages.is_empty() {
            let messages = mem::take(&mut output.messages);
            self.unsaved -= output.write.entries.len() as u64;
            output.write.entries.clear();
            self.output = output;
            return Some(Output {
                messages,
                ..Output::default()
            });
        }
        if self.applied < self.commit {
            let count = (self.commit - self.applied) as usize;
            output.committed = self.log.from(self.applied + 1)[..count].to_vec();
            self.applied = self.commit;
        }
        (output != Output::default()).then_some(output)
    }

    /// Provides the state after all entries in the output that wanted a snapshot, for
    /// followers that are too far behind.
    pub fn provide_snapshot(&mut self, snapshot: &Snapshot) {
        let State::Leader(leader) = &mut self.state else {
            return;
        };
        leader.snapshots += 1;
        for follower in leader.followers.values_mut() {
            if let Mode::Snapshot(transfer @ None) = &mut follower.mode {
                *transfer = Some(Transfer {
                    number: leader.snapshots,
                    snapshot: snapshot.clone(),
                    offset: 0,
                    waiting: false,
                });
            }
        }
    }

    fn send(&mut self, to: NodeId, body: Body) {
        let term = self.vote.term;
        self.output.messages.push((to, Message { term, body }));
    }

    fn restart_election_timer(&mut self) {
        let shortest = self.config.election_timeout;
        let extra = self.rng.below(shortest.as_micros() as u64 + 1);
        self.election = Some(self.now + shortest + std::time::Duration::from_micros(extra));
    }

    /// Becomes a follower in the current term.
    fn follow(&mut self, leader: Option<NodeId>) {
        let previous = mem::replace(&mut self.state, State::Follower);
        if let State::Leader(previous) = previous {
            let failed = previous.reads.into_iter().map(|(number, _)| number);
            self.output.failed_reads.extend(failed);
            self.election = None;
        }
        self.leader = leader;
        if self.election.is_none() {
            self.restart_election_timer();
        }
    }

    /// Accepts the sender of a message as the leader of the current term.
    fn obey(&mut self, leader: NodeId) {
        assert!(
            !matches!(self.state, State::Leader(_)),
            "RA-1 is broken: term {} has two leaders, {leader} and {}",
            self.vote.term,
            self.config.id
        );
        self.follow(Some(leader));
        self.heard = self.now;
        self.restart_election_timer();
    }

    /// Asks the others whether they would vote for this member. Without this question, a
    /// member that was cut off would come back with a high term and disturb a leader that is
    /// doing well.
    fn campaign(&mut self) {
        self.leader = None;
        self.restart_election_timer();
        let mut votes = Votes::default();
        let enough = votes.add(self.config.id, &self.config);
        self.state = State::PreCandidate(votes);
        if enough {
            self.run_for_leader();
            return;
        }
        let last = self.log.last();
        self.send_to_others(&Body::PreVote { last });
    }

    fn run_for_leader(&mut self) {
        self.vote = Vote {
            term: self.vote.term + 1,
            candidate: Some(self.config.id),
        };
        self.output.write.vote = Some(self.vote);
        self.restart_election_timer();
        // This vote is not on the disk yet. But nobody else will vote before they receive the
        // request, and it is sent only after the vote has been stored.
        let mut votes = Votes::default();
        let enough = votes.add(self.config.id, &self.config);
        self.state = State::Candidate(votes);
        if enough {
            self.lead();
            return;
        }
        let last = self.log.last();
        self.send_to_others(&Body::RequestVote { last });
    }

    fn send_to_others(&mut self, body: &Body) {
        let others: Vec<_> = self.config.others().collect();
        for other in others {
            self.send(other, body.clone());
        }
    }

    fn vote_for(&mut self, candidate: NodeId, last: Position) {
        let free = self.vote.candidate.is_none_or(|chosen| chosen == candidate);
        let granted = (free || self.config.has(Bug::VoteTwice)) && self.is_complete(last);
        if granted {
            if self.vote.candidate.is_none() {
                self.vote.candidate = Some(candidate);
                self.output.write.vote = Some(self.vote);
            }
            self.restart_election_timer();
        }
        self.send(candidate, Body::Vote { granted });
    }

    /// Whether a candidate whose log ends here has at least as much as this member.
    ///
    /// A committed entry is on a majority of the disks. If all these members refuse to vote for
    /// anybody without it, every new leader has it (`RA-4`).
    fn is_complete(&self, last: Position) -> bool {
        last >= self.log.last() || self.config.has(Bug::VoteForOldLogs)
    }

    fn lead(&mut self) {
        self.leader = Some(self.config.id);
        let next = self.log.last().index + 1;
        let followers = self.config.others();
        self.state = State::Leader(Leader {
            followers: followers
                .map(|id| (id, Progress::new(next, self.now)))
                .collect(),
            round: 0,
            broadcast: true,
            next_heartbeat: self.now + self.config.heartbeat_interval,
            first: next,
            reads: VecDeque::new(),
            snapshots: 0,
        });
        // Entries of earlier terms can only be committed along with one of this term
        // (`RA-8`). So do not wait for the first command.
        self.append(None);
    }

    fn append(&mut self, command: Option<&[u8]>) -> Position {
        let position = Position {
            term: self.vote.term,
            index: self.log.last().index + 1,
        };
        self.log.push(Entry {
            position,
            command: command.map(Into::into),
        });
        position
    }

    fn append_from_leader(
        &mut self,
        from: NodeId,
        round: u64,
        previous: Position,
        commit: u64,
        entries: Vec<Entry>,
    ) {
        // Everything before the base is committed, so the leader has the same there.
        let fits = previous.index < self.log.base().index
            || self.log.term_at(previous.index) == Some(previous.term);
        let ignore = self.config.has(Bug::SkipLogCheck) && previous.index <= self.log.last().index;
        if !fits && !ignore {
            let hint = self.log.last_not_after(Position {
                term: previous.term,
                index: previous.index.saturating_sub(1),
            });
            let body = Body::Rejected {
                round,
                previous: previous.index,
                hint: hint.unwrap_or(self.log.base()),
            };
            self.send(from, body);
            return;
        }

        let matched = previous.index + entries.len() as u64;
        for entry in entries {
            let Position { term, index } = entry.position;
            if index <= self.log.base().index {
                continue;
            }
            // An old message may arrive late. If its entries are here already, then what
            // follows them must stay: this member may have promised that it has it.
            if self.log.term_at(index) == Some(term) && !self.config.has(Bug::TruncateAlways) {
                continue;
            }
            if index <= self.log.last().index {
                assert!(
                    index > self.commit || self.config.has(Bug::TruncateAlways),
                    "RA-4 is broken: {} has to remove the committed entry {index}",
                    self.config.id
                );
                self.truncate(index);
            }
            self.log.push(entry);
        }
        // Not everything in this log is confirmed: what comes after `matched` may be the
        // work of an earlier leader.
        let confirmed = if self.config.has(Bug::CommitUnconfirmed) {
            self.log.last().index
        } else {
            matched
        };
        self.commit = self.commit.max(commit.min(confirmed));
        self.send(from, Body::Accepted { round, matched });
    }

    /// Removes all entries from this index on.
    fn truncate(&mut self, index: u64) {
        self.log.truncate(index);
        if index < self.unsaved {
            let write = &mut self.output.write;
            write.truncate = Some(write.truncate.map_or(index, |other| other.min(index)));
            self.unsaved = index;
        }
    }

    /// Returns the reply.
    fn receive_chunk(
        &mut self,
        round: u64,
        snapshot: u64,
        position: Position,
        offset: u64,
        data: &[u8],
        end: bool,
    ) -> Body {
        if position.index <= self.commit {
            // Nothing in it is new.
            self.incoming = None;
            let matched = position.index;
            return Body::Accepted { round, matched };
        }
        let from = (self.vote.term, snapshot);
        let incoming = match &mut self.incoming {
            Some(incoming) if incoming.from == from => incoming,
            other => other.insert(Incoming {
                from,
                position,
                data: Vec::new(),
            }),
        };
        if offset == incoming.data.len() as u64 {
            incoming.data.extend_from_slice(data);
            if end && let Some(incoming) = self.incoming.take() {
                self.install(incoming.position, incoming.data);
                let matched = position.index;
                return Body::Accepted { round, matched };
            }
        }
        let offset = self.incoming.as_ref().map_or(0, |i| i.data.len() as u64);
        Body::ChunkReceived {
            round,
            snapshot,
            offset,
        }
    }

    /// Replaces the state by a snapshot from the leader.
    fn install(&mut self, position: Position, data: Vec<u8>) {
        // If the log contains the position, then what follows may be promised already. If not,
        // nothing in the log is needed: what is committed is part of the snapshot.
        let fits = self.log.term_at(position.index) == Some(position.term)
            || self.config.has(Bug::KeepWrongLog);
        if !fits {
            self.truncate(self.log.base().index + 1);
        }
        self.log.forget(position);
        self.unsaved = self.unsaved.max(position.index + 1);
        self.commit = position.index;
        self.applied = position.index;
        self.output.write.base = Some(position);
        self.output.write.snapshot = Some(Snapshot {
            position,
            data: data.into(),
        });
    }

    /// Notes that a follower has answered. Returns what is known about it, and the log.
    fn answer_of(&mut self, from: NodeId, round: u64) -> Option<(&mut Progress, &Log)> {
        let State::Leader(leader) = &mut self.state else {
            return None;
        };
        let follower = leader.followers.get_mut(&from)?;
        follower.heard = self.now;
        follower.round = follower.round.max(round);
        Some((follower, &self.log))
    }

    /// As the leader, finds out which entries are on a majority of the disks.
    fn advance_commit(&mut self) {
        let State::Leader(leader) = &self.state else {
            return;
        };
        let mine = self.unsaved - 1;
        let matched = leader.followers.values().map(|follower| follower.matched);
        let index = reached_by_majority(matched, mine, &self.config);
        // An entry of an earlier term can be on a majority of the disks and still be replaced
        // by a later leader. Only an entry of the current term settles the matter, for itself
        // and for everything before it (`RA-8`).
        let mine = index >= leader.first || self.config.has(Bug::CommitOldTerms);
        if index > self.commit && mine {
            self.commit = index;
        }
    }

    /// Keeps the log small. All applied entries can go, because their effect is in the state.
    fn discard_old_entries(&mut self) {
        if self.log.bytes() <= self.config.max_log_bytes {
            return;
        }
        let half = self.config.max_log_bytes / 2;
        let cut = self.log.cut_to_size(half, self.applied);
        if cut > self.log.base() {
            self.log.forget(cut);
            self.output.write.base = Some(cut);
        }
    }

    /// As the leader, sends to every follower what it needs next.
    fn replicate(&mut self) {
        let State::Leader(leader) = &mut self.state else {
            return;
        };
        let everybody = mem::take(&mut leader.broadcast);
        leader.round += u64::from(everybody);
        let context = Context {
            term: self.vote.term,
            round: leader.round,
            commit: self.commit,
            log: &self.log,
            config: &self.config,
        };
        for (&id, follower) in &mut leader.followers {
            context.send_to(id, follower, everybody, &mut self.output);
        }
    }

    /// Finds the reads that can be answered now.
    fn confirm_reads(&mut self) {
        let State::Leader(leader) = &mut self.state else {
            return;
        };
        // Until an entry of this term is committed, the leader does not know how much of its
        // log earlier leaders have committed.
        if self.commit < leader.first && !self.config.has(Bug::ReadTooEarly) {
            return;
        }
        let rounds = leader.followers.values().map(|follower| follower.round);
        let confirmed = reached_by_majority(rounds, leader.round, &self.config);
        while let Some(&(number, round)) = leader.reads.front()
            && (round <= confirmed || self.config.has(Bug::ReadWithoutAsking))
        {
            leader.reads.pop_front();
            self.output.reads.push(number);
        }
    }
}

impl Votes {
    /// Returns whether this member has a majority now.
    fn add(&mut self, voter: NodeId, config: &Config) -> bool {
        self.voters.insert(voter);
        self.count += 1;
        let votes = if config.has(Bug::CountVotesTwice) {
            self.count
        } else {
            self.voters.len()
        };
        votes >= config.majority()
    }
}

/// The largest number that a majority has reached.
fn reached_by_majority(others: impl Iterator<Item = u64>, mine: u64, config: &Config) -> u64 {
    let mut all: Vec<u64> = others.chain([mine]).collect();
    all.sort_unstable();
    all[all.len() - config.majority()]
}

/// A follower does not have the entry before the ones it got. Finds an earlier place to try.
fn go_back(follower: &mut Progress, log: &Log, previous: u64, hint: Position) {
    let new = match follower.mode {
        // The leader waits for the answer to exactly one message.
        Mode::Probe { .. } => previous + 1 == follower.next,
        Mode::Stream => true,
        Mode::Snapshot(_) => false,
    };
    if !new || previous <= follower.matched {
        return;
    }
    // The logs differ after the hint, and may differ before it. In the leader's log, look for
    // the last place that could be the same. This skips a whole term with each message.
    let place = log.last_not_after(hint).map_or(0, |place| place.index);
    follower.next = place.max(follower.matched) + 1;
    follower.mode = Mode::Probe { waiting: false };
}

/// What a leader needs to know to write a message to a follower.
struct Context<'a> {
    term: u64,
    round: u64,
    commit: u64,
    log: &'a Log,
    config: &'a Config,
}

impl Context<'_> {
    /// `needed` means that the follower has to get a message even if there is nothing new.
    fn send_to(&self, id: NodeId, follower: &mut Progress, needed: bool, output: &mut Output) {
        let mut send = |body| {
            let term = self.term;
            output.messages.push((id, Message { term, body }));
        };
        let base = self.log.base().index;
        if follower.next <= base && !matches!(follower.mode, Mode::Snapshot(_)) {
            follower.mode = Mode::Snapshot(None);
        }
        match &mut follower.mode {
            Mode::Snapshot(Some(transfer)) => {
                if needed || !transfer.waiting {
                    send(self.chunk(transfer));
                    transfer.waiting = true;
                }
            }
            Mode::Snapshot(None) => {
                output.wants_snapshot = true;
                if needed {
                    // Stay in touch until the snapshot is ready.
                    send(self.heartbeat(base + 1));
                }
            }
            Mode::Probe { waiting } => {
                if needed || !*waiting {
                    send(self.append(follower.next));
                    *waiting = true;
                }
            }
            Mode::Stream => {
                let window = follower.matched + self.config.max_in_flight.max(1);
                let end = self.log.last().index.min(window);
                let mut sent = false;
                while follower.next <= end {
                    let message = self.append(follower.next);
                    if let Body::Append { entries, .. } = &message {
                        follower.next += entries.len() as u64;
                    }
                    send(message);
                    sent = true;
                }
                if needed && !sent {
                    send(self.heartbeat(follower.next));
                }
            }
        }
    }

    /// A message that only says that the leader is alive, and what is committed.
    fn heartbeat(&self, next: u64) -> Body {
        self.append_message(next, Vec::new())
    }

    /// A message with the entries from `next` on, as many as fit, but at least one if there is
    /// any.
    fn append(&self, next: u64) -> Body {
        let max_bytes = self.config.max_append_bytes;
        let mut bytes = 0;
        let fitting = self.log.from(next).iter().take_while(|entry| {
            let first = bytes == 0;
            bytes += 1 + entry.command.as_ref().map_or(0, |command| command.len());
            first || bytes <= max_bytes
        });
        self.append_message(next, fitting.cloned().collect())
    }

    fn append_message(&self, next: u64, entries: Vec<Entry>) -> Body {
        Body::Append {
            round: self.round,
            previous: Position {
                // The caller has checked that this entry still exists.
                term: self.log.term_at(next - 1).unwrap_or_default(),
                index: next - 1,
            },
            commit: self.commit,
            entries,
        }
    }

    fn chunk(&self, transfer: &Transfer) -> Body {
        let data = &transfer.snapshot.data;
        let start = (transfer.offset as usize).min(data.len());
        let end = data.len().min(start + self.config.chunk_bytes.max(1));
        Body::Chunk {
            round: self.round,
            snapshot: transfer.number,
            position: transfer.snapshot.position,
            offset: start as u64,
            data: data[start..end].to_vec(),
            end: end == data.len(),
        }
    }
}
