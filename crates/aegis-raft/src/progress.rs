//! What a leader knows about its followers.

use std::sync::Arc;

use aegis_env::Time;

use crate::log::Position;

/// The complete state of the state machine at some point of the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The last entry whose effect is contained.
    pub position: Position,
    /// The state, in a format that only the state machine knows.
    pub data: Arc<[u8]>,
}

/// How far a follower is.
#[derive(Clone, Debug)]
pub(crate) struct Progress {
    /// The follower is known to have the same log as the leader up to this index, on disk.
    pub(crate) matched: u64,
    /// The next entry to send. This is a guess: a wrong one costs time, but does no harm.
    pub(crate) next: u64,
    pub(crate) mode: Mode,
    /// When the last answer came.
    pub(crate) heard: Time,
    /// The latest round that the follower has answered.
    pub(crate) round: u64,
}

#[derive(Clone, Debug)]
pub(crate) enum Mode {
    /// The leader does not know where the two logs begin to differ. It sends one message and
    /// waits for the answer.
    Probe { waiting: bool },
    /// The logs are the same up to `next`. Entries are sent without waiting for answers.
    Stream,
    /// The follower needs entries that the leader no longer has.
    Snapshot(Option<Transfer>),
}

/// A snapshot on its way to a follower.
#[derive(Clone, Debug)]
pub(crate) struct Transfer {
    pub(crate) number: u64,
    pub(crate) snapshot: Snapshot,
    /// The follower has everything before this.
    pub(crate) offset: u64,
    /// The part at `offset` has been sent.
    pub(crate) waiting: bool,
}

impl Progress {
    /// What a new leader assumes. It starts at the end of its log and goes back if necessary.
    pub(crate) fn new(next: u64, now: Time) -> Self {
        Self {
            matched: 0,
            next,
            mode: Mode::Probe { waiting: false },
            heard: now,
            round: 0,
        }
    }

    /// The follower has the same log up to this index.
    pub(crate) fn accepted(&mut self, matched: u64, base: u64) {
        self.matched = self.matched.max(matched);
        match &self.mode {
            Mode::Stream => self.next = self.next.max(self.matched + 1),
            Mode::Snapshot(transfer) if self.matched < base => {
                // If the snapshot has arrived, it is too old by now, and another one is needed.
                // If not, this is the answer to an old message.
                let position = transfer.as_ref().map(|t| t.snapshot.position.index);
                if position.is_some_and(|index| self.matched >= index) {
                    self.mode = Mode::Snapshot(None);
                }
            }
            Mode::Probe { .. } | Mode::Snapshot(_) => {
                self.next = self.matched + 1;
                self.mode = Mode::Stream;
            }
        }
    }
}
