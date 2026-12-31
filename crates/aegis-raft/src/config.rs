//! Settings.

use std::collections::BTreeSet;
use std::time::Duration;

use aegis_env::NodeId;

use crate::bug::Bug;

/// The settings of one member of a group.
#[derive(Clone, Debug)]
pub struct Config {
    /// This member.
    pub id: NodeId,
    /// All members, including this one. They can never change.
    pub members: BTreeSet<NodeId>,
    /// A follower that hears nothing from a leader for this long starts an election. The real
    /// time is random, between this and twice as much, so that not all start at once.
    pub election_timeout: Duration,
    /// A leader that cannot reach a majority for this long steps down. Then its clients will
    /// look for another one instead of waiting. This has nothing to do with safety: an old
    /// leader may stay as long as it likes, because it cannot commit or read anything.
    pub leader_timeout: Duration,
    /// How often a leader says that it is still there. This has to be a lot less than
    /// `election_timeout`.
    pub heartbeat_interval: Duration,
    /// The commands in one message have about this many bytes at most, but there is always
    /// room for one.
    pub max_append_bytes: usize,
    /// How many entries a leader sends ahead without an answer.
    pub max_in_flight: u64,
    /// The size of the parts in which a snapshot is sent.
    pub chunk_bytes: usize,
    /// If the log gets larger than this, its older half is discarded. If it is four times as
    /// large, because its entries cannot be committed, the leader accepts no more commands.
    pub max_log_bytes: usize,
    /// A safety rule to break, to see whether the tests notice.
    #[cfg(feature = "planted-bugs")]
    pub bug: Option<Bug>,
}

impl Config {
    /// Settings that suit a local network.
    pub fn new(id: NodeId, members: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            id,
            members: members.into_iter().collect(),
            election_timeout: Duration::from_millis(500),
            leader_timeout: Duration::from_millis(500),
            heartbeat_interval: Duration::from_millis(100),
            max_append_bytes: 256 << 10,
            max_in_flight: 4096,
            chunk_bytes: 256 << 10,
            max_log_bytes: 16 << 20,
            #[cfg(feature = "planted-bugs")]
            bug: None,
        }
    }

    pub(crate) fn others(&self) -> impl Iterator<Item = NodeId> {
        let others = self.members.iter().copied();
        others.filter(|&member| member != self.id)
    }

    /// The smallest number of members that is more than half. Two groups of this size always
    /// have a member in common.
    pub(crate) fn majority(&self) -> usize {
        let everybody = self.members.len();
        if self.has(Bug::SmallMajority) {
            return (everybody / 2).max(1);
        }
        everybody / 2 + 1
    }

    /// Whether a certain rule is to be broken. Always `false` in a real server.
    #[cfg(feature = "planted-bugs")]
    pub(crate) fn has(&self, bug: Bug) -> bool {
        self.bug == Some(bug)
    }

    #[cfg(not(feature = "planted-bugs"))]
    #[expect(clippy::unused_self, reason = "must look like the other version")]
    pub(crate) fn has(&self, _: Bug) -> bool {
        false
    }
}
