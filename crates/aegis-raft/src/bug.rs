//! Safety rules that tests can switch off.

/// A mistake that people really make when they implement Raft.
///
/// Tests plant one of these and then check that somebody notices. The switch exists only with
/// the feature `planted-bugs`, which real servers do not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    not(feature = "planted-bugs"),
    expect(unreachable_pub, reason = "public only with the feature")
)]
pub enum Bug {
    /// Exactly half of the members count as a majority.
    SmallMajority,
    /// A member votes for everybody who asks.
    VoteTwice,
    /// Two copies of the same vote count twice.
    CountVotesTwice,
    /// A member votes for candidates with an outdated log.
    VoteForOldLogs,
    /// A leader counts copies of entries from earlier terms (figure 8 of the Raft paper).
    CommitOldTerms,
    /// A follower commits everything it has, and not only what the leader has confirmed.
    CommitUnconfirmed,
    /// A follower removes all entries after the new ones, even if they are not in conflict.
    TruncateAlways,
    /// A follower does not check whether its log fits to the new entries.
    SkipLogCheck,
    /// A leader believes answers that were meant for it in an earlier term.
    TrustOldAnswers,
    /// Nobody waits for the disk.
    NoSync,
    /// Messages are sent before the state they rely on has been stored.
    SendBeforeWrite,
    /// A leader reads without asking whether it still is the leader.
    ReadWithoutAsking,
    /// A new leader reads before it knows what is committed.
    ReadTooEarly,
    /// After installing a snapshot, a follower keeps entries that do not belong to it.
    KeepWrongLog,
}
