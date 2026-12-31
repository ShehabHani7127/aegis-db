//! Checks the safety rules of Raft from the outside, by looking at all servers at once.

use std::collections::BTreeMap;
use std::ops::AddAssign;

use aegis_env::NodeId;
use aegis_raft::{Position, Raft, Role};

/// What was seen so far, over the whole run.
#[derive(Default)]
pub(crate) struct Rules {
    leaders: BTreeMap<u64, NodeId>,
    /// For each entry that somebody has had: its command, and the term of the entry before.
    entries: BTreeMap<Position, (u64, u64)>,
    /// The term of each committed entry, and the term in which somebody first knew it.
    committed: BTreeMap<u64, (u64, u64)>,
    /// The fingerprint of the state after each entry.
    states: BTreeMap<u64, u64>,
    servers: BTreeMap<NodeId, Seen>,
    rivals: bool,
    pub(crate) counts: Counts,
}

/// How a server looked after the last event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Seen {
    life: u64,
    term: u64,
    role: Role,
    base: Position,
    last: Position,
    commit: u64,
    applied: u64,
}

/// Shows whether the interesting things really happened.
#[derive(Clone, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) leaders: u64,
    pub(crate) committed: u64,
    /// How often a follower had to remove entries.
    pub(crate) conflicts: u64,
    pub(crate) snapshots: u64,
    /// How often leaders have stepped down because they could not reach a majority.
    pub(crate) step_downs: u64,
    /// How often a new leader was elected while the old one did not know it yet.
    pub(crate) rivals: u64,
}

impl AddAssign<&Self> for Counts {
    fn add_assign(&mut self, other: &Self) {
        self.leaders += other.leaders;
        self.committed += other.committed;
        self.conflicts += other.conflicts;
        self.snapshots += other.snapshots;
        self.step_downs += other.step_downs;
        self.rivals += other.rivals;
    }
}

impl Rules {
    /// Looks at a server after something may have changed. `life` is different after each
    /// restart. `state` returns the fingerprint of the state after `applied` entries.
    pub(crate) fn check(&mut self, life: u64, raft: &Raft, applied: u64, state: impl Fn() -> u64) {
        let id = raft.id();
        let log = raft.log();
        let new = Seen {
            life,
            term: raft.term(),
            role: raft.role(),
            base: log.base(),
            last: log.last(),
            commit: raft.commit(),
            applied,
        };
        let old = self.servers.insert(id, new);
        if old == Some(new) {
            return;
        }
        // After a restart, a server may have forgotten what it had not promised yet.
        let old = old.filter(|old| old.life == life);

        assert!(
            new.applied <= new.commit
                && raft.applied() <= new.commit
                && new.base.index <= raft.applied()
                && new.commit <= new.last.index,
            "RA-9: {id} is {new:?}"
        );
        if let Some(old) = old {
            assert!(old.term <= new.term, "RA-7: the term of {id} goes back");
            assert!(
                old.commit <= new.commit && old.applied <= new.applied,
                "RA-9: {id} goes back from {old:?} to {new:?}"
            );
            self.count(old, new, raft);
        }

        // Only entries after the last one that is known to be in this log are new to us.
        let known = old.map(|old| old.last).filter(|last| {
            last.index >= new.base.index && log.term_at(last.index) == Some(last.term)
        });
        let known = known.map_or(new.base.index, |last| last.index);
        for entry in log.from(known + 1) {
            let previous = log.term_at(entry.position.index - 1).unwrap();
            let command = entry.command.as_deref().map_or(0, aegis_env::hash64);
            let first = self.entries.entry(entry.position);
            let first = *first.or_insert((command, previous));
            assert_eq!(
                first,
                (command, previous),
                "RA-3: {id} at {:?}",
                entry.position
            );
        }

        if new.role == Role::Leader {
            let first = self.leaders.entry(new.term).or_insert_with(|| {
                self.counts.leaders += 1;
                id
            });
            assert_eq!(*first, id, "RA-1: two leaders in term {}", new.term);
            match old.filter(|old| old.role == Role::Leader && old.term == new.term) {
                Some(old) => assert!(
                    old.last.index < new.base.index
                        || log.term_at(old.last.index) == Some(old.last.term),
                    "RA-2: leader {id} has lost {:?}",
                    old.last
                ),
                None => self.check_completeness(id, raft),
            }
            if old.is_some_and(|old| old.commit < new.commit) {
                let term = log.term_at(new.commit);
                assert_eq!(term, Some(new.term), "RA-8: {id} commits {}", new.commit);
            }
        }

        let first = old.map_or(new.base.index, |old| old.commit + 1);
        for index in first.max(new.base.index).max(1)..=new.commit {
            let term = log.term_at(index).unwrap();
            let (committed, _) = *self.committed.entry(index).or_insert_with(|| {
                self.counts.committed += 1;
                (term, new.term)
            });
            assert_eq!(committed, term, "RA-5: {id} commits another entry {index}");
        }
        if old.map(|old| old.applied) != Some(new.applied) {
            let state = state();
            let first = *self.states.entry(new.applied).or_insert(state);
            assert_eq!(
                first, state,
                "RA-5: the state of {id} after {}",
                new.applied
            );
        }
    }

    /// Looks at what the leaders believe. It is what the followers have promised, so it must be
    /// true.
    pub(crate) fn check_leaders<'a>(&mut self, servers: impl Iterator<Item = &'a Raft> + Clone) {
        let mut leaders = 0;
        for leader in servers.clone().filter(|raft| raft.role() == Role::Leader) {
            leaders += 1;
            for follower in servers.clone() {
                check_promise(leader, follower);
            }
        }
        self.counts.rivals += u64::from(leaders > 1 && !self.rivals);
        self.rivals = leaders > 1;
    }

    /// `RA-4`: a new leader has everything that was committed in earlier terms.
    fn check_completeness(&self, id: NodeId, raft: &Raft) {
        let log = raft.log();
        for (&index, &(term, known)) in self.committed.range(log.base().index.max(1)..) {
            assert!(
                known >= raft.term() || log.term_at(index) == Some(term),
                "RA-4: leader {id} of term {} does not have entry {index} of term {term}",
                raft.term()
            );
        }
    }

    fn count(&mut self, old: Seen, new: Seen, raft: &Raft) {
        if new.base.index > old.last.index && new.base.index > old.commit {
            self.counts.snapshots += 1;
        } else if raft.log().term_at(old.last.index) != Some(old.last.term)
            && old.last.index > new.base.index
        {
            self.counts.conflicts += 1;
        }
        if old.role == Role::Leader && new.role != Role::Leader && old.term == new.term {
            self.counts.step_downs += 1;
        }
    }

    /// The end of the history that all servers agree on.
    pub(crate) fn last_committed(&self) -> u64 {
        self.committed
            .last_key_value()
            .map_or(0, |(&index, _)| index)
    }
}

/// `RA-6`: a follower still has what it once said it has.
fn check_promise(leader: &Raft, follower: &Raft) {
    let Some(matched) = leader.matched(follower.id()).filter(|&index| index > 0) else {
        return;
    };
    let (term, id) = (leader.term(), follower.id());
    assert!(
        follower.term() >= term,
        "RA-6: {id} has forgotten term {term}"
    );
    if follower.term() > term {
        // It has moved on, and another leader may have told it to change its log.
        return;
    }
    let (mine, theirs) = (leader.log(), follower.log());
    // What is before a base is committed, and the same everywhere.
    let gone = matched < mine.base().index || matched < theirs.base().index;
    let same = theirs
        .term_at(matched)
        .is_some_and(|t| mine.term_at(matched) == Some(t));
    assert!(
        same || gone && matched <= theirs.last().index,
        "RA-6: the leader of term {term} believes that {id} has entry {matched}"
    );
}
