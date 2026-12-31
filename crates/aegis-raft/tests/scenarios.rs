//! Situations that are known to be dangerous, step by step. `aegis-cluster` tests the same code
//! with random ones.
#![allow(clippy::unwrap_used, reason = "tests with helper functions")]

mod group;

use std::cell::RefCell;
use std::collections::BTreeSet;

use aegis_raft::{Body, Config, Message, Position, Raft, Refused, Role, Stored, Vote};
use group::{Group, TIMEOUT, node, same};

const ALL: [usize; 5] = [0, 1, 2, 3, 4];

fn at(term: u64, index: u64) -> Position {
    Position { term, index }
}

#[test]
fn a_command_reaches_everybody() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    let position = group.propose(0, b'x');
    assert_eq!(position, at(1, 2), "the leader's first entry is its own");
    group.work(0);
    group.deliver(&ALL);
    assert_eq!(group.members[0].state, b"x");
    // The others learn from the next message that it is committed.
    group.heartbeat(0);
    group.deliver(&ALL);
    for member in &group.members {
        assert_eq!(member.state, b"x");
        assert_eq!(member.raft.leader(), Some(node(0)));
        assert_eq!(member.disk.vote.term, 1);
    }
    assert_eq!(
        group.raft(1).propose(b"y"),
        Err(Refused::NotLeader(Some(node(0))))
    );
    assert_eq!(
        group.raft(1).read(1),
        Err(Refused::NotLeader(Some(node(0))))
    );
}

#[test]
fn a_single_member_waits_only_for_its_own_disk() {
    let mut raft = Raft::new(
        Config::new(node(0), [node(0)]),
        Stored::default(),
        aegis_env::Rng::from_seed(1),
    )
    .unwrap();
    raft.tick(aegis_env::Time::default());
    let later = raft.wake_at();
    raft.tick(later);
    assert_eq!(raft.role(), Role::Leader);
    raft.propose(b"x").unwrap();
    let first = raft.take_output().unwrap();
    assert!(first.write.must_sync);
    assert_eq!(first.write.entries.len(), 2);
    assert_eq!(first.committed, [], "it is not on the disk yet");
    assert_eq!(raft.commit(), 0);
    let second = raft.take_output().unwrap();
    assert!(!second.write.must_sync);
    assert_eq!(second.committed.len(), 2);
    assert_eq!(raft.take_output(), None);
}

/// `RA-1`, `RA-7`: a vote survives a crash.
#[test]
fn nobody_votes_twice_in_a_term() {
    let mut group = Group::new(3);
    let request = |last| Message {
        term: 5,
        body: Body::RequestVote { last },
    };
    let answers = |group: &mut Group| -> Vec<bool> {
        let answers = group.intercept(|_, _, _| true).into_iter();
        let granted = |(_, _, message): (_, _, Message)| match message.body {
            Body::Vote { granted } => granted,
            other => panic!("{other:?}"),
        };
        answers.map(granted).collect()
    };
    group.receive(1, 0, request(at(0, 0)));
    assert_eq!(answers(&mut group), [true]);
    let vote = Vote {
        term: 5,
        candidate: Some(node(1)),
    };
    assert_eq!(group.members[0].disk.vote, vote);
    group.receive(2, 0, request(at(4, 9)));
    group.restart(0);
    group.receive(2, 0, request(at(4, 9)));
    // The same candidate may ask again: the first answer may be lost.
    group.receive(1, 0, request(at(0, 0)));
    assert_eq!(answers(&mut group), [false, false, true]);
}

#[test]
fn a_vote_that_arrives_twice_counts_once() {
    let mut group = Group::new(5);
    group.wait(2 * TIMEOUT);
    group.tick(0);
    for id in [1, 2] {
        let body = Body::PreVoteReply { granted: true };
        group.receive(id, 0, Message { term: 0, body });
    }
    assert_eq!(group.raft(0).role(), Role::Candidate);
    let body = Body::Vote { granted: true };
    let vote = Message { term: 1, body };
    group.receive(1, 0, vote.clone());
    group.receive(1, 0, vote.clone());
    assert_eq!(group.raft(0).role(), Role::Candidate);
    group.receive(2, 0, vote);
    assert_eq!(group.raft(0).role(), Role::Leader);
}

/// A member can lead twice, and its followers can lose entries in between.
#[test]
fn an_answer_from_an_earlier_term_counts_for_nothing() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    // Member 1 accepts three entries, but its answer takes very long.
    for command in 1..=3 {
        group.propose(0, command);
    }
    group.work(0);
    let to_1 = group.intercept(|_, to, _| to == 1);
    group.network.clear();
    for (from, to, message) in to_1 {
        group.receive(from, to, message);
    }
    let late = group.intercept(|from, _, _| from == 1);
    // Meanwhile there is an election, and member 0 leads again. Others could have replaced the
    // log of member 1 in the meantime, so the leader has to ask anew.
    group.elect(0, &[0, 2]);
    let accepted = |index: u64| {
        late.iter().any(|(_, _, message)| {
        matches!(message.body, Body::Accepted { matched, .. } if matched == index)
    })
    };
    assert!(accepted(4));
    group.network.clear();
    assert_eq!(group.raft(0).log().last(), at(2, 5));
    for (from, to, message) in late {
        group.receive(from, to, message);
    }
    group.propose(0, 4);
    group.work(0);
    let next = group.intercept(|_, to, _| to == 1);
    assert_eq!(
        next.len(),
        0,
        "the leader still waits for the first answer of this term"
    );
}

/// Without the extra question, a member that was cut off would come back with a high term and
/// force the leader to step down.
#[test]
fn a_member_that_was_cut_off_does_not_disturb() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    for _ in 0..50 {
        group.heartbeat(0);
        group.tick(2);
        group.deliver(&[0, 1]);
    }
    assert_eq!(group.raft(2).role(), Role::PreCandidate);
    assert_eq!(group.raft(2).term(), 1);
    // It is connected again just when it asks the next time.
    while group.intercept(|from, _, _| from == 2).is_empty() {
        group.heartbeat(0);
        group.deliver(&[0, 1]);
        group.tick(2);
    }
    let last = at(0, 0);
    for term in [1, 1] {
        let body = Body::PreVote { last };
        group.receive(2, 1, Message { term, body });
    }
    group.heartbeat(0);
    group.deliver(&ALL);
    assert_eq!(
        group.roles(),
        [Role::Leader, Role::Follower, Role::Follower]
    );
    assert_eq!(group.raft(0).term(), 1);
}

#[test]
fn a_leader_without_a_majority_steps_down() {
    let mut group = Group::new(5);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    // One follower is not enough.
    group.raft(0).read(7).unwrap();
    for _ in 0..6 {
        group.heartbeat(0);
        group.deliver(&[0, 1]);
    }
    assert_eq!(group.raft(0).role(), Role::Follower);
    assert_eq!(group.raft(0).leader(), None);
    assert_eq!(group.members[0].failed_reads, [7]);
    assert_eq!(group.members[0].reads, []);
}

/// `RA-4`: the vote depends on the log.
#[test]
fn an_outdated_member_cannot_win() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&[0, 1]);
    group.wait(3 * TIMEOUT);
    group.tick(2);
    group.deliver(&ALL);
    assert_eq!(group.raft(2).role(), Role::PreCandidate);
    // It does not even get the vote if it skips the question.
    let body = Body::RequestVote { last: at(0, 0) };
    group.receive(2, 1, Message { term: 9, body });
    let answer = group.intercept(|from, to, _| (from, to) == (1, 2));
    assert_eq!(answer[0].2.body, Body::Vote { granted: false });
}

/// `RA-8`: the situation in figure 8 of the Raft paper.
#[test]
fn an_old_entry_is_not_committed_by_counting() {
    let mut group = Group::with_config(5, |config| config.max_append_bytes = 1);
    // (a) Member 0 leads term 1 and gives its entry to member 1 only.
    group.elect(0, &ALL);
    group.deliver(&[0, 1]);
    // (b) Member 4 leads term 2. Its entry reaches nobody.
    group.elect(4, &[2, 3, 4]);
    group.network.clear();
    // (c) Member 0 leads term 3. Members 2 and 3 refuse its new entry, because they do not have
    // the one before. They get that one, and then the connection breaks.
    group.elect(0, &[0, 1, 2, 3]);
    assert_eq!(group.raft(0).term(), 3);
    let refused = RefCell::new(BTreeSet::new());
    group.deliver_if(|_, to, message| {
        let new = match &message.body {
            Body::Append { entries, .. } => entries.iter().any(|e| e.position.index > 1),
            _ => false,
        };
        to != 4 && (!new || to != 1 && refused.borrow_mut().insert(to))
    });
    for id in 0..4 {
        assert_eq!(group.terms(id)[..2], [0, 1], "{id} has the old entry");
        assert_eq!(group.terms(id).len(), if id == 0 { 3 } else { 2 });
    }
    assert_eq!(group.raft(0).commit(), 0, "a majority is not enough here");
    // (d) That was wise: member 4 can still win, and replaces the entry.
    group.elect(4, &[1, 2, 3, 4]);
    group.deliver(&ALL);
    for id in ALL {
        assert_eq!(group.terms(id)[..2], [0, 2]);
    }
    assert_eq!(group.raft(4).commit(), 2);
}

/// The opposite of the previous one: with an entry of its own, the leader commits both.
#[test]
fn an_old_entry_is_committed_along_with_a_new_one() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.network.clear();
    assert_eq!(group.raft(0).commit(), 0);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    assert_eq!(group.terms(1), [0, 1, 2]);
    assert_eq!(group.raft(0).commit(), 2);
}

/// `RA-6`: a follower has promised that it has the later entries.
#[test]
fn an_old_message_does_not_shorten_the_log() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    let old = group.network.clone();
    group.deliver(&ALL);
    for command in 1..=5 {
        group.propose(0, command);
        group.work(0);
        group.deliver(&ALL);
    }
    for (from, to, message) in old {
        group.receive(from, to, message);
    }
    assert_eq!(group.raft(1).log().last(), at(1, 6));
    assert_eq!(group.raft(2).log().last(), at(1, 6));
}

/// What a follower has beyond the leader's message may be wrong.
#[test]
fn only_confirmed_entries_are_committed() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    // Member 0 adds entries that nobody gets.
    for command in 1..=3 {
        group.propose(0, command);
    }
    group.work(0);
    group.network.clear();
    // Meanwhile, others commit something else.
    group.elect(1, &[1, 2]);
    group.propose(1, 9);
    group.work(1);
    group.deliver(&[1, 2]);
    assert_eq!(group.raft(1).commit(), 3);
    // The first message to member 0 says that 3 entries are committed, but confirms only one.
    let body = Body::Append {
        round: 0,
        previous: at(1, 1),
        commit: 3,
        entries: Vec::new(),
    };
    group.receive(1, 0, Message { term: 2, body });
    assert_eq!(group.raft(0).log().last(), at(1, 4));
    assert_eq!(group.raft(0).commit(), 1);
    group.heartbeat(1);
    group.deliver(&ALL);
    group.heartbeat(1);
    group.deliver(&ALL);
    assert_eq!(group.members[0].state, [9]);
}

/// `RA-3`. A naive leader would go back one entry at a time.
#[test]
fn a_long_difference_is_repaired_quickly() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    for command in 0..200 {
        group.propose(0, command);
    }
    group.work(0);
    group.network.clear();
    group.elect(1, &[1, 2]);
    for command in 0..100 {
        group.propose(1, command);
    }
    group.work(1);
    group.deliver(&[1, 2]);
    group.heartbeat(1);
    let mut messages = 0;
    while !group.network.is_empty() {
        let (from, to, message) = group.network.remove(0);
        messages += usize::from(from == 1 && to == 0);
        group.receive(from, to, message);
    }
    let logs = [0, 1].map(|id| group.members[id].raft.log());
    assert_eq!(logs[0].last(), at(2, 102));
    assert!(same(logs[0], logs[1]));
    assert!(messages <= 4, "it took {messages} messages");
}

/// `RA-10`: the leader has to ask first.
#[test]
fn a_read_needs_a_majority_that_answers_later() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    group.heartbeat(0);
    let earlier = group.intercept(|_, _, _| true);
    group.raft(0).read(1).unwrap();
    group.work(0);
    let later = group.intercept(|_, _, _| true);
    // The answers to a message from before the read prove nothing.
    for (from, to, message) in earlier {
        group.receive(from, to, message);
    }
    group.deliver(&ALL);
    assert_eq!(group.members[0].reads, []);
    for (from, to, message) in later {
        group.receive(from, to, message);
    }
    group.deliver(&ALL);
    assert_eq!(group.members[0].reads, [1]);
}

/// Rounds start again in every term, so an answer from an earlier term must not contain one.
#[test]
fn a_round_of_an_earlier_term_confirms_nothing() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    for _ in 0..20 {
        group.heartbeat(0);
        group.deliver(&ALL);
    }
    // A message of round 21 or later is on its way when member 0 is replaced.
    group.heartbeat(0);
    let old = group.intercept(|_, to, _| to == 1);
    group.network.clear();
    group.elect(2, &[1, 2]);
    group.deliver(&[1, 2]);
    // Member 0 leads again, in term 3. Member 1 has moved on to that term as well.
    group.deliver(&ALL);
    group.heartbeat(2);
    group.deliver(&ALL);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    assert_eq!(group.raft(0).term(), 3);
    for (from, to, message) in old {
        group.receive(from, to, message);
    }
    group.deliver(&ALL);
    group.raft(0).read(1).unwrap();
    group.work(0);
    group.deliver(&[]);
    assert_eq!(group.members[0].reads, [], "nobody has answered this round");
}

/// `RA-10`: a new leader has all committed entries, but does not know which ones they are.
#[test]
fn a_new_leader_does_not_read_too_early() {
    let mut group = Group::new(3);
    group.elect(0, &ALL);
    group.deliver(&ALL);
    group.propose(0, b'x');
    group.work(0);
    group.deliver(&[0, 1]);
    assert_eq!(group.members[0].state, b"x");
    group.elect(1, &[1, 2]);
    group.raft(1).read(1).unwrap();
    // Its followers obey, but cannot take the new entry yet.
    let body = Body::Rejected {
        round: 5,
        previous: 2,
        hint: at(1, 1),
    };
    group.work(1);
    group.network.clear();
    group.receive(2, 1, Message { term: 2, body });
    assert_eq!(group.members[1].state, b"");
    assert_eq!(group.members[1].reads, []);
    group.heartbeat(1);
    group.deliver(&[1, 2]);
    assert_eq!(group.members[1].state, b"x");
    assert_eq!(group.members[1].reads, [1]);
}

fn small_log(config: &mut Config) {
    config.max_log_bytes = 1_000;
    config.chunk_bytes = 10;
}

/// Creates a leader that has discarded what member 2 needs.
fn with_a_follower_far_behind(group: &mut Group) {
    group.elect(0, &ALL);
    group.deliver(&ALL);
    for command in 0..100 {
        group.propose(0, command);
        group.work(0);
        group.deliver(&[0, 1]);
    }
    let log = group.raft(0).log();
    assert!(log.base().index > 50);
    assert!(log.bytes() <= 1_100, "{}", log.bytes());
}

#[test]
fn a_follower_far_behind_gets_a_snapshot() {
    let mut group = Group::with_config(3, small_log);
    with_a_follower_far_behind(&mut group);
    group.heartbeat(0);
    let mut chunks = 0;
    while !group.network.is_empty() {
        let (from, to, message) = group.network.remove(0);
        chunks += usize::from(matches!(message.body, Body::Chunk { .. }));
        group.receive(from, to, message);
    }
    assert_eq!(chunks, 10);
    assert_eq!(group.members[2].state, group.members[0].state);
    // From here on, it goes on as usual.
    group.propose(0, 100);
    group.work(0);
    group.deliver(&ALL);
    group.heartbeat(0);
    group.deliver(&ALL);
    assert_eq!(group.members[2].state, (0..=100).collect::<Vec<u8>>());
    group.restart(2);
    assert_eq!(group.raft(2).log().last(), at(1, 102));
}

#[test]
fn a_snapshot_starts_again_if_the_receiver_does() {
    let mut group = Group::with_config(3, small_log);
    with_a_follower_far_behind(&mut group);
    group.heartbeat(0);
    for round in 0..200 {
        if group.network.is_empty() {
            break;
        }
        let (from, to, message) = group.network.remove(0);
        group.receive(from, to, message);
        if round == 15 {
            assert_eq!(group.members[2].state, b"", "still in the middle of it");
            group.restart(2);
        }
    }
    assert_eq!(group.members[2].state, group.members[0].state);
}

/// The log goes on while a snapshot is sent. If it goes too far, another one is needed.
#[test]
fn a_snapshot_can_be_outdated_when_it_arrives() {
    let mut group = Group::with_config(3, small_log);
    with_a_follower_far_behind(&mut group);
    group.heartbeat(0);
    group.network.retain(|(_, to, _)| *to == 2);
    group.deliver(&[]);
    for command in 100..200 {
        group.propose(0, command);
        group.work(0);
        group.deliver(&[0, 1]);
    }
    group.heartbeat(0);
    group.deliver(&ALL);
    group.heartbeat(0);
    group.deliver(&ALL);
    assert_eq!(group.members[2].state, (0..200).collect::<Vec<u8>>());
}

/// A follower may have entries that contradict the snapshot.
#[test]
fn a_snapshot_replaces_a_wrong_log() {
    let mut group = Group::with_config(3, small_log);
    group.elect(2, &ALL);
    group.deliver(&ALL);
    // Member 2 has a long log that nobody else knows.
    for command in 0..110 {
        group.propose(2, command);
    }
    group.work(2);
    group.network.clear();
    group.elect(0, &[0, 1]);
    group.deliver(&[0, 1]);
    for command in 0..60 {
        group.propose(0, command);
        group.work(0);
        group.deliver(&[0, 1]);
    }
    assert!(group.raft(0).log().base().index > 1);
    assert_eq!(group.raft(2).log().last(), at(1, 111));
    group.heartbeat(0);
    group.deliver(&ALL);
    group.heartbeat(0);
    group.deliver(&ALL);
    assert_eq!(group.members[2].state, (0..60).collect::<Vec<u8>>());
    assert_eq!(group.raft(2).log().last(), at(2, 62));
    let logs = [0, 2].map(|id| group.members[id].raft.log());
    assert!(same(logs[0], logs[1]));
}

#[test]
fn a_leader_that_cannot_commit_stops_accepting_commands() {
    let mut group = Group::with_config(3, small_log);
    group.elect(0, &ALL);
    group.network.clear();
    let accepted = (0..1_000).filter(|_| group.raft(0).propose(b"x").is_ok());
    assert!(accepted.count() < 200);
    assert_eq!(group.raft(0).propose(b"x"), Err(Refused::Busy));
    // The commands are not lost, and as soon as they are committed there is room again.
    group.heartbeat(0);
    group.deliver(&ALL);
    group.heartbeat(0);
    group.deliver(&ALL);
    assert!(group.raft(0).propose(b"x").is_ok());
}

#[test]
fn nonsense_on_the_disk_is_noticed() {
    let start = |stored| {
        let config = Config::new(node(0), [node(0)]);
        Raft::new(config, stored, aegis_env::Rng::from_seed(1)).is_some()
    };
    let good = Stored {
        vote: Vote {
            term: 3,
            candidate: None,
        },
        base: at(2, 5),
        entries: Vec::new(),
        applied: 5,
    };
    assert!(start(good.clone()));
    for bad in [
        Stored {
            applied: 6,
            ..good.clone()
        },
        Stored {
            applied: 4,
            ..good.clone()
        },
        Stored {
            vote: Vote::default(),
            ..good.clone()
        },
    ] {
        assert!(!start(bad.clone()), "{bad:?}");
    }
}
