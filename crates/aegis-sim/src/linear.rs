//! Checks that a key-value store looked like a single copy to its clients. `DESIGN.md`
//! section 9.4.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};

/// A value, or `None` if the key does not exist.
pub type Value = Option<Vec<u8>>;

/// Something a client asks of the store. Each call concerns one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    /// Reads the value.
    Get,
    /// Sets the value, or deletes the key.
    Put(Value),
    /// Sets the value, but only if the current one is as expected.
    CompareAndSet {
        /// The value that has to be there.
        expected: Value,
        /// The value to replace it with.
        new: Value,
    },
}

/// What the store answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// The answer to [`Call::Get`].
    Value(Value),
    /// The answer to [`Call::Put`].
    Done,
    /// The answer to [`Call::CompareAndSet`]: whether the value was replaced.
    Swapped(bool),
}

/// Identifies a call within a [`History`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallId(usize);

/// Everything that clients asked and were told, in the order in which it happened.
#[derive(Clone, Debug, Default)]
pub struct History {
    records: Vec<Record>,
    /// Counts starts and ends. Only their order matters, not how much time passed.
    moment: usize,
}

#[derive(Clone, Debug)]
struct Record {
    key: Vec<u8>,
    call: Call,
    started: usize,
    /// When the answer arrived, and what it was.
    ended: Option<(usize, Reply)>,
}

/// The result of checking a [`History`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// There is an order that explains every answer.
    Linearizable,
    /// There is none. The text shows the history up to the first impossible answer.
    Violation(String),
    /// The search was given up. This says nothing about the history, so it must never be
    /// counted as a success.
    Unknown,
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Linearizable => f.write_str("linearizable"),
            Self::Violation(text) => write!(f, "not linearizable: {text}"),
            Self::Unknown => f.write_str("unknown, the search exceeded its budget"),
        }
    }
}

impl History {
    /// Records that a client is about to send a request.
    pub fn start(&mut self, key: impl Into<Vec<u8>>, call: Call) -> CallId {
        self.moment += 1;
        self.records.push(Record {
            key: key.into(),
            call,
            started: self.moment,
            ended: None,
        });
        CallId(self.records.len() - 1)
    }

    /// Records that the client received the answer.
    ///
    /// If a client gives up waiting, this is simply never called. Then the request may have
    /// taken effect, may still do so later, or may be lost, and the check allows for all three.
    ///
    /// # Panics
    ///
    /// Panics if the call already has an answer, or if this kind of reply does not belong to
    /// this kind of call.
    pub fn finish(&mut self, id: CallId, reply: Reply) {
        self.moment += 1;
        let record = &mut self.records[id.0];
        assert!(record.ended.is_none(), "this call has already ended");
        let fits = matches!(
            (&record.call, &reply),
            (Call::Get, Reply::Value(_))
                | (Call::Put(_), Reply::Done)
                | (Call::CompareAndSet { .. }, Reply::Swapped(_))
        );
        assert!(fits, "{reply:?} is no answer to {:?}", record.call);
        record.ended = Some((self.moment, reply));
    }

    /// The number of calls.
    #[must_use]
    pub fn calls(&self) -> usize {
        self.records.len()
    }

    /// The number of calls that were answered.
    #[must_use]
    pub fn answers(&self) -> usize {
        self.records.iter().filter(|r| r.ended.is_some()).count()
    }

    /// Checks whether the history is linearizable: whether every call can be placed at one
    /// instant between its start and its end, so that all answers are those of a plain map
    /// that was empty at first.
    ///
    /// Keys are independent of each other, so each one is checked on its own. The search may
    /// take `budget` steps for each key.
    #[must_use]
    pub fn check(&self, budget: u64) -> Verdict {
        let mut by_key = BTreeMap::<_, Vec<&Record>>::new();
        for record in &self.records {
            by_key.entry(&record.key).or_default().push(record);
        }
        let mut verdict = Verdict::Linearizable;
        for (key, records) in by_key {
            match Search::new(&records, self.moment).run(budget) {
                Outcome::Possible => {}
                Outcome::Impossible => {
                    return Verdict::Violation(explain(key, &records, self.moment, budget));
                }
                // Another key may still show a violation, which is more useful to know.
                Outcome::GaveUp => verdict = Verdict::Unknown,
            }
        }
        verdict
    }
}

/// A call in the form the search works with. Numbers stand for values, and 0 for no value.
#[derive(Clone, Copy, Debug)]
enum Step {
    Get {
        found: u32,
    },
    Put {
        value: u32,
    },
    CompareAndSet {
        expected: u32,
        new: u32,
        /// Unknown if there was no answer.
        swapped: Option<bool>,
    },
}

impl Step {
    /// Returns the state after this call, or `None` if the client's answer does not fit.
    fn apply(self, state: u32) -> Option<u32> {
        match self {
            Self::Get { found } => (found == state).then_some(state),
            Self::Put { value } => Some(value),
            Self::CompareAndSet {
                expected,
                new,
                swapped,
            } => {
                let equal = expected == state;
                let possible = swapped.is_none_or(|swapped| swapped == equal);
                possible.then_some(if equal { new } else { state })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Possible,
    Impossible,
    GaveUp,
}

/// The algorithm of Wing and Gong with the improvements by Lowe, as in Porcupine.
///
/// It keeps a list of all starts and ends, in the order in which they happened. A call can
/// come next only if it started before the first end that is still in the list. So the search
/// walks through the list from the front, takes out the first call that fits together with its
/// end, and begins again at the front. If it meets an end instead, that call should have been
/// placed by now, so an earlier choice was wrong, and the search takes it back.
struct Search {
    steps: Vec<Step>,
    /// How many calls with an answer were not placed yet. Calls without an answer may never
    /// have taken effect, so they need not be placed.
    unplaced_answers: usize,
    /// The starts and ends as a doubly linked list. The first entry only marks the front.
    entries: Vec<Entry>,
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    previous: usize,
    next: usize,
    kind: Kind,
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Front,
    /// The start of a call, and the position of its end if there was an answer.
    Start {
        step: usize,
        end: Option<usize>,
    },
    End,
}

impl Search {
    /// Prepares the search, looking only at what happened up to the given moment.
    fn new(records: &[&Record], until: usize) -> Self {
        let mut numbers = Numbers::default();
        let mut operations = Vec::new();
        for record in records.iter().filter(|record| record.started <= until) {
            let ended = record.ended.as_ref().filter(|(end, _)| *end <= until);
            let step = match (&record.call, ended.map(|(_, reply)| reply)) {
                (Call::Get, Some(Reply::Value(found))) => Step::Get {
                    found: numbers.of(found),
                },
                // A read without an answer changes nothing and proves nothing.
                (Call::Get, _) => continue,
                (Call::Put(value), _) => Step::Put {
                    value: numbers.of(value),
                },
                (Call::CompareAndSet { expected, new }, reply) => Step::CompareAndSet {
                    expected: numbers.of(expected),
                    new: numbers.of(new),
                    swapped: reply.map(|reply| *reply == Reply::Swapped(true)),
                },
            };
            operations.push(Operation {
                step,
                started: record.started,
                ended: ended.map(|(end, _)| *end),
            });
        }
        find_missing_ends(&mut operations);
        drop_irrelevant(&mut operations);
        Self::from_operations(&operations)
    }

    fn from_operations(operations: &[Operation]) -> Self {
        // Starts and ends in the order in which they happened. Several operations can end at
        // the same moment, but nothing else happens then.
        let mut moments = BTreeMap::new();
        for (step, operation) in operations.iter().enumerate() {
            moments.insert((operation.started, step), Some(operation));
            if let Some(end) = operation.ended {
                moments.insert((end, step), None);
            }
        }
        // The front is entry 0, so the first moment is entry 1.
        let positions: BTreeMap<_, _> = moments.keys().copied().zip(1..).collect();
        let kinds = moments.iter().map(|(&(_, step), start)| match start {
            Some(operation) => Kind::Start {
                step,
                end: operation.ended.map(|end| positions[&(end, step)]),
            },
            None => Kind::End,
        });
        let entries = std::iter::once(Kind::Front).chain(kinds).enumerate();
        Self {
            entries: entries
                .map(|(at, kind)| Entry {
                    previous: at.wrapping_sub(1),
                    next: at + 1,
                    kind,
                })
                .collect(),
            steps: operations.iter().map(|operation| operation.step).collect(),
            unplaced_answers: operations.iter().filter(|o| o.ended.is_some()).count(),
        }
    }

    fn run(mut self, budget: u64) -> Outcome {
        let mut state = 0;
        let mut placed = BitSet::new(self.steps.len());
        // The calls placed so far, each with the state before it.
        let mut path: Vec<(usize, u32)> = Vec::new();
        // What was tried already. The same calls in a different order, but with the same
        // state at the end, would only lead to the same dead ends again.
        let mut seen = BTreeSet::new();
        let mut at = self.entries[0].next;
        for _ in 0..budget {
            if self.unplaced_answers == 0 {
                return Outcome::Possible;
            }
            if let Kind::Start { step, .. } = self.entries[at].kind {
                let after = self.steps[step].apply(state);
                if let Some(after) = after {
                    placed.flip(step);
                    if seen.insert((placed.clone(), after)) {
                        path.push((at, state));
                        state = after;
                        self.take_out(at);
                        at = self.entries[0].next;
                        continue;
                    }
                    placed.flip(step);
                }
                at = self.entries[at].next;
            } else {
                let Some((last, before)) = path.pop() else {
                    return Outcome::Impossible;
                };
                self.put_back(last);
                if let Kind::Start { step, .. } = self.entries[last].kind {
                    placed.flip(step);
                }
                state = before;
                at = self.entries[last].next;
            }
        }
        Outcome::GaveUp
    }

    /// Removes the start of a call from the list, and its end.
    fn take_out(&mut self, start: usize) {
        self.unlink(start);
        if let Kind::Start { end: Some(end), .. } = self.entries[start].kind {
            self.unlink(end);
            self.unplaced_answers -= 1;
        }
    }

    /// Reverts the latest [`take_out`](Self::take_out) that was not reverted yet.
    fn put_back(&mut self, start: usize) {
        if let Kind::Start { end: Some(end), .. } = self.entries[start].kind {
            self.relink(end);
            self.unplaced_answers += 1;
        }
        self.relink(start);
    }

    fn unlink(&mut self, at: usize) {
        let Entry { previous, next, .. } = self.entries[at];
        self.entries[previous].next = next;
        if let Some(next) = self.entries.get_mut(next) {
            next.previous = previous;
        }
    }

    /// An entry that was taken out still knows its neighbours. This works because entries
    /// are put back in the reverse order.
    fn relink(&mut self, at: usize) {
        let Entry { previous, next, .. } = self.entries[at];
        self.entries[previous].next = at;
        if let Some(next) = self.entries.get_mut(next) {
            next.previous = at;
        }
    }
}

/// An operation of the history of one key.
#[derive(Clone, Copy, Debug)]
struct Operation {
    step: Step,
    started: usize,
    /// When it must have taken effect, if that is known.
    ended: Option<usize>,
}

impl Operation {
    /// The value this operation leaves behind, if it can change anything.
    fn writes(&self) -> Option<u32> {
        match self.step {
            Step::Put { value } => Some(value),
            Step::CompareAndSet { new, swapped, .. } if swapped != Some(false) => Some(new),
            Step::Get { .. } | Step::CompareAndSet { .. } => None,
        }
    }

    /// The value that must have been there when this operation took effect.
    fn sees(&self) -> Option<u32> {
        match self.step {
            Step::Get { found } => Some(found),
            Step::CompareAndSet {
                expected, swapped, ..
            } if swapped != Some(false) => Some(expected),
            Step::Put { .. } | Step::CompareAndSet { .. } => None,
        }
    }
}

// Operations without an answer are what makes the search expensive: each of them may have
// taken effect at any time or not at all, so every one doubles the number of possibilities.
// The next two functions remove most of this uncertainty before the search begins. This works
// best if every value is written only once, so tests should do that.

/// If only one operation can have written a value, and somebody saw that value, then the
/// operation took effect before that observation ended. So it has an end after all.
fn find_missing_ends(operations: &mut [Operation]) {
    // What was written by whom. 0 stands for "nothing", which is there without being written.
    let mut writers = BTreeMap::<u32, Vec<usize>>::new();
    for (i, operation) in operations.iter().enumerate() {
        if let Some(value) = operation.writes().filter(|&value| value != 0) {
            writers.entry(value).or_default().push(i);
        }
    }
    // The end of a replacement tells something about the value that it replaced, and so on.
    let mut open: Vec<usize> = (0..operations.len()).collect();
    while let Some(i) = open.pop() {
        let (Some(end), Some(value)) = (operations[i].ended, operations[i].sees()) else {
            continue;
        };
        if let Some(&[writer]) = writers.get(&value).map(Vec::as_slice)
            && operations[writer].ended.is_none_or(|known| known > end)
        {
            operations[writer].ended = Some(end);
            if let Step::CompareAndSet { swapped, .. } = &mut operations[writer].step {
                *swapped = Some(true);
            }
            open.push(writer);
        }
    }
}

/// Leaves out operations without an end that have written a value nobody saw.
///
/// This is not possible if a replacement failed because the value was not as expected. An
/// operation that nobody saw may be the reason for that.
fn drop_irrelevant(operations: &mut Vec<Operation>) {
    let failed = |o: &Operation| {
        matches!(
            o.step,
            Step::CompareAndSet {
                swapped: Some(false),
                ..
            }
        )
    };
    if operations.iter().any(failed) {
        return;
    }
    loop {
        let seen: BTreeSet<u32> = operations.iter().filter_map(Operation::sees).collect();
        let before = operations.len();
        operations.retain(|o| o.ended.is_some() || o.writes().is_some_and(|v| seen.contains(&v)));
        if operations.len() == before {
            break;
        }
    }
}

/// Gives every value a small number, which is faster to compare.
#[derive(Default)]
struct Numbers<'a>(BTreeMap<&'a [u8], u32>);

impl<'a> Numbers<'a> {
    fn of(&mut self, value: &'a Value) -> u32 {
        let next = self.0.len() as u32 + 1;
        value
            .as_ref()
            .map_or(0, |value| *self.0.entry(value).or_insert(next))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct BitSet(Vec<u64>);

impl BitSet {
    fn new(size: usize) -> Self {
        Self(vec![0; size.div_ceil(64)])
    }

    fn flip(&mut self, bit: usize) {
        self.0[bit / 64] ^= 1 << (bit % 64);
    }
}

/// Finds the first answer that no order can explain, and describes what led to it.
///
/// If a history is linearizable, so is every beginning of it. So there is one moment at which
/// it goes wrong, and binary search finds it.
fn explain(key: &[u8], records: &[&Record], end: usize, budget: u64) -> String {
    let (mut possible, mut impossible) = (0, end);
    while impossible - possible > 1 {
        let middle = usize::midpoint(possible, impossible);
        match Search::new(records, middle).run(budget) {
            Outcome::Impossible => impossible = middle,
            Outcome::Possible | Outcome::GaveUp => possible = middle,
        }
    }
    let mut text = format!(
        "no order of the calls for key \"{}\" explains the last answer:\n",
        key.escape_ascii()
    );
    for record in records.iter().filter(|record| record.started <= impossible) {
        let ended = record.ended.as_ref().filter(|(end, _)| *end <= impossible);
        let _ = write!(text, "  [{:>5}, ", record.started);
        let _ = match ended {
            Some((end, reply)) => {
                let last = if *end == impossible {
                    "   <-- here"
                } else {
                    ""
                };
                writeln!(text, "{end:>5}] {} -> {reply}{last}", record.call)
            }
            None => writeln!(text, "  ...] {} -> no answer yet", record.call),
        };
    }
    text
}

struct Shown<'a>(&'a Value);

impl fmt::Display for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => write!(f, "\"{}\"", value.escape_ascii()),
            None => f.write_str("nothing"),
        }
    }
}

impl fmt::Display for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Get => f.write_str("get"),
            Self::Put(value) => write!(f, "put {}", Shown(value)),
            Self::CompareAndSet { expected, new } => {
                write!(f, "replace {} by {}", Shown(expected), Shown(new))
            }
        }
    }
}

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(value) => Shown(value).fmt(f),
            Self::Done => f.write_str("done"),
            Self::Swapped(true) => f.write_str("replaced"),
            Self::Swapped(false) => f.write_str("not equal"),
        }
    }
}

#[cfg(test)]
mod tests {
    use aegis_env::Rng;

    use super::*;

    const BUDGET: u64 = 1_000_000;

    fn value(text: &str) -> Value {
        (!text.is_empty()).then(|| text.as_bytes().to_vec())
    }

    /// Builds a history from lines of the form `start end call argument... = answer`. The
    /// times are only used for their order, and `-` means that there was no answer. An empty
    /// value is written as `_`.
    fn history(lines: &str) -> History {
        let mut moments = BTreeMap::new();
        for line in lines.lines().map(str::trim).filter(|line| !line.is_empty()) {
            let words: Vec<&str> = line
                .split_whitespace()
                .map(|w| w.trim_matches('_'))
                .collect();
            let (call, reply) = match words[2..] {
                ["get", "=", found] => (Call::Get, Reply::Value(value(found))),
                ["put", new] => (Call::Put(value(new)), Reply::Done),
                ["cas", expected, new, "=", swapped] => (
                    Call::CompareAndSet {
                        expected: value(expected),
                        new: value(new),
                    },
                    Reply::Swapped(swapped == "yes"),
                ),
                _ => panic!("cannot read {line:?}"),
            };
            let start: u32 = words[0].parse().unwrap();
            let clash = moments.insert(start, (start, Err(call)));
            assert!(clash.is_none(), "two things happen at {start}");
            if words[1] != "-" {
                let clash = moments.insert(words[1].parse().unwrap(), (start, Ok(reply)));
                assert!(clash.is_none(), "two things happen at {}", words[1]);
            }
        }
        let mut history = History::default();
        let mut ids = BTreeMap::new();
        for (start, what) in moments.into_values() {
            match what {
                Err(call) => drop(ids.insert(start, history.start("k", call))),
                Ok(reply) => history.finish(ids[&start], reply),
            }
        }
        history
    }

    #[track_caller]
    fn accepts(lines: &str) {
        let verdict = history(lines).check(BUDGET);
        assert!(verdict == Verdict::Linearizable, "{verdict}");
    }

    #[track_caller]
    fn rejects(lines: &str) {
        let verdict = history(lines).check(BUDGET);
        assert!(matches!(verdict, Verdict::Violation(_)), "{verdict}");
    }

    #[test]
    fn answers_of_a_plain_map_are_accepted() {
        accepts("");
        accepts("1 2 get = _");
        accepts(
            "1 2 put a
             3 4 get = a
             5 6 cas a b = yes
             7 8 cas a c = no
             9 10 get = b
             11 12 put _
             13 14 get = _
             15 16 cas _ d = yes
             17 18 get = d",
        );
    }

    #[test]
    fn a_stale_read_is_rejected() {
        rejects("1 2 put a \n 3 4 put b \n 5 6 get = a");
        rejects("1 2 put a \n 3 4 get = _");
    }

    #[test]
    fn a_value_out_of_nowhere_is_rejected() {
        rejects("1 2 put a \n 3 4 get = b");
    }

    #[test]
    fn a_read_during_a_write_may_see_either_value() {
        accepts("1 2 put a \n 3 6 put b \n 4 5 get = a");
        accepts("1 2 put a \n 3 6 put b \n 4 5 get = b");
    }

    /// The classic mistake of quorum systems whose readers do not write back what they saw.
    #[test]
    fn a_new_value_cannot_become_old_again() {
        accepts("1 2 put a \n 3 8 put b \n 4 5 get = a \n 6 7 get = b");
        rejects("1 2 put a \n 3 8 put b \n 4 5 get = b \n 6 7 get = a");
        // If the reads overlap, any order is fine.
        accepts("1 2 put a \n 3 8 put b \n 4 6 get = b \n 5 7 get = a");
    }

    #[test]
    fn only_one_of_two_competing_replacements_can_succeed() {
        accepts("1 3 cas _ a = yes \n 2 4 cas _ b = no \n 5 6 get = a");
        rejects("1 3 cas _ a = yes \n 2 4 cas _ b = yes");
        rejects("1 3 cas _ a = no \n 2 4 cas _ b = no");
    }

    #[test]
    fn a_write_without_an_answer_may_happen_never_or_much_later_but_only_once() {
        accepts("1 2 put a \n 3 - put b \n 4 5 get = a \n 6 7 get = a");
        accepts("1 2 put a \n 3 - put b \n 4 5 get = a \n 6 7 get = b");
        rejects("1 2 put a \n 3 - put b \n 4 5 get = b \n 6 7 get = a");
        rejects("1 2 put a \n 3 - put b \n 4 5 get = b \n 6 7 put c \n 8 9 get = b");
        // It cannot have happened before it was sent.
        rejects("1 2 put a \n 3 4 get = b \n 5 - put b");
        // The same for a replacement: here it explains why the other one failed.
        accepts("1 - cas _ a = ? \n 2 3 cas _ b = no");
        rejects("1 2 put c \n 3 - cas _ a = ? \n 4 5 get = a");
    }

    #[test]
    fn keys_do_not_affect_each_other() {
        let mut history = History::default();
        for (key, text) in [("x", "a"), ("y", "b")] {
            let put = history.start(key, Call::Put(value(text)));
            history.finish(put, Reply::Done);
        }
        for (key, text) in [("y", "b"), ("x", "a")] {
            let get = history.start(key, Call::Get);
            history.finish(get, Reply::Value(value(text)));
        }
        assert_eq!(history.check(BUDGET), Verdict::Linearizable);
        assert_eq!((history.calls(), history.answers()), (4, 4));
        let get = history.start("x", Call::Get);
        history.finish(get, Reply::Value(value("b")));
        assert!(matches!(history.check(BUDGET), Verdict::Violation(_)));
    }

    #[test]
    fn giving_up_is_not_a_pass() {
        let text = "1 3 put a \n 2 4 put b \n 5 6 get = a";
        assert_eq!(history(text).check(3), Verdict::Unknown);
        assert_eq!(history(text).check(BUDGET), Verdict::Linearizable);
    }

    #[test]
    fn the_explanation_ends_with_the_first_impossible_answer() {
        let Verdict::Violation(text) = history(
            "1 2 put a
             3 - put b
             4 5 get = b
             6 7 get = a
             8 9 get = b
             10 11 get = z",
        )
        .check(BUDGET) else {
            panic!("this must be rejected");
        };
        let expected = "no order of the calls for key \"k\" explains the last answer:
  [    1,     2] put \"a\" -> done
  [    3,   ...] put \"b\" -> no answer yet
  [    4,     5] get -> \"b\"
  [    6,     7] get -> \"a\"   <-- here
";
        assert_eq!(text, expected);
    }

    /// Decides the same question by trying every order of every selection of calls.
    fn brute_force(records: &[Record]) -> bool {
        fn search(rest: &[&Record], state: &Value) -> bool {
            if rest.iter().all(|record| record.ended.is_none()) {
                return true;
            }
            let first_end = rest
                .iter()
                .filter_map(|r| r.ended.as_ref())
                .map(|(end, _)| *end);
            let first_end = first_end.min().unwrap_or(usize::MAX);
            rest.iter().enumerate().any(|(i, record)| {
                let (reply, after) = match &record.call {
                    Call::Get => (Reply::Value(state.clone()), state),
                    Call::Put(new) => (Reply::Done, new),
                    Call::CompareAndSet { expected, new } if expected == state => {
                        (Reply::Swapped(true), new)
                    }
                    Call::CompareAndSet { .. } => (Reply::Swapped(false), state),
                };
                let fits = record.ended.as_ref().is_none_or(|(_, seen)| *seen == reply);
                let mut others = rest.to_vec();
                others.remove(i);
                record.started < first_end && fits && search(&others, after)
            })
        }
        search(&records.iter().collect::<Vec<_>>(), &None)
    }

    /// Makes up a history with overlapping calls and mostly random answers. Values are either
    /// written again and again, or each only once.
    fn random_history(rng: &mut Rng, unique: bool) -> History {
        let mut history = History::default();
        let mut open = Vec::new();
        let any = |rng: &mut Rng, highest: usize| {
            let number = rng.below(if unique { highest as u64 + 1 } else { 3 });
            (number > 0).then(|| number.to_string().into_bytes())
        };
        // Reads may return anything that has been written so far.
        let new = |rng: &mut Rng, number: usize| {
            if unique && rng.chance(9, 10) {
                Some(number.to_string().into_bytes())
            } else {
                any(rng, 0)
            }
        };
        let calls = rng.range(1..7) as usize;
        while history.calls() < calls || !open.is_empty() {
            if history.calls() < calls && open.len() < 4 && rng.chance(1, 2) {
                let call = match rng.below(3) {
                    0 => Call::Get,
                    1 => Call::Put(new(rng, history.calls() + 1)),
                    _ => Call::CompareAndSet {
                        expected: any(rng, history.calls()),
                        new: new(rng, history.calls() + 1),
                    },
                };
                open.push((history.start("k", call.clone()), call));
            } else if !open.is_empty() {
                let (id, call) = open.swap_remove(rng.below(open.len() as u64) as usize);
                let reply = match call {
                    Call::Get => Reply::Value(any(rng, history.calls())),
                    Call::Put(_) => Reply::Done,
                    Call::CompareAndSet { .. } => Reply::Swapped(rng.chance(1, 2)),
                };
                if rng.chance(4, 5) {
                    history.finish(id, reply);
                }
            }
        }
        history
    }

    #[test]
    fn the_checker_agrees_with_brute_force_on_small_histories() {
        let (mut accepted, mut rejected) = (0, 0);
        for seed in 0..60_000 {
            let history = random_history(&mut Rng::from_seed(seed), seed % 2 == 0);
            let expected = brute_force(&history.records);
            let verdict = history.check(BUDGET);
            assert_ne!(verdict, Verdict::Unknown, "seed {seed}");
            let accepts = verdict == Verdict::Linearizable;
            assert_eq!(accepts, expected, "seed {seed}: {verdict}\n{history:#?}");
            accepted += u32::from(accepts);
            rejected += u32::from(!accepts);
        }
        // Both answers must be common, or the comparison would prove little.
        assert!(
            accepted > 5_000 && rejected > 5_000,
            "{accepted} {rejected}"
        );
    }

    /// Lets a correct store answer many overlapping calls. Each takes effect at a random
    /// moment between its start and its end.
    fn correct_history(rng: &mut Rng, calls: usize) -> History {
        enum Client {
            Idle,
            Waiting(CallId, Call),
            Answered(CallId, Reply),
        }
        let mut history = History::default();
        let mut state = None;
        let mut clients: Vec<Client> = (0..6).map(|_| Client::Idle).collect();
        while history.calls() < calls {
            let i = rng.below(clients.len() as u64) as usize;
            let unique = Some(format!("v{}", history.calls()).into_bytes());
            clients[i] = match std::mem::replace(&mut clients[i], Client::Idle) {
                Client::Idle => {
                    let call = match rng.below(4) {
                        0 | 1 => Call::Get,
                        2 => Call::Put(unique),
                        _ => Call::CompareAndSet {
                            expected: state.clone(),
                            new: unique,
                        },
                    };
                    Client::Waiting(history.start("k", call.clone()), call)
                }
                Client::Waiting(id, call) => {
                    let reply = match call {
                        Call::Get => Reply::Value(state.clone()),
                        Call::Put(new) => {
                            state = new;
                            Reply::Done
                        }
                        Call::CompareAndSet { expected, new } => {
                            let equal = expected == state;
                            if equal {
                                state = new;
                            }
                            Reply::Swapped(equal)
                        }
                    };
                    Client::Answered(id, reply)
                }
                Client::Answered(id, reply) => {
                    // One answer in ten is lost.
                    if rng.chance(9, 10) {
                        history.finish(id, reply);
                    }
                    Client::Idle
                }
            };
        }
        history
    }

    #[test]
    fn long_correct_histories_are_accepted() {
        for seed in 0..200 {
            let history = correct_history(&mut Rng::from_seed(seed), 1_000);
            let verdict = history.check(BUDGET);
            assert!(verdict == Verdict::Linearizable, "seed {seed}: {verdict}");
        }
    }

    /// Proving that *no* order works is much harder than finding one, so these are shorter.
    #[test]
    fn a_single_wrong_answer_is_found() {
        for seed in 0..200 {
            let mut history = correct_history(&mut Rng::from_seed(seed), 100);
            // Let the last read return what the first one saw.
            let reads = history
                .records
                .iter_mut()
                .filter_map(|record| match &mut record.ended {
                    Some((_, Reply::Value(found))) => Some(found),
                    _ => None,
                });
            let mut reads: Vec<&mut Value> = reads.collect();
            let last = reads.len() - 1;
            let old = reads[0].clone();
            *reads[last] = old;
            let verdict = history.check(BUDGET);
            assert!(
                matches!(verdict, Verdict::Violation(_)),
                "seed {seed}: {verdict}"
            );
        }
    }
}
