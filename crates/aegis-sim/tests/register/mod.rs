//! A small replicated store to try the simulator on, with bugs that can be switched on.
//!
//! It is the algorithm of Attiya, Bar-Noy and Dolev. Every value has a version. To write, a
//! client asks a majority of the replicas for the latest version, and then stores the value
//! with a higher one on a majority. To read, it asks a majority for the latest value, and then
//! stores *that* on a majority before it returns it. Two majorities always have a member in
//! common, so whatever one operation has stored is seen by the next one. There is no leader
//! and no consensus, but the store can only read and write: something like "replace a by b"
//! needs Raft.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use aegis_env::{
    Disk, DiskFile, Event, Fatal, NodeId, Outbox, Process, Rng, Time, hash64, read_file,
};
use aegis_sim::{
    Boot, Call, CallId, Faults, History, Reply, SimDisk, SimFile, Simulation, Stats, Trace,
    Tracing, Verdict,
};

/// Mistakes that people really make in systems like this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Bug {
    /// A replica confirms a write without waiting for the disk.
    NoSync,
    /// A replica sends the confirmation first, and then waits for the disk.
    ConfirmBeforeSync,
    /// A replica carries on after a failed sync.
    IgnoreFailedSync,
    /// After a restart, a replica believes that everything it can read is on the disk.
    TrustPageCache,
    /// Half of the replicas count as a majority.
    SmallQuorum,
    /// Two answers of the same replica count twice.
    CountDuplicates,
    /// A client takes an answer to an earlier question for an answer to this one.
    ConfuseAnswers,
    /// A reader returns what it saw without storing it on a majority.
    NoWriteBack,
    /// A client that has given up on a write uses the same version for the next one.
    ReuseVersion,
    /// The latest write is the one with the latest clock time.
    TrustClocks,
}

/// Checker steps for each key.
const BUDGET: u64 = 1_000_000;

/// A counter, and the client that has chosen it. Two clients may choose the same counter.
type Version = (u64, u32);

/// A value and its version. Value 0 stands for "nothing".
type Versioned = (Version, u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// "What do you have for this key?"
    Ask,
    /// The answer.
    Have,
    /// "Store this, unless you have something newer."
    Store,
    /// "It is on my disk."
    Stored,
}

#[derive(Clone, Copy, Debug)]
struct Message {
    kind: Kind,
    /// Chosen by the client and repeated in the answer.
    request: u64,
    key: u8,
    value: Versioned,
}

impl Message {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![self.kind as u8];
        bytes.extend(self.request.to_le_bytes());
        bytes.extend(encode(self.key, self.value));
        bytes
    }

    fn decode(bytes: &[u8]) -> Self {
        let (key, value) = decode(&bytes[9..]);
        Self {
            kind: [Kind::Ask, Kind::Have, Kind::Store, Kind::Stored][bytes[0] as usize],
            request: u64::from_le_bytes(bytes[1..9].try_into().unwrap()),
            key,
            value,
        }
    }
}

const RECORD: usize = 21;

fn encode(key: u8, ((counter, writer), value): Versioned) -> [u8; RECORD] {
    let mut bytes = [key; RECORD];
    bytes[1..9].copy_from_slice(&counter.to_le_bytes());
    bytes[9..13].copy_from_slice(&writer.to_le_bytes());
    bytes[13..].copy_from_slice(&value.to_le_bytes());
    bytes
}

fn decode(bytes: &[u8]) -> (u8, Versioned) {
    let number = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
    let writer = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    (bytes[0], ((number(1), writer), number(13)))
}

pub(crate) struct Replica {
    log: SimFile,
    values: BTreeMap<u8, Versioned>,
    bug: Option<Bug>,
}

impl Replica {
    fn start(disk: &SimDisk, bug: Option<Bug>) -> Result<Self, Fatal> {
        let files = disk.list()?;
        let mut values = BTreeMap::new();
        if files.iter().any(|name| name == "log") {
            let bytes = read_file(disk, "log")?;
            for record in bytes.as_chunks::<{ RECORD + 8 }>().0 {
                let (content, checksum) = record.split_at(RECORD);
                if hash64(content).to_le_bytes() != checksum {
                    // This one was being written when the machine crashed.
                    break;
                }
                let (key, value) = decode(content);
                values.insert(key, value);
            }
            if bug == Some(Bug::TrustPageCache) && bytes.len().is_multiple_of(RECORD + 8) {
                let log = disk.open("log")?;
                return Ok(Self { log, values, bug });
            }
        }
        // Not everything that can be read must be durable: the previous program may have been
        // killed before it could sync, or because it could not. So write everything again.
        if files.iter().any(|name| name == "new") {
            disk.remove("new")?;
        }
        let mut replica = Self {
            log: disk.create("new")?,
            values: BTreeMap::new(),
            bug,
        };
        for (key, value) in values {
            replica.append(key, value)?;
        }
        replica.log.sync()?;
        disk.rename("new", "log")?;
        disk.sync_dir()?;
        Ok(replica)
    }

    fn append(&mut self, key: u8, value: Versioned) -> Result<(), Fatal> {
        let mut record = encode(key, value).to_vec();
        record.extend(hash64(&record).to_le_bytes());
        self.log.append(&record)?;
        self.values.insert(key, value);
        Ok(())
    }

    fn handle(&mut self, from: NodeId, message: Message, out: &mut Outbox) -> Result<(), Fatal> {
        let have = self.values.get(&message.key).copied().unwrap_or_default();
        let kind = match message.kind {
            Kind::Ask => Kind::Have,
            Kind::Store => Kind::Stored,
            Kind::Have | Kind::Stored => return Err(Fatal::new("a replica asks no questions")),
        };
        let answer = Message {
            kind,
            value: have,
            ..message
        };
        if self.bug == Some(Bug::ConfirmBeforeSync) {
            out.send(from, answer.encode());
        }
        if message.kind == Kind::Store && message.value.0 > have.0 {
            self.append(message.key, message.value)?;
            if self.bug != Some(Bug::NoSync) {
                match self.log.sync() {
                    Err(_) if self.bug == Some(Bug::IgnoreFailedSync) => {}
                    result => result?,
                }
            }
        }
        if self.bug != Some(Bug::ConfirmBeforeSync) {
            out.send(from, answer.encode());
        }
        Ok(())
    }
}

pub(crate) struct Client {
    number: u32,
    rng: Rng,
    history: Rc<RefCell<History>>,
    bug: Option<Bug>,
    workload: Workload,
    /// Operations that were not started yet.
    remaining: u32,
    requests: u64,
    /// The highest counter this client has used for a version.
    counter: u64,
    current: Option<Operation>,
    /// When the next operation starts, or when the current question is repeated.
    next: Time,
}

/// What the clients do. Like the faults, it is different in every run: some bugs show only if
/// many clients compete, and others only if they leave each other alone.
#[derive(Clone, Copy, Debug)]
struct Workload {
    replicas: u32,
    clients: u32,
    /// For each client.
    operations: u32,
    keys: u64,
    /// Out of 10 operations.
    writes: u64,
    /// After how many milliseconds a client gives up, at least and at most.
    patience: (u64, u64),
    /// How many milliseconds a client rests between two operations, at most.
    rest: u64,
}

struct Operation {
    call: CallId,
    key: u8,
    /// The value to write, or `None` for a read.
    write: Option<u64>,
    question: Message,
    /// Who has answered the current question.
    answered: BTreeSet<NodeId>,
    answers: usize,
    best: Versioned,
    /// When the client loses its patience.
    deadline: Time,
}

impl Client {
    fn new(
        number: u32,
        workload: Workload,
        rng: Rng,
        history: &Rc<RefCell<History>>,
        bug: Option<Bug>,
    ) -> Self {
        Self {
            number,
            rng,
            history: Rc::clone(history),
            bug,
            workload,
            remaining: workload.operations,
            requests: 0,
            counter: 0,
            current: None,
            next: Time::default(),
        }
    }

    fn start_operation(&mut self, now: Time, out: &mut Outbox) {
        self.remaining -= 1;
        let key = self.rng.below(self.workload.keys) as u8;
        let write = self.rng.chance(self.workload.writes, 10);
        // Every value is written only once, so that a read shows which write it has seen.
        let write = write.then(|| u64::from(self.number + 1) * 1_000 + u64::from(self.remaining));
        let call = write.map_or(Call::Get, |value| Call::Put(text(value)));
        out.note(|| format!("client {} starts: {call} for key {key}", self.number));
        let (least, most) = self.workload.patience;
        let operation = Operation {
            call: self.history.borrow_mut().start([key], call),
            key,
            write,
            question: Message {
                kind: Kind::Ask,
                request: 0,
                key,
                value: Versioned::default(),
            },
            answered: BTreeSet::new(),
            answers: 0,
            best: Versioned::default(),
            deadline: now + Duration::from_millis(self.rng.range(least..most)),
        };
        self.current = Some(operation);
        if let (Some(value), Some(Bug::TrustClocks)) = (write, self.bug) {
            let version = (now.as_micros(), self.number);
            self.ask(now, Kind::Store, (version, value), out);
        } else {
            self.ask(now, Kind::Ask, Versioned::default(), out);
        }
    }

    /// Sends a new question to all replicas.
    fn ask(&mut self, now: Time, kind: Kind, value: Versioned, out: &mut Outbox) {
        self.requests += 1;
        let operation = self.current.as_mut().unwrap();
        operation.question = Message {
            kind,
            request: self.requests,
            key: operation.key,
            value,
        };
        operation.answered.clear();
        operation.answers = 0;
        self.repeat(now, out);
    }

    fn repeat(&mut self, now: Time, out: &mut Outbox) {
        self.next = now + Duration::from_millis(self.rng.range(20..60));
        let question = self.current.as_ref().unwrap().question;
        for replica in 0..self.workload.replicas {
            out.send(NodeId(replica), question.encode());
        }
    }

    fn wake(&mut self, now: Time, out: &mut Outbox) {
        match &self.current {
            Some(operation) if now >= operation.deadline => {
                out.note(|| format!("client {} gives up", self.number));
                if self.bug == Some(Bug::ReuseVersion) {
                    self.counter = 0;
                }
                self.finish(now);
            }
            Some(_) => self.repeat(now, out),
            None if self.remaining > 0 => self.start_operation(now, out),
            None => {}
        }
    }

    fn finish(&mut self, now: Time) {
        self.current = None;
        self.next = now + Duration::from_millis(self.rng.below(self.workload.rest + 1));
    }

    fn receive(&mut self, now: Time, from: NodeId, message: Message, out: &mut Outbox) {
        let Some(operation) = &mut self.current else {
            return;
        };
        let expected = match operation.question.kind {
            Kind::Ask => Kind::Have,
            _ => Kind::Stored,
        };
        let related = message.request == operation.question.request;
        if message.kind != expected || !related && self.bug != Some(Bug::ConfuseAnswers) {
            return;
        }
        let first = operation.answered.insert(from);
        operation.answers += usize::from(first || self.bug == Some(Bug::CountDuplicates));
        if expected == Kind::Have {
            operation.best = operation.best.max(message.value);
        }
        let needed = match self.bug {
            Some(Bug::SmallQuorum) => self.workload.replicas / 2,
            _ => self.workload.replicas / 2 + 1,
        };
        if operation.answers < needed as usize {
            return;
        }

        let (best, write) = (operation.best, operation.write);
        match (expected, write) {
            (Kind::Have, Some(value)) => {
                self.counter = self.counter.max(best.0.0) + 1;
                let version = (self.counter, self.number);
                self.ask(now, Kind::Store, (version, value), out);
            }
            (Kind::Have, None) if self.bug != Some(Bug::NoWriteBack) => {
                self.ask(now, Kind::Store, best, out);
            }
            _ => {
                let reply = write.map_or(Reply::Value(text(best.1)), |_| Reply::Done);
                out.note(|| format!("client {} is done: {reply}", self.number));
                let call = operation.call;
                self.history.borrow_mut().finish(call, reply);
                self.finish(now);
            }
        }
    }
}

fn text(value: u64) -> Option<Vec<u8>> {
    (value != 0).then(|| value.to_string().into_bytes())
}

pub(crate) enum Program {
    Replica(Replica),
    Client(Box<Client>),
}

impl Process for Program {
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
        match (self, event) {
            (Self::Replica(replica), Event::Message { from, bytes }) => {
                replica.handle(from, Message::decode(bytes), out)?;
            }
            (Self::Replica(_), Event::Wake) => {}
            (Self::Client(client), Event::Wake) => client.wake(now, out),
            (Self::Client(client), Event::Message { from, bytes }) => {
                client.receive(now, from, Message::decode(bytes), out);
            }
        }
        Ok(())
    }

    fn wake_at(&self) -> Option<Time> {
        match self {
            Self::Replica(_) => None,
            Self::Client(client) => match &client.current {
                Some(operation) => Some(client.next.min(operation.deadline)),
                None => (client.remaining > 0).then_some(client.next),
            },
        }
    }
}

/// A finished run.
pub(crate) struct Run {
    pub(crate) trace: Trace,
    pub(crate) stats: Stats,
    pub(crate) history: History,
    pub(crate) verdict: Verdict,
}

/// Runs the store in a hostile world, waits until the world is peaceful again, reads
/// everything one last time, and checks what the clients saw.
pub(crate) fn run(seed: u64, bug: Option<Bug>, tracing: Tracing) -> Run {
    let mut rng = Rng::from_seed(seed);
    let replicas = if rng.chance(1, 2) { 3 } else { 5 };
    let faults = Faults::random(&mut rng, replicas as usize);
    let workload = Workload {
        replicas,
        operations: 40,
        clients: rng.range(1..6) as u32,
        keys: rng.range(1..4),
        writes: rng.range(2..9),
        patience: if rng.chance(1, 2) {
            (5, 30)
        } else {
            (50, 1_000)
        },
        rest: if rng.chance(1, 2) { 0 } else { 100 },
    };
    let mut simulation = Simulation::new(rng.fork(), faults, tracing);
    for _ in 0..replicas {
        simulation
            .add_server(move |boot: Boot| Ok(Program::Replica(Replica::start(&boot.disk, bug)?)));
    }
    let history = Rc::new(RefCell::new(History::default()));
    for number in 0..workload.clients {
        let client = Client::new(number, workload, rng.fork(), &history, bug);
        simulation.add_client(Program::Client(Box::new(client)));
    }
    simulation.run_for(Duration::from_secs(10), |_| ());
    simulation.calm();
    simulation.run_for(Duration::from_secs(5), |_| ());

    // Without faults, everything has to work again. This also shows whether a write was lost
    // that nobody has read since.
    let before = history.borrow().clone();
    let only_reads = Workload {
        operations: 12,
        writes: 0,
        patience: (1_000, 1_001),
        ..workload
    };
    let last = Client::new(workload.clients, only_reads, rng.fork(), &history, bug);

    let last = simulation.add_client(Program::Client(Box::new(last)));
    simulation.run_for(Duration::from_secs(5), |_| ());
    let Some(Program::Client(client)) = simulation.program(last) else {
        panic!("clients do not crash");
    };
    assert!(
        client.remaining == 0 && client.current.is_none(),
        "the last client is stuck"
    );
    let history = history.borrow().clone();
    let answers = history.answers() - before.answers();
    assert!(
        answers >= 12,
        "only {answers} answers although nothing is wrong any more"
    );

    Run {
        trace: simulation.trace().clone(),
        stats: simulation.stats().clone(),
        verdict: history.check(BUDGET),
        history,
    }
}
