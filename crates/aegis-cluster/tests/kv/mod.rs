//! A small key-value store on top of a [`Replica`], and clients that use it.
//!
//! The simulator runs these programs in `chaos.rs`, and real servers run them in the tests of
//! `aegis-server`. The programs are the same.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test uses a different part of this file"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aegis_cluster::{Answer, GroupId, Replica, StateMachine, keys};
use aegis_env::codec::{Reader, put_prefixed};
use aegis_env::{Disk, DiskFile, Event, Fatal, NodeId, Outbox, Process, Rng, Time, hash64};
use aegis_raft::{Body, Config, Message, Refused};
use aegis_sim::{Call, CallId, History, Reply};
use aegis_storage::{Engine, Options, ReadView, WriteBatch};

const GROUP: GroupId = GroupId(7);

/// Everything on the network starts with one of these.
const RAFT: u8 = 0;
const REQUEST: u8 = 1;
const RESPONSE: u8 = 2;

/// What a client wants. Values are numbers, and 0 stands for "nothing".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Get,
    Put(u64),
    CompareAndSet(u64, u64),
}

/// A request, as it is sent and as it is stored in the log.
#[derive(Clone, Copy, Debug)]
struct Request {
    client: u32,
    /// Goes up with each operation of the client. It stays the same if the client asks again.
    sequence: u64,
    key: u8,
    operation: Operation,
}

impl Request {
    fn encode(self) -> Vec<u8> {
        let (kind, a, b) = match self.operation {
            Operation::Get => (0, 0, 0),
            Operation::Put(value) => (1, value, 0),
            Operation::CompareAndSet(expected, new) => (2, expected, new),
        };
        let mut bytes = vec![kind, self.key];
        bytes.extend(self.client.to_le_bytes());
        for number in [self.sequence, a, b] {
            bytes.extend(number.to_le_bytes());
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let (kind, key) = (reader.u8()?, reader.u8()?);
        let client = reader.u32()?;
        let (sequence, a, b) = (reader.u64()?, reader.u64()?, reader.u64()?);
        let operation = match kind {
            0 => Operation::Get,
            1 => Operation::Put(a),
            2 => Operation::CompareAndSet(a, b),
            _ => return None,
        };
        reader.is_empty().then_some(Self {
            client,
            sequence,
            key,
            operation,
        })
    }
}

/// The state machine. For each key it stores a value, and for each client the last answer.
///
/// A client that gets no answer asks again, maybe another server. Its first request may have
/// been executed all the same, so a command can be in the log twice. Without the stored
/// answers it would be executed twice, and could undo what others have done in between.
#[derive(Debug)]
pub struct Kv {
    /// Whether to remember the answers. Leaving this out is a classic mistake.
    pub sessions: bool,
}

impl Kv {
    fn value_key(key: u8) -> Vec<u8> {
        keys::data(GROUP, &[0, key])
    }

    fn session_key(client: u32) -> Vec<u8> {
        keys::data(GROUP, &[&[1][..], &client.to_le_bytes()].concat())
    }

    fn chain_key() -> Vec<u8> {
        keys::data(GROUP, &[2])
    }

    fn number<F: DiskFile>(state: &ReadView<F>, key: &[u8]) -> aegis_storage::Result<u64> {
        let bytes = state.get(key)?;
        Ok(bytes.map_or(0, |bytes| u64::from_le_bytes(bytes.try_into().unwrap())))
    }
}

impl StateMachine for Kv {
    fn apply<F: DiskFile>(
        &mut self,
        state: &ReadView<F>,
        command: &[u8],
        batch: &mut WriteBatch,
    ) -> aegis_storage::Result<Vec<u8>> {
        // A fingerprint of all commands so far. It shows whether all replicas have applied
        // the same ones, each exactly once.
        let chain = Self::number(state, &Self::chain_key())?;
        let chain = hash64(&[&chain.to_le_bytes()[..], command].concat());
        batch.put(Self::chain_key(), chain.to_le_bytes());

        let request = Request::decode(command).unwrap();
        let session = Self::session_key(request.client);
        if let Some(last) = state.get(&session)?.filter(|_| self.sessions) {
            let (sequence, reply) = last.split_at(8);
            let sequence = u64::from_le_bytes(sequence.try_into().unwrap());
            if request.sequence <= sequence {
                // If it is older than the last one, the client no longer waits for an answer.
                return Ok(reply.to_vec());
            }
        }
        let key = Self::value_key(request.key);
        let current = Self::number(state, &key)?;
        let new = match request.operation {
            Operation::Get => None,
            Operation::Put(value) => Some(value),
            Operation::CompareAndSet(expected, new) => (current == expected).then_some(new),
        };
        // The answer is empty if the value was set, and the current value if not.
        let reply = if let Some(new) = new {
            batch.put(key, new.to_le_bytes());
            Vec::new()
        } else {
            current.to_le_bytes().to_vec()
        };
        batch.put(
            session,
            [&request.sequence.to_le_bytes()[..], &reply].concat(),
        );
        Ok(reply)
    }

    fn read<F: DiskFile>(
        &self,
        state: &ReadView<F>,
        query: &[u8],
    ) -> aegis_storage::Result<Vec<u8>> {
        let value = Self::number(state, &Self::value_key(query[0]))?;
        Ok(value.to_le_bytes().to_vec())
    }
}

/// Who has voted for whom: term, voter, candidate. This is what the voters really sent, so it
/// also covers what they may have forgotten in a crash.
pub type Votes = Arc<Mutex<BTreeMap<(u64, NodeId), NodeId>>>;

pub struct Server<D: Disk> {
    pub replica: Replica<D, Kv>,
    /// Different after each start.
    pub life: u64,
    /// Who waits for the answer with this ticket, and the number of the request.
    waiting: BTreeMap<u64, (NodeId, u64)>,
    tickets: u64,
    votes: Votes,
}

impl<D: Disk> Server<D> {
    pub fn start(
        disk: D,
        options: Options,
        config: Config,
        machine: Kv,
        mut rng: Rng,
        votes: &Votes,
    ) -> Result<Self, Fatal> {
        let life = rng.next_u64();
        let engine = Arc::new(Engine::open(disk, options, rng.fork())?);
        Ok(Self {
            replica: Replica::open(engine, GROUP, config, machine, rng)?,
            life,
            waiting: BTreeMap::new(),
            tickets: 0,
            votes: Arc::clone(votes),
        })
    }

    /// The fingerprint of all commands that were applied.
    pub fn chain(&self) -> u64 {
        let view = self.replica.engine().read_view().unwrap();
        Kv::number(&view, &Kv::chain_key()).unwrap()
    }

    fn request(&mut self, from: NodeId, bytes: &[u8], out: &mut Outbox) {
        let request = Request::decode(bytes).unwrap();
        self.tickets += 1;
        let ticket = self.tickets;
        let result = if request.operation == Operation::Get {
            self.replica.read(ticket, vec![request.key])
        } else {
            self.replica.propose(ticket, bytes)
        };
        match result {
            Ok(()) => {
                self.waiting.insert(ticket, (from, request.sequence));
            }
            Err(Refused::NotLeader(leader)) => respond(out, from, request.sequence, Err(leader)),
            Err(Refused::Busy) => respond(out, from, request.sequence, Err(None)),
        }
    }

    fn work(&mut self, out: &mut Outbox) -> Result<(), Fatal> {
        let me = self.replica.raft().id();
        let votes = &self.votes;
        let answers = self.replica.work(&mut |to, message| {
            if message.body == (Body::Vote { granted: true }) {
                let mut votes = votes.lock().unwrap();
                let first = *votes.entry((message.term, me)).or_insert(to);
                assert_eq!(first, to, "RA-7: {me} votes twice in term {}", message.term);
            }
            out.send(to, [&[RAFT][..], &message.encode()].concat());
        })?;
        for (ticket, answer) in answers {
            let Some((client, sequence)) = self.waiting.remove(&ticket) else {
                continue;
            };
            // Thanks to the sessions, it is always safe to ask again.
            let result = match answer {
                Answer::Done(reply) => Ok(reply),
                Answer::Failed | Answer::Unknown => Err(None),
            };
            respond(out, client, sequence, result);
        }
        self.replica.engine().run_background_step()?;
        Ok(())
    }
}

/// Sends the answer, or who else to ask.
fn respond(
    out: &mut Outbox,
    client: NodeId,
    sequence: u64,
    result: Result<Vec<u8>, Option<NodeId>>,
) {
    let mut bytes = vec![RESPONSE, u8::from(result.is_ok())];
    bytes.extend(sequence.to_le_bytes());
    match result {
        Ok(reply) => put_prefixed(&mut bytes, &reply),
        Err(leader) => bytes.extend(leader.map_or(u32::MAX, |id| id.0).to_le_bytes()),
    }
    out.send(client, bytes);
}

/// What the clients do. It is different in every run.
#[derive(Clone, Copy, Debug)]
pub struct Workload {
    /// The servers are the first nodes.
    pub servers: u32,
    pub clients: u32,
    /// For each client.
    pub operations: u32,
    pub keys: u64,
    /// Out of 10 operations.
    pub writes: u64,
    /// After how many milliseconds a client asks again, on average.
    pub repeat: u64,
    /// After how many milliseconds a client gives up.
    pub patience: u64,
    /// How many milliseconds a client rests between two operations, at most.
    pub rest: u64,
}

pub struct Client {
    number: u32,
    rng: Rng,
    history: Arc<Mutex<History>>,
    pub workload: Workload,
    /// Operations that were not started yet.
    pub remaining: u32,
    sequence: u64,
    current: Option<Current>,
    /// Where the leader probably is.
    server: NodeId,
    /// The last value seen for each key.
    seen: BTreeMap<u8, u64>,
    /// When the next operation starts, or when the current request is repeated.
    next: Time,
}

struct Current {
    call: CallId,
    request: Request,
    deadline: Time,
}

impl Client {
    pub fn new(
        number: u32,
        workload: Workload,
        mut rng: Rng,
        history: &Arc<Mutex<History>>,
    ) -> Self {
        Self {
            number,
            history: Arc::clone(history),
            workload,
            remaining: workload.operations,
            sequence: 0,
            current: None,
            server: NodeId(rng.below(workload.servers.into()) as u32),
            rng,
            seen: BTreeMap::new(),
            next: Time::default(),
        }
    }

    pub fn is_done(&self) -> bool {
        self.remaining == 0 && self.current.is_none()
    }

    fn start_operation(&mut self, now: Time, out: &mut Outbox) {
        self.remaining -= 1;
        self.sequence += 1;
        let key = self.rng.below(self.workload.keys) as u8;
        // Every value is written only once, so that a read shows which write it has seen.
        let value = u64::from(self.number + 1) * 1_000_000 + self.sequence;
        let (operation, call) = if !self.rng.chance(self.workload.writes, 10) {
            (Operation::Get, Call::Get)
        } else if self.rng.chance(1, 3) {
            let expected = self.seen.get(&key).copied().unwrap_or(0);
            let call = Call::CompareAndSet {
                expected: text(expected),
                new: text(value),
            };
            (Operation::CompareAndSet(expected, value), call)
        } else {
            (Operation::Put(value), Call::Put(text(value)))
        };
        out.note(|| format!("client {} starts: {call} for key {key}", self.number));
        self.current = Some(Current {
            call: self.history.lock().unwrap().start([key], call),
            request: Request {
                client: self.number,
                sequence: self.sequence,
                key,
                operation,
            },
            deadline: now + Duration::from_millis(self.workload.patience),
        });
        self.ask(now, out);
    }

    fn ask(&mut self, now: Time, out: &mut Outbox) {
        let average = self.workload.repeat;
        self.next = now + Duration::from_millis(self.rng.range(average / 2..average * 3 / 2));
        if let Some(current) = &self.current {
            let bytes = current.request.encode();
            out.send(self.server, [&[REQUEST][..], &bytes].concat());
        }
    }

    fn wake(&mut self, now: Time, out: &mut Outbox) {
        match &self.current {
            Some(current) if now >= current.deadline => {
                out.note(|| format!("client {} gives up", self.number));
                self.rest(now);
            }
            Some(_) if now >= self.next => {
                self.server = NodeId(self.rng.below(self.workload.servers.into()) as u32);
                self.ask(now, out);
            }
            None if self.remaining > 0 => self.start_operation(now, out),
            _ => {}
        }
    }

    fn rest(&mut self, now: Time) {
        self.current = None;
        self.next = now + Duration::from_millis(self.rng.below(self.workload.rest + 1));
    }

    fn receive(&mut self, now: Time, bytes: &[u8], out: &mut Outbox) -> Option<()> {
        let mut reader = Reader::new(bytes);
        let done = reader.u8()? == 1;
        let current = self.current.as_ref()?;
        let (request, call) = (current.request, current.call);
        if reader.u64()? != request.sequence {
            return None;
        }
        if !done {
            let leader = reader.u32()?;
            if leader != u32::MAX && leader != self.server.0 {
                self.server = NodeId(leader);
                self.ask(now, out);
            }
            return None;
        }
        let answer = reader.prefixed()?;
        let found = answer.try_into().map(u64::from_le_bytes).ok();
        let value = match request.operation {
            Operation::Put(new) | Operation::CompareAndSet(_, new) => found.unwrap_or(new),
            Operation::Get => found.unwrap(),
        };
        self.seen.insert(request.key, value);
        let reply = found.map_or(Reply::Done, |found| Reply::Value(text(found)));
        out.note(|| format!("client {} is done: {reply}", self.number));
        self.history.lock().unwrap().finish(call, reply);
        self.rest(now);
        None
    }
}

fn text(value: u64) -> Option<Vec<u8>> {
    (value != 0).then(|| value.to_string().into_bytes())
}

pub enum Program<D: Disk> {
    Server(Box<Server<D>>),
    Client(Box<Client>),
}

impl<D: Disk> Process for Program<D> {
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
        match (self, event) {
            (Self::Server(server), Event::Wake) => {
                server.replica.tick(now);
                server.work(out)?;
            }
            (Self::Server(server), Event::Message { from, bytes }) => {
                let (kind, bytes) = bytes.split_first().unwrap();
                if *kind == RAFT {
                    let message = Message::decode(bytes).unwrap();
                    server.replica.receive(now, from, message);
                } else {
                    server.request(from, bytes, out);
                }
            }
            (Self::Client(client), Event::Wake) => client.wake(now, out),
            (Self::Client(client), Event::Message { bytes, .. }) => {
                client.receive(now, &bytes[1..], out);
            }
        }
        Ok(())
    }

    fn wake_at(&self) -> Option<Time> {
        match self {
            Self::Server(server) => Some(server.replica.wake_at()),
            Self::Client(client) => match &client.current {
                Some(current) => Some(client.next.min(current.deadline)),
                None => (client.remaining > 0).then_some(client.next),
            },
        }
    }
}
