//! The key-value store of the chaos tests, but with real files, real sockets and a real clock.
//!
//! The simulator is much better at finding bugs in Raft. This test shows that the same programs
//! also work outside of it.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

#[path = "../../aegis-cluster/tests/kv/mod.rs"]
mod kv;

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fs, mem};

use aegis_env::{Event, Fatal, NodeId, Outbox, Process, Rng, Time};
use aegis_raft::{Config, Role};
use aegis_server::{Cluster, Node, OsDisk};
use aegis_sim::{History, Verdict};
use aegis_storage::Options;
use kv::{Client, Kv, Program, Server, Votes, Workload};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::yield_now;
use tokio::time::timeout;

const SERVERS: u32 = 3;
const CLIENTS: u32 = 4;
const OPERATIONS: u32 = 300;

/// What the programs do at the moment, for the test to see.
#[derive(Clone, Debug, Default)]
struct Status {
    servers: BTreeMap<NodeId, ServerStatus>,
    answers: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ServerStatus {
    term: u64,
    leads: bool,
    applied: u64,
    /// The fingerprint of all commands so far.
    chain: u64,
}

/// Runs a program and publishes its status after each event.
struct Watched {
    id: NodeId,
    program: Program<OsDisk>,
    history: Arc<Mutex<History>>,
    status: Arc<watch::Sender<Status>>,
}

impl Process for Watched {
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
        self.program.handle(now, event, out)?;
        match &self.program {
            Program::Server(server) => {
                let raft = server.replica.raft();
                let new = ServerStatus {
                    term: raft.term(),
                    leads: raft.role() == Role::Leader,
                    applied: server.replica.applied(),
                    chain: server.chain(),
                };
                self.status.send_if_modified(|status| {
                    let old = status.servers.insert(self.id, new.clone());
                    old != Some(new)
                });
            }
            Program::Client(_) => {
                let answers = self.history.lock().unwrap().answers();
                self.status.send_if_modified(|status| {
                    mem::replace(&mut status.answers, answers) < answers
                });
            }
        }
        Ok(())
    }

    fn wake_at(&self) -> Option<Time> {
        self.program.wake_at()
    }
}

struct Test {
    cluster: Cluster,
    history: Arc<Mutex<History>>,
    votes: Votes,
    status: Arc<watch::Sender<Status>>,
    starts: u64,
}

impl Test {
    fn start_server(&mut self, id: NodeId, listener: TcpListener) -> Node {
        self.starts += 1;
        let mut config = Config::new(id, (0..SERVERS).map(NodeId));
        config.election_timeout = Duration::from_millis(200);
        config.leader_timeout = config.election_timeout;
        config.heartbeat_interval = Duration::from_millis(40);
        // Small enough that a server that was down sometimes needs a snapshot.
        config.max_log_bytes = 2_000;
        let (rng, votes) = (Rng::from_seed(self.starts), Arc::clone(&self.votes));
        self.start(id, listener, move || {
            let disk = OsDisk::open(directory(id))?;
            let machine = Kv { sessions: true };
            let server = Server::start(disk, Options::default(), config, machine, rng, &votes)?;
            Ok(Program::Server(Box::new(server)))
        })
    }

    fn start_client(&self, number: u32, listener: TcpListener) -> Node {
        let workload = Workload {
            servers: SERVERS,
            clients: CLIENTS,
            operations: OPERATIONS,
            keys: 3,
            writes: 5,
            repeat: 100,
            patience: 60_000,
            rest: 1,
        };
        let rng = Rng::from_seed(1_000 + u64::from(number));
        let client = Client::new(number, workload, rng, &self.history);
        let start = move || Ok(Program::Client(Box::new(client)));
        self.start(NodeId(SERVERS + number), listener, start)
    }

    fn start(
        &self,
        id: NodeId,
        listener: TcpListener,
        start: impl FnOnce() -> Result<Program<OsDisk>, Fatal> + Send + 'static,
    ) -> Node {
        let (history, status) = (Arc::clone(&self.history), Arc::clone(&self.status));
        let start = move || {
            Ok(Watched {
                id,
                program: start()?,
                history,
                status,
            })
        };
        Node::start(id, &self.cluster, listener, start).unwrap()
    }

    /// Waits until the status looks like this.
    async fn until(&self, what: &str, condition: impl FnMut(&Status) -> bool) -> Status {
        let mut status = self.status.subscribe();
        let result = timeout(Duration::from_secs(60), status.wait_for(condition)).await;
        match result {
            Ok(status) => status.unwrap().clone(),
            Err(_) => panic!("no {what}: {:?}", self.status.borrow()),
        }
    }
}

fn directory(id: NodeId) -> PathBuf {
    let name = format!("cluster-{id}");
    PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name)
}

/// While a server is down, a connection of somebody else may use its port for a moment.
async fn listen_again(cluster: &Cluster, id: NodeId) -> TcpListener {
    loop {
        match TcpListener::bind(cluster.addresses[&id]).await {
            Ok(listener) => return listener,
            Err(error) if error.kind() == ErrorKind::AddrInUse => yield_now().await,
            Err(error) => panic!("{error}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_cluster_survives_the_death_of_its_leaders() {
    let mut listeners = BTreeMap::new();
    for id in (0..SERVERS + CLIENTS).map(NodeId) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        listeners.insert(id, listener);
    }
    let addresses = listeners
        .iter()
        .map(|(&id, listener)| (id, listener.local_addr().unwrap()));
    let mut test = Test {
        cluster: Cluster {
            id: std::process::id().into(),
            addresses: addresses.collect(),
        },
        history: Arc::default(),
        votes: Votes::default(),
        status: Arc::new(watch::Sender::new(Status::default())),
        starts: 0,
    };
    let (mut servers, mut clients) = (BTreeMap::new(), Vec::new());
    for (id, listener) in listeners {
        if id.0 < SERVERS {
            if directory(id).exists() {
                fs::remove_dir_all(directory(id)).unwrap();
            }
            servers.insert(id, test.start_server(id, listener));
        } else {
            clients.push(test.start_client(id.0 - SERVERS, listener));
        }
    }

    for round in 1..=5 {
        let busy = |status: &Status| {
            status.answers >= round * 200 - 100 && status.servers.values().any(|s| s.leads)
        };
        let status = test.until("leader", busy).await;
        let leaders = status.servers.iter().filter(|(_, server)| server.leads);
        let (&leader, _) = leaders.max_by_key(|(_, server)| server.term).unwrap();
        servers.remove(&leader).unwrap().stop().await.unwrap();
        test.status.send_modify(|status| {
            status.servers.remove(&leader);
        });
        // The others go on without it.
        let answers = test.status.borrow().answers + 50;
        test.until("progress", |status| status.answers >= answers)
            .await;
        let listener = listen_again(&test.cluster, leader).await;
        servers.insert(leader, test.start_server(leader, listener));
    }

    let all = (CLIENTS * OPERATIONS) as usize;
    test.until("end", |status| status.answers == all).await;
    let agreement = |status: &Status| {
        let mut states = status.servers.values().map(|s| (s.applied, s.chain));
        let first = states.next();
        status.servers.len() == SERVERS as usize && states.all(|state| Some(state) == first)
    };
    test.until("agreement", agreement).await;
    for node in clients.into_iter().chain(servers.into_values()) {
        node.stop().await.unwrap();
    }
    let verdict = test.history.lock().unwrap().check(1_000_000);
    assert!(verdict == Verdict::Linearizable, "{verdict}");
}
