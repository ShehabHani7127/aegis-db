//! Runs a [`Process`] on a real network, with a real clock.
//!
//! This is the other driver, next to the simulator. `DESIGN.md` section 3.5 describes it.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use aegis_env::{Event, Fatal, NodeId, Outbox, Process, Time};
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use crate::wire::{self, Hello, MAX_MESSAGE_BYTES};

/// How many messages may wait for the program, and for each connection.
const QUEUE: usize = 1_024;

/// How many messages a program gets in a row while a wake-up is due.
const BATCH: usize = 256;

/// How long to wait for a new connection, and for its first bytes.
const PATIENCE: Duration = Duration::from_secs(5);

/// How long to wait before trying to connect again. It doubles with each failure.
const SHORTEST_PAUSE: Duration = Duration::from_millis(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// Which nodes exist, and where.
#[derive(Clone, Debug)]
pub struct Cluster {
    /// Different for each cluster, so that messages never end up in the wrong one.
    pub id: u64,
    /// Where each node listens.
    pub addresses: BTreeMap<NodeId, SocketAddr>,
}

/// A program that runs on this machine and talks to other nodes over TCP.
///
/// The program has a thread of its own, because it waits for its disk, and nobody else should
/// have to wait with it. The connections are tasks of the `tokio` runtime.
///
/// Dropping a node stops it soon, but only [`stop`](Self::stop) waits until it has let go of its
/// disk and its address.
#[derive(Debug)]
pub struct Node {
    inbox: mpsc::Sender<Input>,
    report: oneshot::Receiver<Result<(), Fatal>>,
    result: Option<Result<(), Fatal>>,
    network: JoinSet<()>,
}

/// What the thread of the program is waiting for.
#[derive(Debug)]
enum Input {
    Message { from: NodeId, bytes: Vec<u8> },
    Stop,
}

impl Node {
    /// Starts a node. `listener` must be bound to the address that the others know.
    ///
    /// `start` creates the program on its own thread. It may take its time to recover from what
    /// is on the disk.
    ///
    /// # Errors
    ///
    /// Fails if the operating system does not start another thread.
    ///
    /// # Panics
    ///
    /// Panics if this is not called inside a `tokio` runtime.
    pub fn start<P: Process>(
        id: NodeId,
        cluster: &Cluster,
        listener: TcpListener,
        start: impl FnOnce() -> Result<P, Fatal> + Send + 'static,
    ) -> io::Result<Self> {
        let mut network = JoinSet::new();
        let (inbox, events) = mpsc::channel(QUEUE);
        network.spawn(listen(listener, id, cluster.clone(), inbox.clone()));
        let mut links = BTreeMap::new();
        for (&to, &address) in &cluster.addresses {
            let (sender, messages) = mpsc::channel(QUEUE);
            let hello = Hello {
                cluster: cluster.id,
                from: id,
                to,
            };
            network.spawn(connect(address, hello, messages));
            links.insert(to, sender);
        }

        let (sender, report) = oneshot::channel();
        let runtime = Handle::current();
        let run = move || {
            // The program is gone before the report arrives, and its disk is free again.
            let result = start().and_then(|program| run(program, events, &links, &runtime));
            // If nobody wants to know, that is fine.
            let _ = sender.send(result);
        };
        thread::Builder::new().name(id.to_string()).spawn(run)?;
        Ok(Self {
            inbox,
            report,
            result: None,
            network,
        })
    }

    /// Waits until the program ends by itself, which happens only if it cannot go on.
    ///
    /// # Errors
    ///
    /// Returns the reason why the program ended.
    pub async fn wait(&mut self) -> Result<(), Fatal> {
        if self.result.is_none() {
            let result = (&mut self.report).await;
            self.result = Some(result.unwrap_or_else(|_| Err(Fatal::new("the program panicked"))));
        }
        self.result.clone().unwrap_or(Ok(()))
    }

    /// Stops the program without telling it, like `kill -9`. Afterwards its disk and its
    /// address can be used again.
    ///
    /// # Errors
    ///
    /// Returns the reason if the program had ended before.
    pub async fn stop(mut self) -> Result<(), Fatal> {
        // This fails if the program has ended already.
        let _ = self.inbox.send(Input::Stop).await;
        let result = self.wait().await;
        self.network.shutdown().await;
        result
    }
}

/// Runs a program until somebody stops it.
fn run<P: Process>(
    mut program: P,
    mut events: mpsc::Receiver<Input>,
    links: &BTreeMap<NodeId, mpsc::Sender<Vec<u8>>>,
    runtime: &Handle,
) -> Result<(), Fatal> {
    let start = Instant::now();
    let clock = || Time::default() + start.elapsed();
    let handle = |program: &mut P, event: Event<'_>| {
        let mut out = Outbox::default();
        program.handle(clock(), event, &mut out)?;
        for (to, bytes) in out.into_parts().0 {
            if bytes.len() > MAX_MESSAGE_BYTES {
                let length = bytes.len();
                return Err(Fatal::new(format!("a message of {length} bytes to {to}")));
            }
            if let Some(link) = links.get(&to) {
                // If the queue is full, the message is lost. Programs have to live with that
                // anyway, and waiting for one slow receiver would punish all the others.
                let _ = link.try_send(bytes);
            }
        }
        Ok(())
    };
    let mut in_a_row = 0;
    loop {
        // Messages that are here already go first. A program that syncs its disk when it wakes
        // up can then do this once for all of them. But if they never stop, it must not starve.
        let waiting = if in_a_row < BATCH {
            events.try_recv().ok()
        } else {
            None
        };
        let input = if waiting.is_some() {
            in_a_row += 1;
            waiting
        } else {
            in_a_row = 0;
            let now = clock();
            match program.wake_at() {
                Some(at) if at <= now => {
                    handle(&mut program, Event::Wake)?;
                    continue;
                }
                Some(at) => {
                    let next = async { timeout(at.since(now), events.recv()).await };
                    match runtime.block_on(next) {
                        Ok(input) => input,
                        Err(_) => continue,
                    }
                }
                None => runtime.block_on(events.recv()),
            }
        };
        match input {
            Some(Input::Message { from, bytes }) => {
                let bytes = &bytes;
                handle(&mut program, Event::Message { from, bytes })?;
            }
            Some(Input::Stop) | None => return Ok(()),
        }
    }
}

/// Accepts connections from other nodes.
async fn listen(listener: TcpListener, me: NodeId, cluster: Cluster, inbox: mpsc::Sender<Input>) {
    let mut connections = JoinSet::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let (known, inbox) = (cluster.clone(), inbox.clone());
                // An error ends the connection, and the other side opens a new one.
                connections.spawn(async move { receive(stream, me, &known, &inbox).await.err() });
            }
            // Too many open files, for example. This may get better.
            Err(_) => sleep(LONGEST_PAUSE).await,
        }
        // Forget those that have ended.
        while connections.try_join_next().is_some() {}
    }
}

/// Passes the messages from one connection on to the program.
async fn receive(
    stream: TcpStream,
    me: NodeId,
    cluster: &Cluster,
    inbox: &mpsc::Sender<Input>,
) -> io::Result<()> {
    let mut stream = BufReader::new(stream);
    let hello = timeout(PATIENCE, Hello::read(&mut stream)).await??;
    let from = hello.from;
    if hello.cluster != cluster.id || hello.to != me || !cluster.addresses.contains_key(&from) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    loop {
        let bytes = wire::read_message(&mut stream).await?;
        // If the program is too slow, this waits. Then TCP slows the sender down.
        if inbox.send(Input::Message { from, bytes }).await.is_err() {
            return Ok(());
        }
    }
}

/// Sends messages to one other node, and connects again whenever that is necessary.
async fn connect(address: SocketAddr, hello: Hello, mut messages: mpsc::Receiver<Vec<u8>>) {
    let mut pause = SHORTEST_PAUSE;
    while let Some(first) = messages.recv().await {
        if let Ok(Ok(stream)) = timeout(PATIENCE, open(address, hello)).await {
            let opened = Instant::now();
            if transmit(stream, first, &mut messages).await.is_ok() {
                return;
            }
            // If the other side hangs up at once, trying again quickly will not help.
            if opened.elapsed() > LONGEST_PAUSE {
                pause = SHORTEST_PAUSE;
            }
        }
        // Whatever is sent in the meantime is lost. Old messages would only be in the way of
        // new ones later.
        let discard = async { while messages.recv().await.is_some() {} };
        if timeout(pause, discard).await.is_ok() {
            return;
        }
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

async fn open(address: SocketAddr, hello: Hello) -> io::Result<BufWriter<TcpStream>> {
    let stream = TcpStream::connect(address).await?;
    // If nobody listens at a local port, the system may pick just this port for our side. Then
    // the connection leads back to itself, and keeps the real owner from using its port.
    if stream.local_addr()? == stream.peer_addr()? {
        return Err(io::ErrorKind::ConnectionRefused.into());
    }
    // Do not wait for more data before sending a small packet.
    stream.set_nodelay(true)?;
    let mut stream = BufWriter::new(stream);
    hello.write(&mut stream).await?;
    Ok(stream)
}

/// Sends messages until the program ends, or until the connection breaks.
async fn transmit(
    mut stream: BufWriter<TcpStream>,
    first: Vec<u8>,
    messages: &mut mpsc::Receiver<Vec<u8>>,
) -> io::Result<()> {
    let mut next = Some(first);
    while let Some(message) = next {
        wire::write_message(&mut stream, &message).await?;
        // Messages that are waiting already can travel in the same packet.
        next = match messages.try_recv() {
            Ok(message) => Some(message),
            Err(_) => {
                stream.flush().await?;
                messages.recv().await
            }
        };
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Always wants to be woken up, and remembers how many messages came before each time.
    struct Tired {
        messages: usize,
        batches: std::sync::mpsc::Sender<usize>,
    }

    impl Process for Tired {
        fn handle(&mut self, _: Time, event: Event<'_>, _: &mut Outbox) -> Result<(), Fatal> {
            if event == Event::Wake {
                self.batches.send(self.messages)?;
                self.messages = 0;
            } else {
                self.messages += 1;
            }
            Ok(())
        }

        fn wake_at(&self) -> Option<Time> {
            (self.messages > 0).then_some(Time::default())
        }
    }

    #[tokio::test]
    async fn waiting_messages_go_before_a_wake_up_but_not_forever() {
        let (inbox, events) = mpsc::channel(QUEUE);
        for _ in 0..BATCH + 10 {
            let (from, bytes) = (NodeId(1), Vec::new());
            inbox.send(Input::Message { from, bytes }).await.unwrap();
        }
        let (batches, results) = std::sync::mpsc::channel();
        let runtime = Handle::current();
        let program = Tired {
            messages: 0,
            batches,
        };
        let thread = thread::spawn(move || run(program, events, &BTreeMap::new(), &runtime));
        assert_eq!(results.recv().unwrap(), BATCH);
        assert_eq!(results.recv().unwrap(), 10);
        inbox.send(Input::Stop).await.unwrap();
        assert_eq!(thread.join().unwrap(), Ok(()));
    }
}
