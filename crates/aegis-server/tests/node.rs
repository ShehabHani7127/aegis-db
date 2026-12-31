//! Runs small programs on real sockets of this machine.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::time::Duration;

use aegis_env::{Event, Fatal, NodeId, Outbox, Process, Time};
use aegis_server::{Cluster, MAX_MESSAGE_BYTES, Node};
use tokio::net::TcpListener;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;

const A: NodeId = NodeId(0);
const B: NodeId = NodeId(1);

/// Sends a message to somebody every millisecond, and reports what it receives.
struct Chatty {
    to: NodeId,
    text: Vec<u8>,
    next: Time,
    received: UnboundedSender<(NodeId, Vec<u8>)>,
}

impl Process for Chatty {
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
        match event {
            Event::Wake => {
                out.send(self.to, self.text.clone());
                self.next = now + Duration::from_millis(1);
            }
            Event::Message { bytes: b"fail", .. } => return Err(Fatal::new("the disk is gone")),
            Event::Message {
                bytes: b"panic", ..
            } => panic!("on purpose"),
            Event::Message { from, bytes } => self.received.send((from, bytes.to_vec()))?,
        }
        Ok(())
    }

    fn wake_at(&self) -> Option<Time> {
        Some(self.next)
    }
}

async fn listeners(count: u32) -> (Cluster, Vec<TcpListener>) {
    let (mut addresses, mut listeners) = (BTreeMap::new(), Vec::new());
    for id in 0..count {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        addresses.insert(NodeId(id), listener.local_addr().unwrap());
        listeners.push(listener);
    }
    (Cluster { id: 1, addresses }, listeners)
}

type Received = UnboundedReceiver<(NodeId, Vec<u8>)>;

fn start(
    id: NodeId,
    cluster: &Cluster,
    listener: TcpListener,
    to: NodeId,
    text: &[u8],
) -> (Node, Received) {
    let (received, messages) = unbounded_channel();
    let text = text.to_vec();
    let program = move || {
        Ok(Chatty {
            to,
            text,
            next: Time::default(),
            received,
        })
    };
    (
        Node::start(id, cluster, listener, program).unwrap(),
        messages,
    )
}

/// Nothing here takes long, unless something is wrong.
async fn soon<T>(what: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(30), what).await.unwrap()
}

#[tokio::test]
async fn a_connection_heals_when_the_other_side_comes_back() {
    let (cluster, mut listeners) = listeners(2).await;
    let (b, mut from_a) = start(B, &cluster, listeners.pop().unwrap(), A, b"hello A");
    let (a, mut from_b) = start(A, &cluster, listeners.pop().unwrap(), B, b"hello B");
    assert_eq!(soon(from_a.recv()).await, Some((A, b"hello B".to_vec())));
    assert_eq!(soon(from_b.recv()).await, Some((B, b"hello A".to_vec())));

    soon(b.stop()).await.unwrap();
    let old = async { while from_b.recv().await.unwrap().1 != b"I am back" {} };
    let listener = TcpListener::bind(cluster.addresses[&B]).await.unwrap();
    let (b, mut from_a) = start(B, &cluster, listener, A, b"I am back");
    soon(old).await;
    assert_eq!(soon(from_a.recv()).await, Some((A, b"hello B".to_vec())));
    soon(a.stop()).await.unwrap();
    soon(b.stop()).await.unwrap();
}

#[tokio::test]
async fn messages_from_strangers_are_ignored() {
    let (cluster, mut listeners) = listeners(4).await;
    let mut others = Vec::new();
    let (b, mut messages) = start(B, &cluster, listeners.remove(1), B, b"to myself");

    // Somebody from another cluster who has the same address book.
    let other = Cluster {
        id: 2,
        ..cluster.clone()
    };
    others.push(start(A, &other, listeners.remove(0), B, b"wrong cluster"));
    // Somebody whom B does not know.
    let mut larger = cluster.clone();
    larger.addresses.insert(NodeId(9), cluster.addresses[&A]);
    others.push(start(
        NodeId(9),
        &larger,
        listeners.remove(0),
        B,
        b"stranger",
    ));
    // Somebody who believes that another node lives at B's address.
    let mut mixed_up = cluster.clone();
    mixed_up.addresses.insert(A, cluster.addresses[&B]);
    others.push(start(
        NodeId(3),
        &mixed_up,
        listeners.remove(0),
        A,
        b"not for B",
    ));

    // They have all had enough time to connect.
    for _ in 0..500 {
        assert_eq!(
            soon(messages.recv()).await,
            Some((B, b"to myself".to_vec()))
        );
    }
    for (node, _) in others {
        soon(node.stop()).await.unwrap();
    }
    soon(b.stop()).await.unwrap();
}

#[tokio::test]
async fn the_reason_why_a_program_ends_is_reported() {
    let too_long = vec![0; MAX_MESSAGE_BYTES + 1];
    let cases = [
        (&b"fail"[..], "the disk is gone"),
        (b"panic", "the program panicked"),
        (&too_long, "a message of 67108865 bytes to n0"),
    ];
    for (text, expected) in cases {
        let (cluster, mut listeners) = listeners(1).await;
        let (mut node, _messages) = start(A, &cluster, listeners.remove(0), A, text);
        let reason = soon(node.wait()).await.unwrap_err();
        assert_eq!(reason.to_string(), expected);
        // It can be asked again, and stopping is still necessary to free the address.
        assert_eq!(soon(node.stop()).await, Err(reason));
        TcpListener::bind(cluster.addresses[&A]).await.unwrap();
    }

    let (cluster, mut listeners) = listeners(1).await;
    let start = || Err::<Chatty, _>(Fatal::new("no such directory"));
    let mut node = Node::start(A, &cluster, listeners.remove(0), start).unwrap();
    let reason = soon(node.wait()).await.unwrap_err();
    assert_eq!(reason.to_string(), "no such directory");
}
