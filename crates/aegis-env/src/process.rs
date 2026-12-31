//! The interface between a program and whatever runs it: the simulator or a real server.

use std::fmt;
use std::ops::Add;
use std::time::Duration;

/// The number of a machine in the cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeId(pub u32);

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "n{}", self.0)
    }
}

/// A moment on the clock of one machine, in microseconds.
///
/// The clock never goes backwards while a program runs, and that is all one may assume. It
/// starts anywhere, runs a little too fast or too slow, can jump forward, and starts anew
/// after a restart. So times from different machines, or from before a crash, must never be
/// compared, and time may decide only *when* something is tried, not whether it is safe.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time(u64);

impl Time {
    /// The moment this many microseconds after the clock's zero.
    #[must_use]
    pub const fn from_micros(micros: u64) -> Self {
        Self(micros)
    }

    /// Microseconds since the clock's zero.
    #[must_use]
    pub const fn as_micros(self) -> u64 {
        self.0
    }

    /// The time that passed since an earlier moment, or zero if that one is not earlier.
    #[must_use]
    pub const fn since(self, earlier: Self) -> Duration {
        Duration::from_micros(self.0.saturating_sub(earlier.0))
    }
}

impl Add<Duration> for Time {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        let micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(micros))
    }
}

/// Shows seconds.
impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:06}", self.0 / 1_000_000, self.0 % 1_000_000)
    }
}

/// A program that runs on a node, written as a reaction to events.
///
/// It has no access to a clock, a network or threads. Whoever runs it, the *driver*, tells it
/// what time it is and what happened, and carries out what it asks for. In a simulation the
/// driver is a loop with a fake clock and a fake network. In production it is a real server.
/// The program cannot tell the difference.
///
/// The disk is the exception. A program holds a [`Disk`](crate::Disk) and uses it directly,
/// because the order of writes and syncs is part of its logic.
pub trait Process {
    /// Reacts to an event. `now` is never earlier than in the previous call.
    ///
    /// Messages in `out` may be sent at any time, even if a later step of the same call fails.
    /// So everything that a message promises has to be durable *before* the message is added.
    ///
    /// After an error the program is not called again. It can only be started anew from what
    /// is on its disk.
    fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal>;

    /// When the program wants to receive [`Event::Wake`]. The driver asks again after every
    /// event, so the answer may change at any time. `None` means never.
    fn wake_at(&self) -> Option<Time>;
}

/// Something that happened to a [`Process`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// The time given by [`Process::wake_at`] has come.
    Wake,
    /// A message arrived. The network may lose, delay, reorder and duplicate messages.
    Message {
        /// The sender.
        from: NodeId,
        /// The contents, exactly as sent.
        bytes: &'a [u8],
    },
}

/// Collects what a [`Process`] wants its driver to do.
#[derive(Debug, Default)]
pub struct Outbox {
    messages: Vec<(NodeId, Vec<u8>)>,
    notes: Option<Vec<String>>,
}

impl Outbox {
    /// Creates an empty outbox that also keeps notes.
    #[must_use]
    pub fn with_notes() -> Self {
        Self {
            messages: Vec::new(),
            notes: Some(Vec::new()),
        }
    }

    /// Sends a message. There is no guarantee that it arrives.
    pub fn send(&mut self, to: NodeId, bytes: Vec<u8>) {
        self.messages.push((to, bytes));
    }

    /// Explains what the program is doing, for people who read the trace. The text is
    /// created only if somebody wants to see it.
    pub fn note(&mut self, text: impl FnOnce() -> String) {
        if let Some(notes) = &mut self.notes {
            notes.push(text());
        }
    }

    /// The messages so far, in the order in which they were sent.
    #[must_use]
    pub fn messages(&self) -> &[(NodeId, Vec<u8>)] {
        &self.messages
    }

    /// Returns the messages in the order in which they were sent, and the notes.
    #[must_use]
    pub fn into_parts(self) -> (Vec<(NodeId, Vec<u8>)>, Vec<String>) {
        (self.messages, self.notes.unwrap_or_default())
    }
}

/// The reason why a [`Process`] cannot go on, for example because its disk failed.
///
/// Any error turns into this with `?`.
#[derive(Clone, PartialEq, Eq)]
pub struct Fatal(String);

impl Fatal {
    /// Creates an error from a description.
    pub fn new(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}

impl<E: std::error::Error> From<E> for Fatal {
    fn from(error: E) -> Self {
        Self(error.to_string())
    }
}

impl fmt::Display for Fatal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Fatal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Fatal({:?})", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_does_not_overflow_or_become_negative() {
        let time = Time::from_micros(1_500_000);
        assert_eq!(time.to_string(), "1.500000");
        assert_eq!(
            time + Duration::from_millis(1),
            Time::from_micros(1_501_000)
        );
        assert_eq!(time + Duration::MAX, Time::from_micros(u64::MAX));
        assert_eq!((time + Duration::from_secs(1)).since(time).as_secs(), 1);
        assert_eq!(time.since(time + Duration::from_secs(1)), Duration::ZERO);
    }

    #[test]
    fn notes_cost_nothing_if_nobody_reads_them() {
        Outbox::default().note(|| unreachable!());
        let mut outbox = Outbox::with_notes();
        outbox.note(|| "hello".to_owned());
        outbox.send(NodeId(1), vec![1]);
        let parts = outbox.into_parts();
        assert_eq!(
            parts,
            (vec![(NodeId(1), vec![1])], vec!["hello".to_owned()])
        );
    }
}
