//! What the members of a group say to each other.

use std::sync::Arc;

use aegis_env::codec::{Reader, put_prefixed};

use crate::log::{Entry, Position};

/// A message from one member of the group to another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The current term of the sender. A receiver with a lower term moves on to this one.
    pub term: u64,
    /// What the sender wants.
    pub body: Body,
}

/// The kinds of messages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// "Your term is over." The new one is in the message. The question is not answered, because
    /// an answer could be mistaken for one that belongs to the new term.
    Outdated,
    /// "Would you vote for me in the next term?" This changes nothing for the receiver.
    PreVote {
        /// The end of the sender's log.
        last: Position,
    },
    /// The answer to `PreVote`.
    PreVoteReply {
        /// Whether the answer is yes.
        granted: bool,
    },
    /// "Vote for me in this term!"
    RequestVote {
        /// The end of the sender's log.
        last: Position,
    },
    /// The answer to `RequestVote`.
    Vote {
        /// Whether the answer is yes.
        granted: bool,
    },
    /// "I am the leader. After the entry at `previous`, these entries follow."
    Append {
        /// The leader numbers its messages like this to know which answers are new.
        round: u64,
        /// The position before the first entry.
        previous: Position,
        /// Everything up to this index is committed.
        commit: u64,
        /// The entries. There may be none: then the message only says that the leader is alive.
        entries: Vec<Entry>,
    },
    /// "My log is the same as yours up to this index, and it is on my disk."
    Accepted {
        /// The round of the message this is an answer to.
        round: u64,
        /// The index.
        matched: u64,
    },
    /// "I do not have the entry at `previous`."
    Rejected {
        /// The round of the message this is an answer to.
        round: u64,
        /// The index of the entry that is missing or different.
        previous: u64,
        /// The logs cannot be the same after this position, but maybe they are up to it.
        hint: Position,
    },
    /// "You are too far behind. This is a part of the state that you should have."
    Chunk {
        /// Like in `Append`.
        round: u64,
        /// The leader's number for this snapshot.
        snapshot: u64,
        /// The last entry whose effect is contained in the snapshot.
        position: Position,
        /// Where in the snapshot this part begins.
        offset: u64,
        /// The part.
        data: Vec<u8>,
        /// Whether this is the last part.
        end: bool,
    },
    /// "I have this much of the snapshot."
    ChunkReceived {
        /// The round of the message this is an answer to.
        round: u64,
        /// The leader's number for this snapshot.
        snapshot: u64,
        /// Where the next part has to begin.
        offset: u64,
    },
}

impl Message {
    /// Returns the message as bytes. All numbers are little-endian.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let kind = match self.body {
            Body::Outdated => 0,
            Body::PreVote { .. } => 1,
            Body::PreVoteReply { .. } => 2,
            Body::RequestVote { .. } => 3,
            Body::Vote { .. } => 4,
            Body::Append { .. } => 5,
            Body::Accepted { .. } => 6,
            Body::Rejected { .. } => 7,
            Body::Chunk { .. } => 8,
            Body::ChunkReceived { .. } => 9,
        };
        out.push(kind);
        put_u64s(&mut out, &[self.term]);
        match &self.body {
            Body::Outdated => {}
            Body::PreVote { last } | Body::RequestVote { last } => {
                put_u64s(&mut out, &[last.term, last.index]);
            }
            Body::PreVoteReply { granted } | Body::Vote { granted } => {
                out.push(u8::from(*granted));
            }
            Body::Append {
                round,
                previous,
                commit,
                entries,
            } => {
                let count = entries.len() as u64;
                put_u64s(
                    &mut out,
                    &[*round, previous.term, previous.index, *commit, count],
                );
                for entry in entries {
                    // The index follows from the position in the message.
                    put_entry(&mut out, entry);
                }
            }
            Body::Accepted { round, matched } => put_u64s(&mut out, &[*round, *matched]),
            Body::Rejected {
                round,
                previous,
                hint,
            } => put_u64s(&mut out, &[*round, *previous, hint.term, hint.index]),
            Body::Chunk {
                round,
                snapshot,
                position,
                offset,
                data,
                end,
            } => {
                let numbers = [*round, *snapshot, position.term, position.index, *offset];
                put_u64s(&mut out, &numbers);
                out.push(u8::from(*end));
                put_prefixed(&mut out, data);
            }
            Body::ChunkReceived {
                round,
                snapshot,
                offset,
            } => put_u64s(&mut out, &[*round, *snapshot, *offset]),
        }
        out
    }

    /// The reverse of [`encode`](Self::encode). Returns `None` if the bytes are not a message.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let kind = reader.u8()?;
        let term = reader.u64()?;
        let body = match kind {
            0 => Body::Outdated,
            1 => Body::PreVote {
                last: position(&mut reader)?,
            },
            2 => Body::PreVoteReply {
                granted: flag(&mut reader)?,
            },
            3 => Body::RequestVote {
                last: position(&mut reader)?,
            },
            4 => Body::Vote {
                granted: flag(&mut reader)?,
            },
            5 => {
                let round = reader.u64()?;
                let previous = position(&mut reader)?;
                let commit = reader.u64()?;
                let mut entries = Vec::new();
                for number in 1..=reader.u64()? {
                    let index = previous.index.checked_add(number)?;
                    entries.push(entry(&mut reader, index)?);
                }
                Body::Append {
                    round,
                    previous,
                    commit,
                    entries,
                }
            }
            6 => Body::Accepted {
                round: reader.u64()?,
                matched: reader.u64()?,
            },
            7 => Body::Rejected {
                round: reader.u64()?,
                previous: reader.u64()?,
                hint: position(&mut reader)?,
            },
            8 => Body::Chunk {
                round: reader.u64()?,
                snapshot: reader.u64()?,
                position: position(&mut reader)?,
                offset: reader.u64()?,
                end: flag(&mut reader)?,
                data: reader.prefixed()?.to_vec(),
            },
            9 => Body::ChunkReceived {
                round: reader.u64()?,
                snapshot: reader.u64()?,
                offset: reader.u64()?,
            },
            _ => return None,
        };
        reader.is_empty().then_some(Self { term, body })
    }
}

impl Entry {
    /// Returns the term and the command as bytes. The index is not included.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_entry(&mut out, self);
        out
    }

    /// The reverse of [`encode`](Self::encode). Returns `None` if the bytes are not an entry.
    #[must_use]
    pub fn decode(index: u64, bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let entry = entry(&mut reader, index)?;
        reader.is_empty().then_some(entry)
    }
}

fn put_u64s(out: &mut Vec<u8>, numbers: &[u64]) {
    for number in numbers {
        out.extend_from_slice(&number.to_le_bytes());
    }
}

fn put_entry(out: &mut Vec<u8>, entry: &Entry) {
    put_u64s(out, &[entry.position.term]);
    out.push(u8::from(entry.command.is_some()));
    if let Some(command) = &entry.command {
        put_prefixed(out, command);
    }
}

fn entry(reader: &mut Reader<'_>, index: u64) -> Option<Entry> {
    let term = reader.u64()?;
    let command = if flag(reader)? {
        Some(Arc::from(reader.prefixed()?))
    } else {
        None
    };
    Some(Entry {
        position: Position { term, index },
        command,
    })
}

fn position(reader: &mut Reader<'_>) -> Option<Position> {
    Some(Position {
        term: reader.u64()?,
        index: reader.u64()?,
    })
}

fn flag(reader: &mut Reader<'_>) -> Option<bool> {
    match reader.u8()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(term: u64, index: u64) -> Position {
        Position { term, index }
    }

    fn examples() -> Vec<Message> {
        let entries = vec![
            Entry {
                position: at(6, 10),
                command: None,
            },
            Entry {
                position: at(7, 11),
                command: Some(Arc::from(*b"hi")),
            },
            Entry {
                position: at(7, 12),
                command: Some(Arc::from([])),
            },
        ];
        let bodies = [
            Body::PreVote { last: at(6, 9) },
            Body::PreVoteReply { granted: true },
            Body::RequestVote { last: at(6, 9) },
            Body::Vote { granted: false },
            Body::Append {
                round: 3,
                previous: at(6, 9),
                commit: 8,
                entries,
            },
            Body::Append {
                round: 3,
                previous: at(0, 0),
                commit: 0,
                entries: Vec::new(),
            },
            Body::Accepted {
                round: 3,
                matched: 12,
            },
            Body::Rejected {
                round: 3,
                previous: 9,
                hint: at(5, 7),
            },
            Body::Chunk {
                round: 3,
                snapshot: 1,
                position: at(6, 9),
                offset: 100,
                data: b"state".to_vec(),
                end: true,
            },
            Body::ChunkReceived {
                round: 3,
                snapshot: 1,
                offset: 105,
            },
            Body::Outdated,
        ];
        bodies.map(|body| Message { term: 7, body }).to_vec()
    }

    #[test]
    fn every_message_survives_the_journey() {
        for message in examples() {
            let bytes = message.encode();
            assert_eq!(Message::decode(&bytes), Some(message.clone()));
            // Neither too short nor too long.
            for len in 0..bytes.len() {
                assert_eq!(Message::decode(&bytes[..len]), None, "{message:?}");
            }
            assert_eq!(Message::decode(&[&bytes[..], &[0]].concat()), None);
        }
    }

    /// Two versions of the program may talk to each other, so the format must not change by
    /// accident.
    #[test]
    fn the_format_is_fixed() {
        let number = |n: u8| [n, 0, 0, 0, 0, 0, 0, 0];
        let expected = [
            &[5][..],
            &number(7),
            &number(3),
            &number(6),
            &number(9),
            &number(8),
            &number(3),
            &number(6),
            &[0],
            &number(7),
            &[1, 2, 0, 0, 0, b'h', b'i'],
            &number(7),
            &[1, 0, 0, 0, 0],
        ];
        assert_eq!(examples()[4].encode(), expected.concat());
    }

    #[test]
    fn a_lie_about_the_number_of_entries_does_no_harm() {
        let mut bytes = examples()[5].encode();
        let count = bytes.len() - 8;
        bytes[count..].fill(0xff);
        assert_eq!(Message::decode(&bytes), None);
    }
}
