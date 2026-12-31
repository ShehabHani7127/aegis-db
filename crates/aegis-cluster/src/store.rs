//! The Raft state of one replica in the storage engine.

use aegis_env::codec::{Reader, put_prefixed};
use aegis_env::{Disk, DiskFile, NodeId};
use aegis_raft::{Entry, Position, Snapshot, Stored, Vote, Write};
use aegis_storage::{Durability, Engine, Error, ReadView, Result, WriteBatch};

use crate::keys::{self, Field, GroupId};

/// The version of the layout in `keys`, and of all values that are written here.
const VERSION: u8 = 1;

/// Knows what is stored, and turns changes into operations for the engine.
#[derive(Debug)]
pub(crate) struct Store {
    group: GroupId,
    /// The first and the last entry in the engine. If the last one comes before the first one,
    /// there is none.
    first: u64,
    last: u64,
}

impl Store {
    /// Reads everything a replica knew when it stopped.
    pub(crate) fn load<D: Disk>(engine: &Engine<D>, group: GroupId) -> Result<(Self, Stored)> {
        match engine.get(keys::FORMAT)?.as_deref() {
            Some([VERSION]) => {}
            Some(_) => return Err(Error::InvalidArgument("the database has another version")),
            None => {
                // This needs no sync: the engine keeps the order of all writes, so whatever is
                // durable later comes with this.
                let mut batch = WriteBatch::new();
                batch.put(keys::FORMAT, [VERSION]);
                engine.write(&batch, Durability::Buffered)?;
            }
        }
        let view = engine.read_view()?;
        let mut stored = Stored::default();
        let field = |field| view.get(&keys::meta(group, field));
        if let Some(bytes) = field(Field::Vote)? {
            stored.vote = decode_vote(&bytes).ok_or_else(|| damaged(group, "vote"))?;
        }
        if let Some(bytes) = field(Field::Base)? {
            stored.base = decode_position(&bytes).ok_or_else(|| damaged(group, "base"))?;
        }
        if let Some(bytes) = field(Field::Applied)? {
            let applied = bytes.as_slice().try_into().map(u64::from_le_bytes);
            stored.applied = applied.map_err(|_| damaged(group, "applied index"))?;
        }
        let first = stored.base.index + 1;
        for item in view.scan(&keys::log(group, 0), Some(&keys::log_end(group)))? {
            let (key, value) = item?;
            let index = first + stored.entries.len() as u64;
            let entry = Entry::decode(index, &value).filter(|_| key == keys::log(group, index));
            stored
                .entries
                .push(entry.ok_or_else(|| damaged(group, "log"))?);
        }
        let last = stored.base.index + stored.entries.len() as u64;
        Ok((Self { group, first, last }, stored))
    }

    /// Adds the changes to a batch.
    pub(crate) fn add<F: DiskFile>(
        &mut self,
        write: &Write,
        view: &ReadView<F>,
        batch: &mut WriteBatch,
    ) -> Result<()> {
        let group = self.group;
        if let Some(vote) = write.vote {
            batch.put(keys::meta(group, Field::Vote), encode_vote(vote));
        }
        if let Some(snapshot) = &write.snapshot {
            self.replace_state(snapshot, view, batch)?;
        }
        if let Some(from) = write.truncate {
            for index in from..=self.last {
                batch.delete(keys::log(group, index));
            }
            self.last = self.last.min(from - 1);
        }
        if let Some(base) = write.base {
            for index in self.first..=self.last.min(base.index) {
                batch.delete(keys::log(group, index));
            }
            self.first = base.index + 1;
            self.last = self.last.max(base.index);
            batch.put(keys::meta(group, Field::Base), encode_position(base));
        }
        for entry in &write.entries {
            self.last = entry.position.index;
            batch.put(keys::log(group, self.last), entry.encode());
        }
        Ok(())
    }

    /// Notes that the state machine contains everything up to this index. This belongs in the
    /// same batch as the changes of the state machine.
    pub(crate) fn set_applied(&self, index: u64, batch: &mut WriteBatch) {
        batch.put(keys::meta(self.group, Field::Applied), index.to_le_bytes());
    }

    /// Copies the whole state of the group. `position` is the last entry it contains.
    pub(crate) fn snapshot<F: DiskFile>(
        &self,
        view: &ReadView<F>,
        position: Position,
    ) -> Result<Snapshot> {
        let mut data = vec![VERSION];
        for item in self.state(view)? {
            let (key, value) = item?;
            data.push(key[0]);
            put_prefixed(&mut data, &key[keys::prefix(0, self.group).len()..]);
            put_prefixed(&mut data, &value);
        }
        Ok(Snapshot {
            position,
            data: data.into(),
        })
    }

    fn replace_state<F: DiskFile>(
        &self,
        snapshot: &Snapshot,
        view: &ReadView<F>,
        batch: &mut WriteBatch,
    ) -> Result<()> {
        for item in self.state(view)? {
            batch.delete(item?.0);
        }
        let mut reader = Reader::new(&snapshot.data);
        let mut read = || -> Option<()> {
            if reader.u8()? != VERSION {
                return None;
            }
            while !reader.is_empty() {
                // Anything else could overwrite the log.
                let kind = reader
                    .u8()
                    .filter(|kind| keys::STATE_KINDS.contains(kind))?;
                let mut key = keys::prefix(kind, self.group);
                key.extend_from_slice(reader.prefixed()?);
                batch.put(key, reader.prefixed()?);
            }
            Some(())
        };
        read().ok_or_else(|| damaged(self.group, "snapshot"))?;
        self.set_applied(snapshot.position.index, batch);
        Ok(())
    }

    /// All keys and values that belong to the state machine.
    fn state<F: DiskFile>(
        &self,
        view: &ReadView<F>,
    ) -> Result<impl Iterator<Item = Result<(Vec<u8>, Vec<u8>)>>> {
        let scan = |kind| {
            let prefix = keys::prefix(kind, self.group);
            view.scan(&prefix, Some(&keys::after(&prefix)))
        };
        let scans: Vec<_> = keys::STATE_KINDS.map(scan).collect::<Result<_>>()?;
        Ok(scans.into_iter().flatten())
    }
}

fn damaged(group: GroupId, what: &str) -> Error {
    Error::Corruption {
        file: format!("the {what} of group {}", group.0),
        detail: "it cannot be read".to_owned(),
    }
}

fn encode_vote(vote: Vote) -> Vec<u8> {
    let mut bytes = vote.term.to_le_bytes().to_vec();
    if let Some(candidate) = vote.candidate {
        bytes.extend(candidate.0.to_le_bytes());
    }
    bytes
}

fn decode_vote(bytes: &[u8]) -> Option<Vote> {
    let mut reader = Reader::new(bytes);
    let term = reader.u64()?;
    let candidate = if reader.is_empty() {
        None
    } else {
        Some(NodeId(reader.u32()?))
    };
    reader.is_empty().then_some(Vote { term, candidate })
}

fn encode_position(position: Position) -> Vec<u8> {
    [position.term, position.index]
        .map(u64::to_le_bytes)
        .concat()
}

fn decode_position(bytes: &[u8]) -> Option<Position> {
    let mut reader = Reader::new(bytes);
    let (term, index) = (reader.u64()?, reader.u64()?);
    reader.is_empty().then_some(Position { term, index })
}

#[cfg(test)]
mod tests {
    use aegis_env::Rng;
    use aegis_sim::SimDisk;
    use aegis_storage::Options;

    use super::*;

    const GROUP: GroupId = GroupId(1);
    const NEIGHBOR: GroupId = GroupId(2);

    type Contents = Vec<(Vec<u8>, Vec<u8>)>;

    fn engine(pairs: &[(GroupId, &str, &str)]) -> Engine<SimDisk> {
        let rng = Rng::from_seed(1);
        let disk = SimDisk::new(rng.clone());
        let engine = Engine::open(disk, Options::default(), rng).unwrap();
        let mut batch = WriteBatch::new();
        for (group, key, value) in pairs {
            batch.put(keys::data(*group, key.as_bytes()), *value);
        }
        engine.write(&batch, Durability::Buffered).unwrap();
        engine
    }

    fn contents(engine: &Engine<SimDisk>, start: &[u8], end: &[u8]) -> Contents {
        let view = engine.read_view().unwrap();
        let items = view.scan(start, Some(end)).unwrap();
        items.collect::<Result<_>>().unwrap()
    }

    fn write(engine: &Engine<SimDisk>, store: &mut Store, write: &Write) -> Result<()> {
        let mut batch = WriteBatch::new();
        store.add(write, &engine.read_view()?, &mut batch)?;
        engine.write(&batch, Durability::Synced)
    }

    fn entries(term: u64, range: std::ops::RangeInclusive<u64>) -> Vec<Entry> {
        let entry = |index| Entry {
            position: Position { term, index },
            command: Some(vec![term as u8, index as u8].into()),
        };
        range.map(entry).collect()
    }

    #[test]
    fn what_was_written_comes_back() {
        let engine = engine(&[]);
        let (mut store, stored) = Store::load(&engine, GROUP).unwrap();
        assert_eq!(stored, Stored::default());

        let vote = Vote {
            term: 3,
            candidate: Some(NodeId(4)),
        };
        let first = Write {
            vote: Some(vote),
            entries: entries(1, 1..=300),
            ..Write::default()
        };
        write(&engine, &mut store, &first).unwrap();
        // The next leader replaces the end, and a snapshot makes the beginning unnecessary.
        let base = Position {
            term: 1,
            index: 100,
        };
        let second = Write {
            base: Some(base),
            truncate: Some(200),
            entries: entries(2, 200..=201),
            ..Write::default()
        };
        write(&engine, &mut store, &second).unwrap();

        // If it did not know what is gone, it would delete the same entries again each time.
        assert_eq!((store.first, store.last), (101, 201));

        let (loaded, stored) = Store::load(&engine, GROUP).unwrap();
        assert_eq!((loaded.first, loaded.last), (101, 201));
        assert_eq!((stored.vote, stored.base), (vote, base));
        let expected = [entries(1, 101..=199), entries(2, 200..=201)].concat();
        assert_eq!(stored.entries, expected);
        let log = contents(&engine, &keys::log(GROUP, 0), &keys::log_end(GROUP));
        assert_eq!(log.len(), expected.len(), "the old entries are gone");
        let (_, neighbor) = Store::load(&engine, NEIGHBOR).unwrap();
        assert_eq!(neighbor, Stored::default());
    }

    #[test]
    fn a_snapshot_replaces_everything() {
        let source = engine(&[(GROUP, "a", "new"), (GROUP, "b", ""), (NEIGHBOR, "c", "x")]);
        let position = Position { term: 2, index: 9 };
        let (store, _) = Store::load(&source, GROUP).unwrap();
        let view = source.read_view().unwrap();
        let snapshot = store.snapshot(&view, position).unwrap();

        let target = engine(&[
            (GROUP, "a", "old"),
            (GROUP, "deleted", "old"),
            (NEIGHBOR, "a", "neighbor"),
        ]);
        let (mut store, _) = Store::load(&target, GROUP).unwrap();
        let log = Write {
            entries: entries(1, 1..=4),
            ..Write::default()
        };
        write(&target, &mut store, &log).unwrap();
        let install = Write {
            snapshot: Some(snapshot),
            base: Some(position),
            truncate: Some(1),
            entries: entries(3, 10..=10),
            ..Write::default()
        };
        write(&target, &mut store, &install).unwrap();

        let state = contents(&target, &[1], &[5]);
        let expected = [
            (GROUP, "a", "new"),
            (GROUP, "b", ""),
            (NEIGHBOR, "a", "neighbor"),
        ];
        let expected = expected.map(|(group, key, value)| {
            let key = keys::data(group, key.as_bytes());
            (key, value.as_bytes().to_vec())
        });
        assert_eq!(state, expected);
        let (_, stored) = Store::load(&target, GROUP).unwrap();
        assert_eq!((stored.base, stored.applied), (position, 9));
        assert_eq!(stored.entries, entries(3, 10..=10));
    }

    #[test]
    fn a_damaged_snapshot_changes_nothing() {
        let engine = engine(&[(GROUP, "a", "old")]);
        let (mut store, _) = Store::load(&engine, GROUP).unwrap();
        // The log is not part of the state.
        let not_state = [VERSION, 5, 0, 0, 0, 0, 0, 0, 0, 0];
        for data in [&b""[..], &[VERSION + 1], &[VERSION, 1, 9], &not_state] {
            let install = Write {
                snapshot: Some(Snapshot {
                    position: Position::default(),
                    data: data.into(),
                }),
                ..Write::default()
            };
            let error = write(&engine, &mut store, &install).unwrap_err();
            assert!(error.to_string().contains("snapshot"), "{error}");
        }
        assert_eq!(contents(&engine, &[1], &[5]).len(), 1);
    }

    /// Existing databases, and servers with another version of the program, depend on it.
    #[test]
    fn the_format_is_fixed() {
        let vote = |candidate| Vote { term: 3, candidate };
        assert_eq!(encode_vote(vote(None)), [3, 0, 0, 0, 0, 0, 0, 0]);
        let bytes = [3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0];
        assert_eq!(encode_vote(vote(Some(NodeId(4)))), bytes);
        let position = Position { term: 1, index: 2 };
        let bytes = [1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(encode_position(position), bytes);

        let engine = engine(&[(GROUP, "ab", "c")]);
        let (store, _) = Store::load(&engine, GROUP).unwrap();
        let view = engine.read_view().unwrap();
        let snapshot = store.snapshot(&view, position).unwrap();
        let bytes = [1, 1, 2, 0, 0, 0, b'a', b'b', 1, 0, 0, 0, b'c'];
        assert_eq!(*snapshot.data, bytes);
    }

    #[test]
    fn another_version_is_not_touched() {
        let engine = engine(&[]);
        let mut batch = WriteBatch::new();
        batch.put(keys::FORMAT, [VERSION + 1]);
        engine.write(&batch, Durability::Buffered).unwrap();
        assert!(Store::load(&engine, GROUP).is_err());
    }
}
