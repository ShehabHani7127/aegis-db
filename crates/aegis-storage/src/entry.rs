//! One version of one key.

use aegis_env::codec::{Reader, put_prefixed};

const PUT: u8 = 1;
const DELETE: u8 = 2;

/// A key with its newest value in some part of the engine, or with a tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) key: Vec<u8>,
    /// The sequence number of the write. Among entries for the same key, the highest wins.
    pub(crate) seq: u64,
    /// `None` is a tombstone: the key was deleted.
    pub(crate) value: Option<Vec<u8>>,
}

/// Appends an operation as it is stored in the WAL: kind, key and, for a put, the value.
pub(crate) fn encode_operation(out: &mut Vec<u8>, key: &[u8], value: Option<&[u8]>) {
    out.push(if value.is_some() { PUT } else { DELETE });
    put_prefixed(out, key);
    if let Some(value) = value {
        put_prefixed(out, value);
    }
}

pub(crate) fn decode_operation<'a>(
    reader: &mut Reader<'a>,
) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let kind = reader.u8()?;
    let key = reader.prefixed()?;
    let value = match kind {
        PUT => Some(reader.prefixed()?),
        DELETE => None,
        _ => return None,
    };
    Some((key, value))
}

/// Appends an entry as it is stored in an `SSTable`: the sequence number, then the
/// operation in the same form as in the WAL.
pub(crate) fn encode_entry(out: &mut Vec<u8>, entry: &Entry) {
    out.extend_from_slice(&entry.seq.to_le_bytes());
    encode_operation(out, &entry.key, entry.value.as_deref());
}

/// Reads only the key of an entry, without copying anything.
pub(crate) fn decode_key(record: &[u8]) -> Option<&[u8]> {
    let mut reader = Reader::new(record);
    let _seq = reader.u64()?;
    let _kind = reader.u8()?;
    reader.prefixed()
}

pub(crate) fn decode_entry(record: &[u8]) -> Option<Entry> {
    let mut reader = Reader::new(record);
    let seq = reader.u64()?;
    let (key, value) = decode_operation(&mut reader)?;
    reader.is_empty().then(|| Entry {
        key: key.to_vec(),
        seq,
        value: value.map(<[u8]>::to_vec),
    })
}
