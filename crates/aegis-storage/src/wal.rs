//! The write-ahead log. `DESIGN.md` sections 4.3 and 4.4 describe the format, and why
//! recovery can usually tell a torn write from corruption.

use std::io;

use aegis_env::{Disk, DiskFile};

use crate::crc::crc32c;
use crate::{Error, Result, WriteBatch};
use aegis_env::codec::Reader;

pub(crate) const HEADER_LEN: usize = 36;
const MAGIC: &[u8; 8] = b"AEGISWAL";
const VERSION: u32 = 1;
const RECORD_HEADER_LEN: usize = 24;

/// A segment that is being written again by recovery.
pub(crate) const TEMPORARY_NAME: &str = "wal.tmp";

pub(crate) fn file_name(id: u64) -> String {
    format!("{id:016x}.wal")
}

/// Returns the segment id if `name` is a WAL segment.
pub(crate) fn parse_file_name(name: &str) -> Option<u64> {
    let id = u64::from_str_radix(name.strip_suffix(".wal")?, 16).ok()?;
    (file_name(id) == name).then_some(id)
}

/// Appends records to a segment.
#[derive(Debug)]
pub(crate) struct SegmentWriter<F> {
    file: F,
    salt: u32,
}

impl<F: DiskFile> SegmentWriter<F> {
    /// Creates a segment and makes its header and name durable. Only then may it accept
    /// records: recovery treats data after a damaged header as corruption.
    pub(crate) fn create<D: Disk<File = F>>(
        disk: &D,
        id: u64,
        salt: u32,
        first_seq: u64,
    ) -> io::Result<Self> {
        let mut file = disk.create(&file_name(id))?;
        file.append(&encode_header(id, salt, first_seq))?;
        file.sync()?;
        disk.sync_dir()?;
        Ok(Self { file, salt })
    }

    pub(crate) fn append(
        &mut self,
        seq: u64,
        durable_seq: u64,
        batch: &WriteBatch,
    ) -> io::Result<()> {
        self.file
            .append(&encode_record(self.salt, seq, durable_seq, batch))
    }

    pub(crate) fn sync(&mut self) -> io::Result<()> {
        self.file.sync()
    }
}

/// Replaces a segment by a copy of what is valid in it. The copy is durable, but the change of
/// the directory is not yet.
pub(crate) fn rewrite_segment<D: Disk>(disk: &D, id: u64, valid: &[u8]) -> io::Result<()> {
    let mut file = disk.create(TEMPORARY_NAME)?;
    file.append(valid)?;
    file.sync()?;
    disk.rename(TEMPORARY_NAME, &file_name(id))
}

fn encode_header(id: u64, salt: u32, first_seq: u64) -> Vec<u8> {
    let mut header = Vec::with_capacity(HEADER_LEN);
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(&VERSION.to_le_bytes());
    header.extend_from_slice(&salt.to_le_bytes());
    header.extend_from_slice(&id.to_le_bytes());
    header.extend_from_slice(&first_seq.to_le_bytes());
    let crc = crc32c(&[&header]);
    header.extend_from_slice(&crc.to_le_bytes());
    header
}

fn encode_record(salt: u32, seq: u64, durable_seq: u64, batch: &WriteBatch) -> Vec<u8> {
    let mut record = vec![0; RECORD_HEADER_LEN];
    batch.encode(&mut record);
    let len = (record.len() - RECORD_HEADER_LEN) as u32;
    record[4..8].copy_from_slice(&len.to_le_bytes());
    record[8..16].copy_from_slice(&seq.to_le_bytes());
    record[16..24].copy_from_slice(&durable_seq.to_le_bytes());
    let crc = crc32c(&[&salt.to_le_bytes(), &record[4..]]);
    record[..4].copy_from_slice(&crc.to_le_bytes());
    record
}

/// What recovery found in a segment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Segment {
    pub(crate) first_seq: u64,
    /// The sequence number after the last valid record.
    pub(crate) next_seq: u64,
    pub(crate) batches: Vec<(u64, WriteBatch)>,
    /// How many bytes at the end were dropped because a crash damaged them.
    pub(crate) torn_bytes: usize,
}

/// Reads the segment with this id from the contents of its file.
///
/// Returns `None` if the machine crashed while the segment was being created, so that it
/// never held a record.
pub(crate) fn read_segment(id: u64, bytes: &[u8]) -> Result<Option<Segment>> {
    let corruption = |detail: String| Error::corruption(&file_name(id), detail);

    let Some((salt, first_seq)) = decode_header(id, bytes) else {
        if bytes.len() <= HEADER_LEN {
            return Ok(None);
        }
        return Err(corruption("records follow a damaged header".into()));
    };
    let mut segment = Segment {
        first_seq,
        next_seq: first_seq,
        batches: Vec::new(),
        torn_bytes: 0,
    };
    let mut offset = HEADER_LEN;
    while offset < bytes.len() {
        let rest = &bytes[offset..];
        let expected = segment.next_seq;
        let Some(record) = Record::decode(salt, rest) else {
            if was_durable(salt, &rest[1..], expected) {
                return Err(corruption(format!(
                    "the record at offset {offset} is damaged although it was fsynced"
                )));
            }
            segment.torn_bytes = rest.len();
            break;
        };
        if record.seq != expected {
            let found = record.seq;
            return Err(corruption(format!(
                "sequence number {found} at offset {offset}, expected {expected}"
            )));
        }
        let batch = WriteBatch::decode(record.payload)
            .ok_or_else(|| corruption(format!("malformed batch at offset {offset}")))?;
        segment.next_seq += batch.len() as u64;
        segment.batches.push((record.seq, batch));
        offset += RECORD_HEADER_LEN + record.payload.len();
    }
    Ok(Some(segment))
}

fn decode_header(id: u64, bytes: &[u8]) -> Option<(u32, u64)> {
    let mut reader = Reader::new(bytes);
    let magic = reader.bytes(MAGIC.len())?;
    let version = reader.u32()?;
    let salt = reader.u32()?;
    let stored_id = reader.u64()?;
    let first_seq = reader.u64()?;
    let valid = reader.u32()? == crc32c(&[&bytes[..HEADER_LEN - 4]])
        && magic == MAGIC
        && version == VERSION
        && stored_id == id;
    valid.then_some((salt, first_seq))
}

struct RecordHeader {
    crc: u32,
    len: usize,
    seq: u64,
    durable_seq: u64,
}

impl RecordHeader {
    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        Some(Self {
            crc: reader.u32()?,
            len: reader.u32()? as usize,
            seq: reader.u64()?,
            durable_seq: reader.u64()?,
        })
    }
}

struct Record<'a> {
    seq: u64,
    payload: &'a [u8],
}

impl<'a> Record<'a> {
    /// Decodes the record at the start of `bytes`, if there is a valid one.
    fn decode(salt: u32, bytes: &'a [u8]) -> Option<Self> {
        let header = RecordHeader::decode(bytes)?;
        let record = bytes.get(..RECORD_HEADER_LEN.checked_add(header.len)?)?;
        (crc32c(&[&salt.to_le_bytes(), &record[4..]]) == header.crc).then(|| Self {
            seq: header.seq,
            payload: &record[RECORD_HEADER_LEN..],
        })
    }
}

/// Whether some valid record in `bytes` proves that the write with sequence number `seq`
/// had been fsynced.
fn was_durable(salt: u32, bytes: &[u8], seq: u64) -> bool {
    // The damaged record may have a wrong length, so its successor can be anywhere. The
    // cheap checks come first, because a checksum at every offset would be very slow.
    (0..bytes.len()).any(|offset| {
        let candidate = &bytes[offset..];
        RecordHeader::decode(candidate).is_some_and(|header| {
            seq <= header.durable_seq
                && header.durable_seq < header.seq
                && Record::decode(salt, candidate).is_some()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SALT: u32 = 0x5A17_C0DE;

    fn batch(name: &str) -> WriteBatch {
        let mut batch = WriteBatch::new();
        batch.put(name, "value");
        batch
    }

    /// A segment of four records with one operation each. The second record says that
    /// the first was durable, the fourth that all the others were.
    fn segment() -> (Vec<u8>, Vec<usize>) {
        let mut bytes = encode_header(3, SALT, 10);
        let mut offsets = Vec::new();
        for (seq, durable_seq) in [(10, 9), (11, 10), (12, 10), (13, 12)] {
            offsets.push(bytes.len());
            bytes.extend(encode_record(SALT, seq, durable_seq, &batch("k")));
        }
        (bytes, offsets)
    }

    fn read(bytes: &[u8]) -> Segment {
        read_segment(3, bytes).unwrap().unwrap()
    }

    fn is_corruption<T>(result: Result<T>) -> bool {
        matches!(result, Err(Error::Corruption { .. }))
    }

    /// The worked example of `DESIGN.md` section 4.3. If this fails, existing databases
    /// have become unreadable.
    #[test]
    fn the_format_matches_the_design_document() {
        let mut example = WriteBatch::new();
        example.put("k1", "v1").delete("k0");
        let mut bytes = encode_header(1, SALT, 1);
        bytes.extend(encode_record(SALT, 1, 0, &example));
        let expected = [
            0x41, 0x45, 0x47, 0x49, 0x53, 0x57, 0x41, 0x4C, // magic
            1, 0, 0, 0, // version
            0xDE, 0xC0, 0x17, 0x5A, // salt
            1, 0, 0, 0, 0, 0, 0, 0, // segment id
            1, 0, 0, 0, 0, 0, 0, 0, // first sequence number
            0x6A, 0x7C, 0x7C, 0xCD, // crc
            0xC0, 0x6B, 0x2E, 0xCB, // crc
            0x18, 0, 0, 0, // length
            1, 0, 0, 0, 0, 0, 0, 0, // sequence number
            0, 0, 0, 0, 0, 0, 0, 0, // durable sequence number
            2, 0, 0, 0, // number of operations
            1, 2, 0, 0, 0, 0x6B, 0x31, 2, 0, 0, 0, 0x76, 0x31, // put k1 = v1
            2, 2, 0, 0, 0, 0x6B, 0x30, // delete k0
        ];
        assert_eq!(bytes, expected);
        let segment = read_segment(1, &bytes).unwrap().unwrap();
        assert_eq!(segment.batches, [(1, example)]);
        assert_eq!(segment.next_seq, 3);
    }

    #[test]
    fn a_segment_cut_off_anywhere_yields_a_prefix() {
        let (bytes, offsets) = segment();
        for len in HEADER_LEN..=bytes.len() {
            let found = read(&bytes[..len]);
            let ends = offsets[1..].iter().copied().chain([bytes.len()]);
            let complete = ends.filter(|&end| end <= len).count();
            assert_eq!(found.batches.len(), complete);
            assert_eq!(found.next_seq, 10 + complete as u64);
        }
    }

    #[test]
    fn damage_to_a_record_known_to_be_durable_is_corruption() {
        let (bytes, offsets) = segment();
        for damaged in offsets[0]..offsets[3] {
            let mut bytes = bytes.clone();
            bytes[damaged] ^= 1;
            assert!(is_corruption(read_segment(3, &bytes)), "offset {damaged}");
        }
    }

    #[test]
    fn damage_to_a_record_not_known_to_be_durable_ends_the_log() {
        let (bytes, offsets) = segment();
        // Without the fourth record, nothing proves that the second and third were synced.
        let bytes = &bytes[..offsets[3]];
        for damaged in offsets[1]..offsets[2] {
            let mut bytes = bytes.to_vec();
            bytes[damaged] ^= 1;
            let found = read(&bytes);
            assert_eq!(
                found.batches.len(),
                1,
                "a valid record after the hole is dropped"
            );
            assert_eq!(found.torn_bytes, bytes.len() - offsets[1]);
        }
    }

    #[test]
    fn a_value_that_looks_like_a_record_does_not_fool_recovery() {
        // The value claims that everything before it was durable, but it does not know
        // the salt of the segment.
        let forged = encode_record(SALT + 1, 99, 98, &batch("forged"));
        let genuine = encode_record(SALT, 99, 98, &batch("forged"));
        for (value, fooled) in [(forged, false), (genuine, true)] {
            let mut holder = WriteBatch::new();
            holder.put("k", value);
            let mut bytes = encode_header(3, SALT, 10);
            bytes.extend(encode_record(SALT, 10, 9, &holder));
            bytes[HEADER_LEN] ^= 1;
            assert_eq!(is_corruption(read_segment(3, &bytes)), fooled);
        }
    }

    #[test]
    fn a_damaged_header_is_fine_only_if_nothing_follows() {
        let (bytes, _) = segment();
        for offset in 0..HEADER_LEN {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            assert_eq!(read_segment(3, &damaged[..HEADER_LEN]).unwrap(), None);
            assert_eq!(read_segment(3, &damaged[..offset]).unwrap(), None);
            assert!(is_corruption(read_segment(3, &damaged)));
        }
    }

    #[test]
    fn a_segment_under_the_wrong_name_is_rejected() {
        assert!(is_corruption(read_segment(4, &segment().0)));
    }

    #[test]
    fn a_valid_record_out_of_order_is_corruption() {
        let mut bytes = encode_header(3, SALT, 10);
        bytes.extend(encode_record(SALT, 11, 9, &batch("k")));
        assert!(is_corruption(read_segment(3, &bytes)));
    }

    #[test]
    fn file_names_round_trip() {
        assert_eq!(parse_file_name(&file_name(255)), Some(255));
        for name in ["ff.wal", "00000000000000FF.wal", "00000000000000ff.sst"] {
            assert_eq!(parse_file_name(name), None);
        }
    }
}
