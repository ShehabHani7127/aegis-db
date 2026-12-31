//! The manifest: which files belong to the database. `DESIGN.md` section 4.6 describes
//! the format, and the order of steps that makes replacing it safe.

use aegis_env::{Disk, DiskFile, read_file};

use crate::crc::crc32c;
use crate::table::TableMeta;
use crate::{Error, Result};
use aegis_env::codec::{Reader, put_prefixed};

pub(crate) const FILE_NAME: &str = "MANIFEST";
pub(crate) const TEMPORARY_NAME: &str = "MANIFEST.tmp";
const MAGIC: &[u8; 8] = b"AEGISMAN";
const VERSION: u32 = 1;

/// The state of the database apart from what is in the WAL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Manifest {
    /// Identifies the prefix function that the Bloom filters were built with.
    pub(crate) filter_id: u32,
    pub(crate) next_table_id: u64,
    /// The oldest WAL segment that is still needed.
    pub(crate) first_segment: u64,
    /// The sequence number of the first write that is not in a table.
    pub(crate) next_seq: u64,
    pub(crate) levels: Vec<Vec<TableMeta>>,
}

impl Manifest {
    /// Loads the manifest. There is none if the database was never created.
    pub(crate) fn load<D: Disk>(disk: &D, names: &[String]) -> Result<Option<Self>> {
        if !names.iter().any(|name| name == FILE_NAME) {
            return Ok(None);
        }
        let bytes = read_file(disk, FILE_NAME)?;
        let manifest = Self::decode(&bytes)
            .ok_or_else(|| Error::corruption(FILE_NAME, "wrong checksum or format"))?;
        Ok(Some(manifest))
    }

    /// Atomically replaces the manifest and makes the change durable.
    pub(crate) fn install<D: Disk>(&self, disk: &D) -> Result<()> {
        let mut file = disk.create(TEMPORARY_NAME)?;
        file.append(&self.encode())?;
        file.sync()?;
        disk.rename(TEMPORARY_NAME, FILE_NAME)?;
        disk.sync_dir()?;
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&self.filter_id.to_le_bytes());
        out.extend_from_slice(&self.next_table_id.to_le_bytes());
        out.extend_from_slice(&self.first_segment.to_le_bytes());
        out.extend_from_slice(&self.next_seq.to_le_bytes());
        out.extend_from_slice(&(self.levels.len() as u32).to_le_bytes());
        for level in &self.levels {
            out.extend_from_slice(&(level.len() as u32).to_le_bytes());
            for table in level {
                for field in [
                    table.id,
                    table.size,
                    table.entries,
                    table.min_seq,
                    table.max_seq,
                ] {
                    out.extend_from_slice(&field.to_le_bytes());
                }
                put_prefixed(&mut out, &table.smallest);
                put_prefixed(&mut out, &table.largest);
            }
        }
        let crc = crc32c(&[&out]);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (body, crc) = bytes.split_last_chunk::<4>()?;
        let mut reader = Reader::new(body);
        let valid = crc32c(&[body]).to_le_bytes() == *crc
            && reader.bytes(MAGIC.len())? == MAGIC
            && reader.u32()? == VERSION;
        if !valid {
            return None;
        }
        let mut manifest = Self {
            filter_id: reader.u32()?,
            next_table_id: reader.u64()?,
            first_segment: reader.u64()?,
            next_seq: reader.u64()?,
            levels: Vec::new(),
        };
        for _ in 0..reader.u32()? {
            let mut level = Vec::new();
            for _ in 0..reader.u32()? {
                level.push(TableMeta {
                    id: reader.u64()?,
                    size: reader.u64()?,
                    entries: reader.u64()?,
                    min_seq: reader.u64()?,
                    max_seq: reader.u64()?,
                    smallest: reader.prefixed()?.to_vec(),
                    largest: reader.prefixed()?.to_vec(),
                });
            }
            manifest.levels.push(level);
        }
        reader.is_empty().then_some(manifest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest() -> Manifest {
        Manifest {
            filter_id: 9,
            next_table_id: 8,
            first_segment: 7,
            next_seq: 6,
            levels: vec![
                Vec::new(),
                vec![TableMeta {
                    id: 1,
                    size: 2,
                    entries: 3,
                    min_seq: 4,
                    max_seq: 5,
                    smallest: b"a".to_vec(),
                    largest: b"bc".to_vec(),
                }],
            ],
        }
    }

    /// If this fails, existing databases have become unreadable.
    #[test]
    fn the_format_matches_the_design_document() {
        let word = |value: u64| value.to_le_bytes().to_vec();
        let body = [
            b"AEGISMAN\x01\0\0\0\x09\0\0\0".to_vec(),
            [8, 7, 6].map(word).concat(),
            b"\x02\0\0\0".to_vec(), // levels
            b"\0\0\0\0".to_vec(),   // tables in level 0
            b"\x01\0\0\0".to_vec(), // tables in level 1
            [1, 2, 3, 4, 5].map(word).concat(),
            b"\x01\0\0\0a\x02\0\0\0bc".to_vec(),
        ]
        .concat();
        let encoded = manifest().encode();
        assert_eq!(encoded[..encoded.len() - 4], body);
        assert_eq!(Manifest::decode(&encoded), Some(manifest()));
    }

    #[test]
    fn every_truncation_and_bit_flip_is_detected() {
        let encoded = manifest().encode();
        for position in 0..encoded.len() {
            assert_eq!(Manifest::decode(&encoded[..position]), None);
            let mut damaged = encoded.clone();
            damaged[position] ^= 0x10;
            assert_eq!(Manifest::decode(&damaged), None);
        }
    }
}
