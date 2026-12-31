//! `SSTable`s: immutable files of sorted entries. `DESIGN.md` section 4.5 describes the
//! format.

use std::sync::Arc;

use aegis_env::{Disk, DiskFile};

use crate::block::{Block, BlockBuilder};
use crate::bloom::Bloom;
use crate::crc::crc32c;
use crate::entry::{Entry, decode_entry, decode_key, encode_entry};
use crate::{Error, Options, Result};
use aegis_env::codec::{Reader, put_prefixed};

const FOOTER_LEN: usize = 64;
const MAGIC: &[u8; 8] = b"AEGISSST";
const VERSION: u32 = 1;
const CRC_LEN: usize = 4;

/// Finished blocks are collected up to this size before they are written.
const WRITE_BUFFER: usize = 64 * 1024;

pub(crate) fn file_name(id: u64) -> String {
    format!("{id:016x}.sst")
}

/// What the manifest records about a table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableMeta {
    pub(crate) id: u64,
    pub(crate) size: u64,
    pub(crate) entries: u64,
    pub(crate) min_seq: u64,
    pub(crate) max_seq: u64,
    pub(crate) smallest: Vec<u8>,
    pub(crate) largest: Vec<u8>,
}

/// Writes a table. Entries must be added in the order of their keys, one per key.
#[derive(Debug)]
pub(crate) struct TableBuilder<'a, F> {
    options: &'a Options,
    file: F,
    /// Finished blocks that were not written yet.
    buffer: Vec<u8>,
    block: BlockBuilder,
    index: BlockBuilder,
    hashes: Vec<u64>,
    meta: TableMeta,
}

impl<'a, F: DiskFile> TableBuilder<'a, F> {
    pub(crate) fn create<D: Disk<File = F>>(
        disk: &D,
        options: &'a Options,
        id: u64,
    ) -> Result<Self> {
        Ok(Self {
            options,
            file: disk.create(&file_name(id))?,
            buffer: Vec::new(),
            block: BlockBuilder::default(),
            index: BlockBuilder::default(),
            hashes: Vec::new(),
            meta: TableMeta {
                id,
                size: 0,
                entries: 0,
                min_seq: u64::MAX,
                max_seq: 0,
                smallest: Vec::new(),
                largest: Vec::new(),
            },
        })
    }

    pub(crate) fn add(&mut self, entry: &Entry) -> Result<()> {
        let meta = &mut self.meta;
        if meta.entries == 0 {
            meta.smallest.clone_from(&entry.key);
        }
        debug_assert!(meta.entries == 0 || meta.largest < entry.key);
        meta.largest.clone_from(&entry.key);
        meta.entries += 1;
        meta.min_seq = meta.min_seq.min(entry.seq);
        meta.max_seq = meta.max_seq.max(entry.seq);

        // Neighbouring keys often share a prefix, which has to be added only once.
        let hash = self.options.filter_hash(&entry.key);
        if self.hashes.last() != Some(&hash) {
            self.hashes.push(hash);
        }
        self.block.add(|out| encode_entry(out, entry));
        if self.block.len() >= self.options.block_bytes {
            self.finish_block()?;
        }
        Ok(())
    }

    /// The size of the file so far, without the block in progress.
    pub(crate) fn size(&self) -> u64 {
        self.meta.size
    }

    /// Completes the file and makes its contents durable, but not its name.
    pub(crate) fn finish(mut self) -> Result<TableMeta> {
        self.finish_block()?;
        let filter = Bloom::build(&self.hashes, self.options.bloom_bits_per_key).encode();
        let (filter_offset, filter_len) = self.write_block(&filter)?;
        let index = self.index.finish();
        let (index_offset, index_len) = self.write_block(&index)?;

        let mut footer = Vec::with_capacity(FOOTER_LEN);
        footer.extend_from_slice(&filter_offset.to_le_bytes());
        footer.extend_from_slice(&filter_len.to_le_bytes());
        footer.extend_from_slice(&index_offset.to_le_bytes());
        footer.extend_from_slice(&index_len.to_le_bytes());
        footer.extend_from_slice(&self.meta.entries.to_le_bytes());
        footer.extend_from_slice(&self.meta.min_seq.to_le_bytes());
        footer.extend_from_slice(&self.meta.max_seq.to_le_bytes());
        footer.extend_from_slice(&VERSION.to_le_bytes());
        let crc = crc32c(&[&footer]);
        footer.extend_from_slice(&crc.to_le_bytes());
        footer.extend_from_slice(MAGIC);
        self.buffer.extend_from_slice(&footer);
        self.meta.size += footer.len() as u64;

        self.file.append(&self.buffer)?;
        self.file.sync()?;
        Ok(self.meta)
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let block = self.block.finish();
        let (offset, len) = self.write_block(&block)?;
        let last_key = &self.meta.largest;
        self.index.add(|out| {
            out.extend_from_slice(&offset.to_le_bytes());
            out.extend_from_slice(&len.to_le_bytes());
            put_prefixed(out, last_key);
        });
        Ok(())
    }

    /// Writes a block and its checksum. Returns the offset and length of the block alone.
    fn write_block(&mut self, block: &[u8]) -> Result<(u64, u32)> {
        let offset = self.meta.size;
        self.buffer.extend_from_slice(block);
        self.buffer
            .extend_from_slice(&crc32c(&[block]).to_le_bytes());
        self.meta.size += (block.len() + CRC_LEN) as u64;
        if self.buffer.len() >= WRITE_BUFFER {
            self.file.append(&self.buffer)?;
            self.buffer.clear();
        }
        Ok((offset, block.len() as u32))
    }
}

/// An open table. The index and the filter are in memory, the data blocks are not.
#[derive(Debug)]
pub(crate) struct Table<F> {
    pub(crate) meta: TableMeta,
    file: F,
    filter: Bloom,
    index: Vec<IndexEntry>,
}

#[derive(Debug)]
struct IndexEntry {
    offset: u64,
    len: u32,
    last_key: Vec<u8>,
}

impl<F: DiskFile> Table<F> {
    pub(crate) fn open<D: Disk<File = F>>(disk: &D, meta: TableMeta) -> Result<Self> {
        let name = file_name(meta.id);
        let file = disk.open(&name)?;
        let corruption = |detail: &str| Error::corruption(&name, detail);

        if file.size()? != meta.size || meta.size < FOOTER_LEN as u64 {
            return Err(corruption("the file has the wrong size"));
        }
        let mut footer = [0; FOOTER_LEN];
        file.read_at(meta.size - FOOTER_LEN as u64, &mut footer)?;
        let footer = Footer::decode(&footer).ok_or_else(|| corruption("invalid footer"))?;
        if (footer.entries, footer.min_seq, footer.max_seq)
            != (meta.entries, meta.min_seq, meta.max_seq)
        {
            return Err(corruption("the footer does not match the manifest"));
        }
        let mut table = Self {
            meta,
            file,
            filter: Bloom::build(&[], 1),
            index: Vec::new(),
        };
        let filter = table.read_block(footer.filter.0, footer.filter.1)?;
        table.filter = Bloom::decode(&filter).ok_or_else(|| corruption("invalid filter"))?;
        let index = table.read_block(footer.index.0, footer.index.1)?;
        table.index = decode_index(index).ok_or_else(|| corruption("invalid index"))?;
        Ok(table)
    }

    /// Returns the entry for a key. `hash` is its filter hash.
    pub(crate) fn get(&self, key: &[u8], hash: u64) -> Result<Option<Entry>> {
        if key < self.meta.smallest.as_slice() || !self.may_contain(hash) {
            return Ok(None);
        }
        let Some(block) = self.index.get(self.block_for(key)) else {
            return Ok(None);
        };
        let block = self.data_block(block)?;
        let position = self.lower_bound(&block, key)?;
        if position == block.len() {
            return Ok(None);
        }
        let entry = self.entry(&block, position)?;
        Ok((entry.key == key).then_some(entry))
    }

    /// Whether the table may have a key with this filter hash.
    pub(crate) fn may_contain(&self, hash: u64) -> bool {
        self.filter.may_contain(hash)
    }

    /// Iterates over the entries from `start` on.
    pub(crate) fn iter(self: &Arc<Self>, start: &[u8]) -> TableIter<F> {
        TableIter {
            table: Arc::clone(self),
            start: start.to_vec(),
            next_block: self.block_for(start),
            current: None,
        }
    }

    /// Whether the table may have keys in `start..end`. No end means no upper limit.
    pub(crate) fn overlaps(&self, start: &[u8], end: Option<&[u8]>) -> bool {
        start <= self.meta.largest.as_slice()
            && end.is_none_or(|end| self.meta.smallest.as_slice() < end)
    }

    /// The position of the only block that can contain the key.
    fn block_for(&self, key: &[u8]) -> usize {
        self.index
            .partition_point(|block| block.last_key.as_slice() < key)
    }

    fn data_block(&self, entry: &IndexEntry) -> Result<Block> {
        let bytes = self.read_block(entry.offset, entry.len)?;
        Block::parse(bytes).ok_or_else(|| self.malformed())
    }

    fn read_block(&self, offset: u64, len: u32) -> Result<Vec<u8>> {
        let len = len as usize;
        let end = offset.saturating_add((len + CRC_LEN) as u64);
        if end > self.meta.size {
            return Err(self.malformed());
        }
        let mut bytes = vec![0; len + CRC_LEN];
        self.file.read_at(offset, &mut bytes)?;
        let expected = crc32c(&[&bytes[..len]]).to_le_bytes();
        if bytes[len..] != expected {
            let detail = format!("wrong checksum of the block at offset {offset}");
            return Err(Error::corruption(&file_name(self.meta.id), detail));
        }
        bytes.truncate(len);
        Ok(bytes)
    }

    /// The position of the first entry in the block with a key of at least `key`.
    fn lower_bound(&self, block: &Block, key: &[u8]) -> Result<usize> {
        let (mut low, mut high) = (0, block.len());
        while low < high {
            let middle = low + (high - low) / 2;
            let found = block.record(middle).and_then(decode_key);
            if found.ok_or_else(|| self.malformed())? < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    fn entry(&self, block: &Block, position: usize) -> Result<Entry> {
        let record = block.record(position).and_then(decode_entry);
        record.ok_or_else(|| self.malformed())
    }

    fn malformed(&self) -> Error {
        Error::corruption(&file_name(self.meta.id), "malformed block")
    }
}

struct Footer {
    filter: (u64, u32),
    index: (u64, u32),
    entries: u64,
    min_seq: u64,
    max_seq: u64,
}

impl Footer {
    fn decode(bytes: &[u8; FOOTER_LEN]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let footer = Self {
            filter: (reader.u64()?, reader.u32()?),
            index: (reader.u64()?, reader.u32()?),
            entries: reader.u64()?,
            min_seq: reader.u64()?,
            max_seq: reader.u64()?,
        };
        let valid = reader.u32()? == VERSION
            && reader.u32()? == crc32c(&[&bytes[..52]])
            && reader.bytes(MAGIC.len())? == MAGIC;
        valid.then_some(footer)
    }
}

fn decode_index(bytes: Vec<u8>) -> Option<Vec<IndexEntry>> {
    let block = Block::parse(bytes)?;
    let decode = |position| {
        let mut reader = Reader::new(block.record(position)?);
        Some(IndexEntry {
            offset: reader.u64()?,
            len: reader.u32()?,
            last_key: reader.prefixed()?.to_vec(),
        })
    };
    (0..block.len()).map(decode).collect()
}

pub(crate) struct TableIter<F> {
    table: Arc<Table<F>>,
    start: Vec<u8>,
    next_block: usize,
    /// The block being read and the position of its next entry.
    current: Option<(Block, usize)>,
}

impl<F: DiskFile> TableIter<F> {
    fn advance(&mut self) -> Result<Option<Entry>> {
        loop {
            if let Some((block, position)) = &mut self.current
                && *position < block.len()
            {
                let entry = self.table.entry(block, *position)?;
                *position += 1;
                return Ok(Some(entry));
            }
            let Some(handle) = self.table.index.get(self.next_block) else {
                return Ok(None);
            };
            let block = self.table.data_block(handle)?;
            // Only the first block can hold keys before the start.
            let position = self.table.lower_bound(&block, &self.start)?;
            self.current = Some((block, position));
            self.next_block += 1;
        }
    }
}

impl<F: DiskFile> Iterator for TableIter<F> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

#[cfg(test)]
mod tests {
    use aegis_env::{Rng, read_file};
    use aegis_sim::{SimDisk, SimFile};

    use super::*;

    fn entry(key: u32) -> Entry {
        Entry {
            key: format!("{key:06}").into_bytes(),
            seq: u64::from(key) + 100,
            value: (key % 3 != 0).then(|| vec![b'v'; key as usize % 50]),
        }
    }

    /// A table of the even keys below `2 * count`.
    fn table(count: u32, options: &Options) -> (SimDisk, Arc<Table<SimFile>>) {
        let disk = SimDisk::new(Rng::from_seed(1));
        let mut builder = TableBuilder::create(&disk, options, 1).unwrap();
        for key in 0..count {
            builder.add(&entry(2 * key)).unwrap();
        }
        let meta = builder.finish().unwrap();
        let table = Table::open(&disk, meta).unwrap();
        (disk, Arc::new(table))
    }

    #[test]
    fn get_and_iter_agree_with_what_was_added() {
        let options = Options {
            block_bytes: 256,
            ..Options::default()
        };
        for count in [1, 2, 500] {
            let (_, table) = table(count, &options);
            assert!(
                count < 500 || table.index.len() > 10,
                "too few blocks to test"
            );
            for key in 0..2 * count + 2 {
                let expected = (key % 2 == 0 && key < 2 * count).then(|| entry(key));
                let wanted = entry(key).key;
                let found = table.get(&wanted, options.filter_hash(&wanted)).unwrap();
                assert_eq!(found, expected);

                let from_here: Vec<_> = table.iter(&wanted).take(3).map(Result::unwrap).collect();
                let next = key.next_multiple_of(2)..2 * count;
                let expected: Vec<_> = next.step_by(2).take(3).map(entry).collect();
                assert_eq!(from_here, expected);
            }
        }
    }

    #[test]
    fn a_filter_over_prefixes_answers_for_every_key_with_the_prefix() {
        let options = Options {
            filter_prefix: crate::FilterPrefix {
                id: 7,
                extract: |key| &key[..key.len() - 2],
            },
            ..Options::default()
        };
        let (_, table) = table(500, &options);
        let may_contain = |key: &[u8]| table.filter.may_contain(options.filter_hash(key));
        assert!(
            may_contain(b"000399"),
            "not in the table, but its prefix is"
        );
        let absent = (1000..2000).filter(|key| may_contain(format!("{key:04}xx").as_bytes()));
        assert!(absent.count() < 100);
    }

    /// If this fails, existing databases have become unreadable.
    #[test]
    fn the_format_matches_the_design_document() {
        let options = Options::default();
        let disk = SimDisk::new(Rng::from_seed(1));
        let mut builder = TableBuilder::create(&disk, &options, 1).unwrap();
        for (key, seq, value) in [(b"a", 5, Some(b"xy".to_vec())), (b"b", 3, None)] {
            let key = key.to_vec();
            builder.add(&Entry { key, seq, value }).unwrap();
        }
        builder.finish().unwrap();
        let bytes = read_file(&disk, &file_name(1)).unwrap();

        let data = [
            &[5, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, b'a', 2, 0, 0, 0][..],
            b"xy",
            &[3, 0, 0, 0, 0, 0, 0, 0, 2, 1, 0, 0, 0, b'b'],
            &[0, 0, 0, 0, 20, 0, 0, 0], // offsets
            &[2, 0, 0, 0],              // number of entries
        ]
        .concat();
        assert_eq!(bytes[..46], data);
        assert_eq!(bytes[46..50], crc32c(&[&data]).to_le_bytes());
        assert_eq!(bytes[50..54], [7, 0, 0, 0], "number of probes");
        let index = [
            &[0; 8][..],               // offset of the block
            &[46, 0, 0, 0],            // its length
            &[1, 0, 0, 0, b'b'],       // its last key
            &[0, 0, 0, 0, 1, 0, 0, 0], // offset and number of index entries
        ]
        .concat();
        assert_eq!(bytes[66..91], index);
        let footer = [
            &[50, 0, 0, 0, 0, 0, 0, 0, 12, 0, 0, 0][..], // filter
            &[66, 0, 0, 0, 0, 0, 0, 0, 25, 0, 0, 0],     // index
            &[2, 0, 0, 0, 0, 0, 0, 0],                   // entries
            &[3, 0, 0, 0, 0, 0, 0, 0],                   // lowest sequence number
            &[5, 0, 0, 0, 0, 0, 0, 0],                   // highest sequence number
            &[1, 0, 0, 0],                               // version
        ]
        .concat();
        assert_eq!(bytes[95..147], footer);
        assert_eq!(bytes[147..151], crc32c(&[&footer]).to_le_bytes());
        assert_eq!(&bytes[151..], b"AEGISSST");
    }
}
