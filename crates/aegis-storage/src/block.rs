//! A list of records that can be accessed by position, and so searched in `O(log n)`.
//!
//! The layout is the records, then the `u32` offset of each record, then the `u32` number
//! of records.

const WORD: usize = 4;

#[derive(Debug, Default)]
pub(crate) struct BlockBuilder {
    records: Vec<u8>,
    offsets: Vec<u32>,
}

impl BlockBuilder {
    /// Adds the record that `write` appends to the buffer it is given.
    pub(crate) fn add(&mut self, write: impl FnOnce(&mut Vec<u8>)) {
        self.offsets.push(self.records.len() as u32);
        write(&mut self.records);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// The size of the finished block.
    pub(crate) fn len(&self) -> usize {
        self.records.len() + (self.offsets.len() + 1) * WORD
    }

    /// Returns the finished block and starts a new one.
    pub(crate) fn finish(&mut self) -> Vec<u8> {
        let mut block = std::mem::take(&mut self.records);
        for offset in &self.offsets {
            block.extend_from_slice(&offset.to_le_bytes());
        }
        block.extend_from_slice(&(self.offsets.len() as u32).to_le_bytes());
        self.offsets.clear();
        block
    }
}

#[derive(Debug)]
pub(crate) struct Block {
    bytes: Vec<u8>,
    records_end: usize,
    len: usize,
}

impl Block {
    /// Returns `None` if the bytes cannot be a block.
    pub(crate) fn parse(bytes: Vec<u8>) -> Option<Self> {
        let len = read_word(&bytes, bytes.len().checked_sub(WORD)?)?;
        let records_end = bytes.len().checked_sub(len.checked_add(1)? * WORD)?;
        Some(Self {
            bytes,
            records_end,
            len,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Returns `None` if there is no such record or its offset makes no sense.
    pub(crate) fn record(&self, position: usize) -> Option<&[u8]> {
        if position >= self.len {
            return None;
        }
        let start = read_word(&self.bytes, self.records_end + position * WORD)?;
        let end = if position + 1 == self.len {
            self.records_end
        } else {
            read_word(&self.bytes, self.records_end + (position + 1) * WORD)?
        };
        self.bytes[..self.records_end].get(start..end)
    }
}

fn read_word(bytes: &[u8], offset: usize) -> Option<usize> {
    let word = bytes.get(offset..)?.first_chunk()?;
    Some(u32::from_le_bytes(*word) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_can_be_accessed_by_position() {
        let mut builder = BlockBuilder::default();
        let records: [&[u8]; 3] = [b"one", b"", b"three"];
        for record in records {
            builder.add(|out| out.extend_from_slice(record));
        }
        let len = builder.len();
        let bytes = builder.finish();
        assert_eq!(bytes.len(), len);
        assert!(builder.is_empty());

        let block = Block::parse(bytes).unwrap();
        assert_eq!(block.len(), 3);
        for (position, record) in records.into_iter().enumerate() {
            assert_eq!(block.record(position), Some(record));
        }
        assert_eq!(block.record(3), None);
    }

    #[test]
    fn nonsense_is_rejected_without_a_panic() {
        assert!(Block::parse(Vec::new()).is_none());
        assert!(
            Block::parse(vec![1, 0, 0, 0]).is_none(),
            "one record, no offset"
        );
        assert!(Block::parse(vec![0xFF; 64]).is_none());
        let bad_offset = Block::parse(vec![99, 0, 0, 0, 1, 0, 0, 0]).unwrap();
        assert_eq!(bad_offset.record(0), None);
    }
}
