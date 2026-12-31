use crate::entry::{decode_operation, encode_operation};
use crate::{Error, Result};
use aegis_env::codec::Reader;

/// The longest supported key, in bytes.
pub const MAX_KEY_LEN: usize = 64 * 1024;

/// The largest supported batch, in bytes as stored in the log.
pub const MAX_BATCH_LEN: usize = 1024 * 1024 * 1024;

/// Bytes an operation needs in the log on top of its key and value, at most.
const OPERATION_OVERHEAD: usize = 9;

/// A list of puts and deletes that take effect together or not at all.
///
/// Operations apply in order, so the last one for a key wins.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteBatch {
    operations: Vec<Operation>,
}

/// A key with its new value, or with `None` if it is to be deleted.
pub(crate) type Operation = (Vec<u8>, Option<Vec<u8>>);

impl WriteBatch {
    /// Creates an empty batch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a key to a value.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.operations.push((key.into(), Some(value.into())));
        self
    }

    /// Deletes a key. Deleting a key that does not exist is not an error.
    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        self.operations.push((key.into(), None));
        self
    }

    /// The number of operations.
    #[must_use]
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    /// Whether the batch does nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Iterates over the keys and their new values, in order. `None` means that the key
    /// is deleted.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
        let operations = self.operations.iter();
        operations.map(|(key, value)| (key.as_slice(), value.as_deref()))
    }

    pub(crate) fn operations(&self) -> &[Operation] {
        &self.operations
    }

    pub(crate) fn check_limits(&self) -> Result<()> {
        let mut total = 0;
        for (key, value) in &self.operations {
            if key.len() > MAX_KEY_LEN {
                return Err(Error::InvalidArgument("the key is too long"));
            }
            total += OPERATION_OVERHEAD + key.len() + value.as_ref().map_or(0, Vec::len);
        }
        if total > MAX_BATCH_LEN {
            return Err(Error::InvalidArgument("the batch is too large"));
        }
        Ok(())
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.operations.len() as u32).to_le_bytes());
        for (key, value) in &self.operations {
            encode_operation(out, key, value.as_deref());
        }
    }

    /// Returns `None` if the bytes are not exactly one batch with at least one operation.
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let count = reader.u32()?;
        let mut batch = Self::new();
        for _ in 0..count {
            let (key, value) = decode_operation(&mut reader)?;
            let value = value.map(<[u8]>::to_vec);
            batch.operations.push((key.to_vec(), value));
        }
        (count > 0 && reader.is_empty()).then_some(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_rejects_every_truncation_and_trailing_bytes() {
        let mut batch = WriteBatch::new();
        batch.put("key", "value").delete("other").put("", "");
        let mut bytes = Vec::new();
        batch.encode(&mut bytes);
        assert_eq!(WriteBatch::decode(&bytes), Some(batch));
        for len in 0..bytes.len() {
            assert_eq!(WriteBatch::decode(&bytes[..len]), None);
        }
        bytes.push(0);
        assert_eq!(WriteBatch::decode(&bytes), None);
        assert_eq!(WriteBatch::decode(&[0; 4]), None, "an empty batch");
    }

    #[test]
    fn a_key_that_is_too_long_is_refused() {
        let mut batch = WriteBatch::new();
        batch.put(vec![0; MAX_KEY_LEN], "");
        assert!(batch.check_limits().is_ok());
        batch.delete(vec![0; MAX_KEY_LEN + 1]);
        assert!(matches!(
            batch.check_limits(),
            Err(Error::InvalidArgument(_))
        ));
    }
}
