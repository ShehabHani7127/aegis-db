//! What nodes send each other over a TCP connection.
//!
//! A connection carries messages in one direction only. It starts with a [`Hello`], and then
//! each message follows its length (4 bytes) and its checksum (8 bytes). All numbers are
//! little-endian.

use std::io::{self, ErrorKind};

use aegis_env::codec::Reader;
use aegis_env::{NodeId, hash64};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The longest message that a [`Node`](crate::Node) can send.
///
/// A receiver has to believe the length before it has seen the message. With a limit, a broken
/// one cannot make it reserve all of its memory.
pub const MAX_MESSAGE_BYTES: usize = 64 << 20;

const MAGIC: &[u8; 4] = b"AEGS";
const VERSION: u32 = 1;
const HELLO_BYTES: usize = 24;

/// Says who is talking to whom.
///
/// Addresses can be reused or configured wrongly. A node that believed messages from another
/// cluster could lose data, so the receiver checks all of this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Hello {
    pub(crate) cluster: u64,
    pub(crate) from: NodeId,
    pub(crate) to: NodeId,
}

impl Hello {
    pub(crate) async fn write(self, output: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let mut bytes = Vec::with_capacity(HELLO_BYTES);
        bytes.extend(MAGIC);
        bytes.extend(VERSION.to_le_bytes());
        bytes.extend(self.cluster.to_le_bytes());
        bytes.extend(self.from.0.to_le_bytes());
        bytes.extend(self.to.0.to_le_bytes());
        output.write_all(&bytes).await
    }

    pub(crate) async fn read(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Self> {
        let mut bytes = [0; HELLO_BYTES];
        input.read_exact(&mut bytes).await?;
        Self::decode(&bytes).ok_or_else(|| wrong("this is not a node of the same version"))
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        if reader.bytes(4)? != MAGIC || reader.u32()? != VERSION {
            return None;
        }
        Some(Self {
            cluster: reader.u64()?,
            from: NodeId(reader.u32()?),
            to: NodeId(reader.u32()?),
        })
    }
}

/// The message must not be longer than [`MAX_MESSAGE_BYTES`].
pub(crate) async fn write_message(
    output: &mut (impl AsyncWrite + Unpin),
    message: &[u8],
) -> io::Result<()> {
    let length = u32::try_from(message.len()).map_err(|_| wrong("the message is too long"))?;
    output.write_all(&length.to_le_bytes()).await?;
    output.write_all(&hash64(message).to_le_bytes()).await?;
    output.write_all(message).await
}

/// Any error means that the rest of the connection is useless, because nobody knows where the
/// next message starts.
pub(crate) async fn read_message(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let length = input.read_u32_le().await? as usize;
    if length > MAX_MESSAGE_BYTES {
        return Err(wrong("the message is too long"));
    }
    let hash = input.read_u64_le().await?;
    let mut message = vec![0; length];
    input.read_exact(&mut message).await?;
    // TCP has a checksum of its own, but with 16 bits it misses some damage.
    if hash64(&message) != hash {
        return Err(wrong("the message is damaged"));
    }
    Ok(message)
}

fn wrong(what: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, what)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELLO: Hello = Hello {
        cluster: 7,
        from: NodeId(1),
        to: NodeId(2),
    };

    async fn example() -> Vec<u8> {
        let mut bytes = Vec::new();
        HELLO.write(&mut bytes).await.unwrap();
        write_message(&mut bytes, b"hi").await.unwrap();
        write_message(&mut bytes, b"").await.unwrap();
        bytes
    }

    #[tokio::test]
    async fn the_format_does_not_change_by_accident() {
        let expected = [
            &b"AEGS\x01\0\0\0\x07\0\0\0\0\0\0\0\x01\0\0\0\x02\0\0\0"[..],
            b"\x02\0\0\0",
            &hash64(b"hi").to_le_bytes(),
            b"hi",
            b"\0\0\0\0",
            &hash64(b"").to_le_bytes(),
        ];
        let bytes = example().await;
        assert_eq!(bytes, expected.concat());

        let mut input = &bytes[..];
        assert_eq!(Hello::read(&mut input).await.unwrap(), HELLO);
        assert_eq!(read_message(&mut input).await.unwrap(), b"hi");
        assert_eq!(read_message(&mut input).await.unwrap(), b"");
        let end = read_message(&mut input).await.unwrap_err();
        assert_eq!(end.kind(), ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn damage_is_noticed() {
        let bytes = example().await;
        // The sender and the receiver in the hello are checked by the node.
        let checked = (0..8).chain(HELLO_BYTES..bytes.len());
        for index in checked {
            let mut broken = bytes.clone();
            broken[index] ^= 0x10;
            let mut input = &broken[..];
            let read = async {
                Hello::read(&mut input).await?;
                read_message(&mut input).await?;
                read_message(&mut input).await
            };
            assert!(read.await.is_err(), "nobody noticed byte {index}");
        }
    }

    #[tokio::test]
    async fn a_wrong_length_does_not_cost_memory() {
        let mut bytes = u32::MAX.to_le_bytes().to_vec();
        bytes.extend([0; 8]);
        let error = read_message(&mut &bytes[..]).await.unwrap_err();
        assert_eq!(error.to_string(), "the message is too long");
    }
}
