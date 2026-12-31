//! CRC-32C, the checksum behind every file format in this crate.

/// The Castagnoli polynomial, with its bits reversed.
const POLYNOMIAL: u32 = 0x82F6_3B78;

/// `TABLES[0]` advances the checksum by one byte. `TABLES[n]` does the same for a byte
/// that is followed by `n` zero bytes, which allows processing eight bytes at a time.
static TABLES: [[u32; 256]; 8] = tables();

const fn tables() -> [[u32; 256]; 8] {
    let mut tables = [[0; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (POLYNOMIAL * (crc & 1));
            bit += 1;
        }
        tables[0][byte] = crc;
        byte += 1;
    }
    let mut table = 1;
    while table < 8 {
        let mut byte = 0;
        while byte < 256 {
            let previous = tables[table - 1][byte];
            tables[table][byte] = (previous >> 8) ^ tables[0][(previous & 0xFF) as usize];
            byte += 1;
        }
        table += 1;
    }
    tables
}

/// Returns the checksum of `parts` as if they were one continuous slice.
pub(crate) fn crc32c(parts: &[&[u8]]) -> u32 {
    !parts.iter().fold(!0, |crc, part| update(crc, part))
}

fn update(mut crc: u32, bytes: &[u8]) -> u32 {
    let (chunks, rest) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk) ^ u64::from(crc);
        crc = 0;
        for (position, byte) in word.to_le_bytes().into_iter().enumerate() {
            crc ^= TABLES[7 - position][byte as usize];
        }
    }
    for &byte in rest {
        crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_published_check_value() {
        assert_eq!(crc32c(&[b"123456789"]), 0xE306_9283);
        assert_eq!(crc32c(&[]), 0);
        // From RFC 3720, appendix B.4: 32 bytes of zeros.
        assert_eq!(crc32c(&[&[0; 32]]), 0x8A91_36AA);
    }

    #[test]
    fn does_not_depend_on_how_the_input_is_split() {
        let bytes: Vec<u8> = (0..100).collect();
        let whole = crc32c(&[&bytes]);
        for split in 0..bytes.len() {
            let (left, right) = bytes.split_at(split);
            assert_eq!(crc32c(&[left, right]), whole);
        }
    }
}
