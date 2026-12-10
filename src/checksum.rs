//! CRC32C (Castagnoli) checksums for WAL frames and manifests.

use crc32c::{crc32c, crc32c_append};

/// Compute CRC32C over the little-endian sequence, length, and payload.
pub fn frame_crc(seq_id: u64, payload_len: u32, payload: &[u8]) -> u32 {
    let crc = crc32c(&seq_id.to_le_bytes());
    let crc = crc32c_append(crc, &payload_len.to_le_bytes());
    crc32c_append(crc, payload)
}

/// Compute CRC32C over arbitrary bytes.
pub fn crc32c_bare(bytes: &[u8]) -> u32 {
    crc32c(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_crc32c_vectors() {
        assert_eq!(crc32c_bare(b""), 0);
        assert_eq!(crc32c_bare(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn frame_crc_matches_the_concatenated_wire_bytes() {
        let payload = b"checkpoint";
        let sequence = 42_u64;
        let length = payload.len() as u32;
        let bytes = [
            sequence.to_le_bytes().as_slice(),
            length.to_le_bytes().as_slice(),
            payload.as_slice(),
        ]
        .concat();

        assert_eq!(frame_crc(sequence, length, payload), crc32c_bare(&bytes));
    }
}
