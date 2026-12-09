//! Binary frame format for wal-rs.
//!
//! Layout (20-byte header, little-endian):
//!
//! ```text
//! offset  size  field
//! ------  ----  -----------------------------
//! 0       4     magic       (0x52535058 = "RSPX")
//! 4       8     sequence_id (u64 LE)
//! 12      4     payload_len (u32 LE)
//! 16      4     crc32c      (u32 LE, over seq||len||payload)
//! 20      N     payload
//! ```
//!
//! The CRC intentionally does NOT cover the magic (it identifies the
//! format) or the CRC field itself (can't include its own hash).

use crate::checksum::frame_crc;
use crate::error::WalError;

pub const MAGIC: u32 = 0x5253_5058; // "RSPX"
pub const HEADER_LEN: usize = 20;
pub const MAX_PAYLOAD_LEN: u32 = 64 * 1024 * 1024; // 64 MiB safety cap

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub sequence_id: u64,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(sequence_id: u64, payload: Vec<u8>) -> Result<Self, WalError> {
        if payload.len() as u64 > MAX_PAYLOAD_LEN as u64 {
            return Err(WalError::PayloadTooLarge {
                size: payload.len(),
                max: MAX_PAYLOAD_LEN,
            });
        }
        Ok(Self { sequence_id, payload })
    }

    /// Serialize into `buf`. Appends, does not clear.
    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        let payload_len = self.payload.len() as u32;
        let crc = frame_crc(self.sequence_id, payload_len, &self.payload);

        buf.extend_from_slice(&MAGIC.to_le_bytes());
        buf.extend_from_slice(&self.sequence_id.to_le_bytes());
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(&self.payload);
    }

    pub fn encoded_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    /// Parse one frame from `buf` starting at `offset`.
    /// Returns `Ok(Some((frame, bytes_consumed)))` on a valid frame,
    /// `Ok(None)` if the buffer doesn't yet contain a full frame,
    /// `Err(_)` on a definitively corrupted or invalid frame.
    pub fn decode(buf: &[u8]) -> Result<Option<(Frame, usize)>, WalError> {
        if buf.len() < HEADER_LEN {
            return Ok(None);
        }

        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        if magic != MAGIC {
            return Err(WalError::BadMagic { found: magic });
        }

        let sequence_id = u64::from_le_bytes(buf[4..12].try_into().unwrap());
        let payload_len = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(buf[16..20].try_into().unwrap());

        if payload_len > MAX_PAYLOAD_LEN {
            return Err(WalError::PayloadTooLarge {
                size: payload_len as usize,
                max: MAX_PAYLOAD_LEN,
            });
        }

        let total = HEADER_LEN + payload_len as usize;
        if buf.len() < total {
            return Ok(None); // incomplete frame — not yet an error
        }

        let payload = &buf[HEADER_LEN..total];
        let computed = frame_crc(sequence_id, payload_len, payload);
        if computed != stored_crc {
            return Err(WalError::CrcMismatch {
                sequence_id,
                stored: stored_crc,
                computed,
            });
        }

        Ok(Some((
            Frame {
                sequence_id,
                payload: payload.to_vec(),
            },
            total,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let f = Frame::new(7, b"hello wal".to_vec()).unwrap();
        let mut buf = Vec::new();
        f.encode_into(&mut buf);
        assert_eq!(buf.len(), HEADER_LEN + 9);

        let (decoded, n) = Frame::decode(&buf).unwrap().unwrap();
        assert_eq!(n, buf.len());
        assert_eq!(decoded, f);
    }

    #[test]
    fn incomplete_header_returns_none() {
        assert!(Frame::decode(&[0u8; 10]).unwrap().is_none());
    }

    #[test]
    fn incomplete_payload_returns_none() {
        let f = Frame::new(1, vec![0u8; 100]).unwrap();
        let mut buf = Vec::new();
        f.encode_into(&mut buf);
        buf.truncate(HEADER_LEN + 50); // half the payload
        assert!(Frame::decode(&buf).unwrap().is_none());
    }

    #[test]
    fn bad_magic_errors() {
        let mut buf = Vec::new();
        Frame::new(1, b"x".to_vec()).unwrap().encode_into(&mut buf);
        buf[0] ^= 0xFF;
        assert!(matches!(
            Frame::decode(&buf),
            Err(WalError::BadMagic { .. })
        ));
    }

    #[test]
    fn payload_bit_flip_detected() {
        let f = Frame::new(9, b"important".to_vec()).unwrap();
        let mut buf = Vec::new();
        f.encode_into(&mut buf);
        let last = buf.len() - 1;
        buf[last] ^= 0x01;
        assert!(matches!(
            Frame::decode(&buf),
            Err(WalError::CrcMismatch { .. })
        ));
    }

    #[test]
    fn header_bit_flip_detected() {
        let f = Frame::new(9, b"important".to_vec()).unwrap();
        let mut buf = Vec::new();
        f.encode_into(&mut buf);
        buf[8] ^= 0x01; // corrupt sequence_id byte
        assert!(matches!(
            Frame::decode(&buf),
            Err(WalError::CrcMismatch { .. })
        ));
    }
}