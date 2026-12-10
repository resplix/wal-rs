//! Versioned binary frames. All multibyte fields are little-endian.

use std::io::{self, Read};

use crate::checksum::{crc32c_bare, frame_crc};
use crate::error::WalError;

/// Magic for frames whose CRC covers the sequence, length, and payload.
pub const MAGIC: u32 = 0x5253_5032;
/// Magic from earlier builds whose CRC covered the payload only.
pub const LEGACY_MAGIC: u32 = 0x5253_5058;
pub const HEADER_LEN: usize = 20;
pub const MAX_PAYLOAD_LEN: u32 = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub sequence_id: u64,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(sequence_id: u64, payload: Vec<u8>) -> Result<Self, WalError> {
        validate_payload_len(payload.len())?;
        Ok(Self {
            sequence_id,
            payload,
        })
    }

    /// Appends the encoded frame to `buf`.
    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.header_bytes());
        buf.extend_from_slice(&self.payload);
    }

    pub(crate) fn header_bytes(&self) -> [u8; HEADER_LEN] {
        let payload_len = self.payload.len() as u32;
        let crc = frame_crc(self.sequence_id, payload_len, &self.payload);
        let mut header = [0; HEADER_LEN];
        header[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        header[4..12].copy_from_slice(&self.sequence_id.to_le_bytes());
        header[12..16].copy_from_slice(&payload_len.to_le_bytes());
        header[16..20].copy_from_slice(&crc.to_le_bytes());
        header
    }

    pub fn encoded_len(&self) -> usize {
        HEADER_LEN + self.payload.len()
    }

    /// Decodes one frame. A short header or payload returns `Ok(None)`.
    pub fn decode(buf: &[u8]) -> Result<Option<(Frame, usize)>, WalError> {
        let Some(header_bytes) = buf.first_chunk::<HEADER_LEN>() else {
            return Ok(None);
        };
        let header = Header::decode(header_bytes)?;
        let total = HEADER_LEN + header.payload_len as usize;
        let Some(payload) = buf.get(HEADER_LEN..total) else {
            return Ok(None);
        };
        header.verify(payload)?;
        let mut owned = Vec::new();
        reserve_payload(&mut owned, payload.len())?;
        owned.extend_from_slice(payload);
        Ok(Some((
            Frame {
                sequence_id: header.sequence_id,
                payload: owned,
            },
            total,
        )))
    }

    pub(crate) fn read_payload(
        reader: &mut impl Read,
        remaining: u64,
        payload: &mut Vec<u8>,
    ) -> Result<u64, WalError> {
        if remaining < HEADER_LEN as u64 {
            return Err(incomplete_frame());
        }
        let mut bytes = [0; HEADER_LEN];
        reader.read_exact(&mut bytes)?;
        let header = Header::decode(&bytes)?;
        if u64::from(header.payload_len) > remaining - HEADER_LEN as u64 {
            return Err(incomplete_frame());
        }

        let payload_len = header.payload_len as usize;
        reserve_payload(payload, payload_len)?;
        payload.resize(payload_len, 0);
        reader.read_exact(payload)?;
        header.verify(payload)?;
        Ok(header.sequence_id)
    }
}

struct Header {
    magic: u32,
    sequence_id: u64,
    payload_len: u32,
    stored_crc: u32,
}

impl Header {
    fn decode(bytes: &[u8; HEADER_LEN]) -> Result<Self, WalError> {
        let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
        if !matches!(magic, MAGIC | LEGACY_MAGIC) {
            return Err(WalError::BadMagic { found: magic });
        }
        let payload_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        validate_payload_len(payload_len as usize)?;
        Ok(Self {
            magic,
            sequence_id: u64::from_le_bytes(bytes[4..12].try_into().unwrap()),
            payload_len,
            stored_crc: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        })
    }

    fn verify(&self, payload: &[u8]) -> Result<(), WalError> {
        let computed = if self.magic == LEGACY_MAGIC {
            crc32c_bare(payload)
        } else {
            frame_crc(self.sequence_id, self.payload_len, payload)
        };
        if computed != self.stored_crc {
            return Err(WalError::CrcMismatch {
                sequence_id: self.sequence_id,
                stored: self.stored_crc,
                computed,
            });
        }
        Ok(())
    }
}

pub(crate) fn validate_payload_len(size: usize) -> Result<(), WalError> {
    if size > MAX_PAYLOAD_LEN as usize {
        return Err(WalError::PayloadTooLarge {
            size,
            max: MAX_PAYLOAD_LEN,
        });
    }
    Ok(())
}

fn reserve_payload(payload: &mut Vec<u8>, size: usize) -> io::Result<()> {
    payload
        .try_reserve_exact(size.saturating_sub(payload.len()))
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate WAL frame payload buffer",
            )
        })
}

fn incomplete_frame() -> WalError {
    io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete WAL frame").into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_buffer_reservation_returns_out_of_memory() {
        let error = reserve_payload(&mut Vec::new(), usize::MAX).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    }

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
    fn current_wire_format_matches_the_reference_bytes() {
        let mut bytes = Vec::new();
        Frame::new(7, b"wal".to_vec())
            .unwrap()
            .encode_into(&mut bytes);
        assert_eq!(
            bytes,
            [
                0x32, 0x50, 0x53, 0x52, 0x07, 0, 0, 0, 0, 0, 0, 0, 0x03, 0, 0, 0, 0x53, 0xA7, 0x87,
                0x45, b'w', b'a', b'l',
            ]
        );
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
