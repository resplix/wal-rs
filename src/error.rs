use thiserror::Error;

#[derive(Debug, Error)]
pub enum WalError {
    #[error("bad magic: found 0x{found:08X}, expected 0x{:08X}", crate::frame::MAGIC)]
    BadMagic { found: u32 },

    #[error("payload too large: {size} bytes, max {max}")]
    PayloadTooLarge { size: usize, max: u32 },

    #[error("CRC mismatch at seq {sequence_id}: stored 0x{stored:08X}, computed 0x{computed:08X}")]
    CrcMismatch {
        sequence_id: u64,
        stored: u32,
        computed: u32,
    },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}