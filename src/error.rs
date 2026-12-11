use thiserror::Error;

#[derive(Debug, Error)]
pub enum WalError {
    #[error(
        "bad magic: found 0x{found:08X}, expected 0x{:08X}",
        crate::frame::MAGIC
    )]
    BadMagic { found: u32 },

    #[error("payload too large: {size} bytes, max {max}")]
    PayloadTooLarge { size: usize, max: u32 },

    #[error("CRC mismatch at seq {sequence_id}: stored 0x{stored:08X}, computed 0x{computed:08X}")]
    CrcMismatch {
        sequence_id: u64,
        stored: u32,
        computed: u32,
    },

    #[error("sequence gap: expected seq {expected}, found seq {found} at offset {offset}")]
    SequenceGap {
        expected: u64,
        found: u64,
        offset: u64,
    },

    #[error("manifest corrupt: {reason}")]
    ManifestCorrupt { reason: String },

    #[error(
        "mid-log corruption at offset {offset} (seq {seq_id}); durable watermark is {durable_end}. Refusing to recover."
    )]
    MidLogCorruption {
        offset: u64,
        seq_id: u64,
        durable_end: u64,
    },

    #[error("durable watermark cannot decrease from {current} to {proposed}")]
    WatermarkRegression { current: u64, proposed: u64 },

    #[error("another writer already holds the WAL lock")]
    WriterBusy,

    #[error("invalid WAL segment layout: {0}")]
    SegmentLayout(String),

    #[error("WAL sequence or offset space exhausted")]
    LogFull,

    #[error("encoded frame size {size} exceeds the segment limit of {limit} bytes")]
    FrameExceedsSegment { size: u64, limit: u64 },

    #[error("retention limit of {limit} bytes cannot fit an encoded frame of {size} bytes")]
    FrameExceedsRetention { size: u64, limit: u64 },

    #[error(
        "retention limit of {limit} bytes reached with {retained} bytes retained and {size} bytes requested"
    )]
    RetentionFull {
        retained: u64,
        size: u64,
        limit: u64,
    },

    #[error(
        "acknowledged sequence boundary {acknowledged} exceeds durable sequence boundary {next}"
    )]
    InvalidAcknowledgement { acknowledged: u64, next: u64 },

    #[error("sequence {sequence} was reclaimed; the first retained sequence is {first}")]
    SequenceReclaimed { sequence: u64, first: u64 },

    #[cfg(feature = "sentinel")]
    #[error("shutdown requested ({signal:?})")]
    ShutdownRequested { signal: sentinel_io::ShutdownSignal },

    #[error("WAL poisoned: {reason}")]
    Poisoned { reason: String },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
