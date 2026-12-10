#![doc = include_str!("../README.md")]

pub mod checksum;
pub mod error;
pub mod frame;
pub mod manifest;
pub mod reader;
pub mod recovery;
mod replay;
pub mod segment;
pub mod sync;
pub mod writer;

pub use error::WalError;
pub use frame::{Frame, HEADER_LEN, LEGACY_MAGIC, MAGIC, MAX_PAYLOAD_LEN};
pub use manifest::Manifest;
pub use reader::{RecoveryVerdict, Scanner, scan_segment};
pub use recovery::recover_and_open;
pub use replay::Replay;
pub use segment::{FrameAppend, Segment};
pub use sync::{fdatasync, fsync};
pub use writer::{AppendOutcome, DEFAULT_MAX_SEGMENT_BYTES, Writer, WriterOptions};

#[cfg(feature = "sentinel")]
pub use writer::SyncObservation;

/// Sentinel types used by the optional WAL integration.
#[cfg(feature = "sentinel")]
pub use sentinel_io as sentinel;
