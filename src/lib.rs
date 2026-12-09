//! wal-rs — segmented binary Write-Ahead Log.
//!
//! Status: early development. This crate currently implements the
//! frame format and CRC32C validation. Writer, reader, segment rotation,
//! and recovery land next.

pub mod checksum;
pub mod error;
pub mod frame;
pub mod manifest;
pub mod reader;
pub mod segment;
pub mod sync;
pub mod recovery;
pub mod writer;

pub use error::WalError;
pub use frame::{Frame, HEADER_LEN, MAGIC, MAX_PAYLOAD_LEN};
pub use manifest::Manifest;
pub use reader::{scan_segment, RecoveryVerdict, Scanner};
pub use recovery::recover_and_open;
pub use segment::{Segment, FrameAppend};
pub use sync::{fdatasync, fsync};
pub use writer::{AppendOutcome, Writer};