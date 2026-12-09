//! Thin wrapper over fsync/fdatasync with explicit error classification.
//!
//! The distinction between "Ok" and "Err" here is load-bearing:
//! an Err from fdatasync does NOT mean the data was not written.
//! It means durability is UNKNOWN. Callers must not assume otherwise.

use std::fs::File;
use std::io;

/// Request durability for `file`. Returns Ok only when the platform
/// confirms the sync. On Err, the caller must treat durability as
/// unknown — see docs/durability.md.
pub fn fdatasync(file: &File) -> io::Result<()> {
    file.sync_data()
}

/// Full sync (data + metadata). Slower; use only when metadata
/// durability is required (e.g. file creation, rename).
pub fn fsync(file: &File) -> io::Result<()> {
    file.sync_all()
}