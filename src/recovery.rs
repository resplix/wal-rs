//! Recovery: act on a scanner verdict.
//!
//! The scanner (reader.rs) is read-only and returns a verdict.
//! This module is the ONLY place that mutates a segment file during
//! recovery. Live readers must never call into this module — they
//! only use Scanner.
//!
//! Policy (see docs/recovery-model.md):
//!   Clean           → open at EOF, resume appending
//!   TornTail        → truncate to last good offset, open there
//!   MidLogCorruption→ return Err, caller must not proceed

use std::fs::File;
use std::path::Path;

use crate::error::WalError;
use crate::manifest::Manifest;
use crate::reader::{Scanner, RecoveryVerdict};
use crate::segment::Segment;

/// Recover `path` against `manifest` and return an appendable Segment
/// positioned at the correct offset, plus the last sequence ID seen
/// (if any) so the writer can continue numbering.
pub fn recover_and_open(
    path: &Path,
    manifest: &Manifest,
) -> Result<(Segment, Option<u64>), WalError> {
    let mut file = File::open(path)?;
    let mut scanner = Scanner::new(&mut file, manifest);
    let verdict = scanner.scan()?;
    drop(file); // close the read handle before reopening for write

    match verdict {
        RecoveryVerdict::Clean { last_seq, .. } => {
            let seg = Segment::open(path)?;
            Ok((seg, last_seq))
        }
        RecoveryVerdict::TornTail { truncate_at, last_seq } => {
            let mut seg = Segment::open(path)?;
            seg.set_next_offset(truncate_at)?;
            Ok((seg, last_seq))
        }
        RecoveryVerdict::MidLogCorruption { offset, seq_id, durable_end } => {
            Err(WalError::MidLogCorruption {
                offset,
                seq_id: seq_id.unwrap_or(0),
                durable_end,
            })
        }
    }
}