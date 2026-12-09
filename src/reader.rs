//! Sequential WAL scanner. Implements the recovery model from
//! docs/recovery-model.md.
//!
//! The scanner NEVER truncates on its own. It returns a verdict,
//! and the caller decides policy.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::error::WalError;
use crate::frame::Frame;
use crate::manifest::Manifest;
use crate::segment::Segment;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryVerdict {
    /// No corruption. Segment ends on a frame boundary.
    Clean { last_valid_offset: u64, last_seq: Option<u64> },

    /// Corruption at or beyond the durable watermark.
    /// Safe to truncate at `truncate_at`, then resume append.
    TornTail { truncate_at: u64, last_seq: Option<u64> },

    /// Corruption before the durable watermark.
    /// This is data loss. Caller must refuse to proceed.
    MidLogCorruption {
        offset: u64,
        seq_id: Option<u64>,
        durable_end: u64,
    },
}

pub struct Scanner<'a> {
    file: &'a mut File,
    manifest: &'a Manifest,
}

impl<'a> Scanner<'a> {
    pub fn new(file: &'a mut File, manifest: &'a Manifest) -> Self {
        Self { file, manifest }
    }

    pub fn scan(&mut self) -> Result<RecoveryVerdict, WalError> {
        let durable_end = self.manifest.durable_end();
        let mut buf = Vec::new();
        self.file.seek(SeekFrom::Start(0))?;
        self.file.read_to_end(&mut buf)?;

        let mut offset = 0u64;
        let mut last_good = 0u64;
        let mut last_seq: Option<u64> = None;

        loop {
            match Frame::decode(&buf[offset as usize..]) {
                Ok(Some((frame, consumed))) => {
                    // Sequence continuity check
                    if let Some(prev) = last_seq {
                        let expected = prev + 1;
                        if frame.sequence_id != expected {
                            return Ok(RecoveryVerdict::MidLogCorruption {
                                offset,
                                seq_id: Some(frame.sequence_id),
                                durable_end,
                            });
                        }
                    }
                    last_seq = Some(frame.sequence_id);
                    offset += consumed as u64;
                    last_good = offset;
                }
                Ok(None) => {
                    // Incomplete frame at tail — torn tail or corruption?
                    return Ok(self.classify(offset, last_good, last_seq, durable_end));
                }
                Err(_corruption) => {
                    // CRC mismatch or bad magic — same classification.
                    return Ok(self.classify(offset, last_good, last_seq, durable_end));
                }
            }
        }
    }

    fn classify(
        &self,
        corruption_offset: u64,
        last_good: u64,
        last_seq: Option<u64>,
        durable_end: u64,
    ) -> RecoveryVerdict {
        if corruption_offset < durable_end {
            RecoveryVerdict::MidLogCorruption {
                offset: corruption_offset,
                seq_id: last_seq,
                durable_end,
            }
        } else {
            RecoveryVerdict::TornTail {
                truncate_at: last_good,
                last_seq,
            }
        }
    }
}

/// Convenience: scan a segment file against a manifest.
pub fn scan_segment(
    segment_path: impl AsRef<Path>,
    manifest: &Manifest,
) -> Result<RecoveryVerdict, WalError> {
    let mut file = File::open(segment_path)?;
    let mut scanner = Scanner::new(&mut file, manifest);
    scanner.scan()
}

/// Recover a segment against a manifest and open it for appending.
///
/// - Clean: open at EOF.
/// - TornTail: truncate to last good offset, open there.
/// - MidLogCorruption: return Err — caller must not proceed.
pub fn recover_and_open(
    path: &Path,
    manifest: &Manifest,
) -> Result<(Segment, Option<u64>), WalError> {
    let mut file = File::open(path)?;
    let mut scanner = Scanner::new(&mut file, manifest);
    match scanner.scan()? {
        RecoveryVerdict::Clean { last_seq, .. } => {
            drop(file);
            let seg = Segment::open(path)?;
            Ok((seg, last_seq))
        }
        RecoveryVerdict::TornTail { truncate_at, last_seq } => {
            drop(file);
            let mut seg = Segment::open(path)?;
            seg.set_next_offset(truncate_at)?;
            Ok((seg, last_seq))
        }
        RecoveryVerdict::MidLogCorruption { offset, seq_id, durable_end } => {
            Err(WalError::MidLogCorruption { offset, seq_id: seq_id.unwrap_or(0), durable_end })
        }
    }
}