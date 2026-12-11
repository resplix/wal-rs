//! Sequential WAL scanner. Implements the recovery model from
//! docs/recovery-model.md.
//!
//! The scanner NEVER truncates on its own. It returns a verdict,
//! and the caller decides policy.

use std::fs::File;
use std::io::{self, BufReader, Seek, SeekFrom};
use std::path::Path;

use crate::error::WalError;
use crate::frame::{Frame, HEADER_LEN};
use crate::manifest::Manifest;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryVerdict {
    Clean {
        last_valid_offset: u64,
        last_seq: Option<u64>,
    },
    TornTail {
        truncate_at: u64,
        last_seq: Option<u64>,
    },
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
        scan_file(
            self.file,
            self.manifest.durable_end(),
            None,
            false,
            &mut None,
        )
    }
}

pub(crate) fn scan_file(
    file: &mut File,
    durable_end: u64,
    first_sequence: Option<u64>,
    sealed: bool,
    last_durable: &mut Option<u64>,
) -> Result<RecoveryVerdict, WalError> {
    file.seek(SeekFrom::Start(0))?;
    let file_end = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut payload = Vec::new();
    let mut offset = 0;
    let mut last_seq: Option<u64> = None;

    while offset < file_end {
        let sequence = match Frame::read_payload(&mut reader, file_end - offset, &mut payload) {
            Ok(sequence) => sequence,
            Err(WalError::Io(error)) if error.kind() != io::ErrorKind::UnexpectedEof => {
                return Err(WalError::Io(error));
            }
            Err(_) if offset < durable_end || sealed => {
                return Ok(RecoveryVerdict::MidLogCorruption {
                    offset,
                    seq_id: last_seq,
                    durable_end,
                });
            }
            Err(_) => {
                return Ok(RecoveryVerdict::TornTail {
                    truncate_at: offset,
                    last_seq,
                });
            }
        };

        let next_offset = offset + HEADER_LEN as u64 + payload.len() as u64;
        let wrong_sequence = match last_seq {
            Some(previous) => previous.checked_add(1) != Some(sequence),
            None => first_sequence.is_some_and(|expected| expected != sequence),
        };
        if wrong_sequence || (offset < durable_end && durable_end < next_offset) {
            return Ok(RecoveryVerdict::MidLogCorruption {
                offset,
                seq_id: Some(sequence),
                durable_end,
            });
        }

        if next_offset <= durable_end {
            *last_durable = Some(sequence);
        }
        last_seq = Some(sequence);
        offset = next_offset;
    }

    if offset < durable_end || (sealed && offset == 0) {
        return Ok(RecoveryVerdict::MidLogCorruption {
            offset,
            seq_id: last_seq,
            durable_end,
        });
    }
    Ok(RecoveryVerdict::Clean {
        last_valid_offset: offset,
        last_seq,
    })
}

/// Scans a standalone segment using a segment-local manifest offset.
pub fn scan_segment(
    segment_path: impl AsRef<Path>,
    manifest: &Manifest,
) -> Result<RecoveryVerdict, WalError> {
    let mut file = File::open(segment_path)?;
    Scanner::new(&mut file, manifest).scan()
}
