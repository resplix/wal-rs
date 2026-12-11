//! Validates the durable prefix and repairs a torn active segment.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::manifest::{LogStart, Manifest};
use crate::reader::{RecoveryVerdict, scan_file};
use crate::segment::Segment;

/// Recovers one standalone segment using a segment-local manifest offset.
pub fn recover_and_open(
    path: &Path,
    manifest: &Manifest,
) -> Result<(Segment, Option<u64>), WalError> {
    let verdict = scan_file(
        &mut File::open(path)?,
        manifest.durable_end(),
        None,
        false,
        &mut None,
    )?;
    open_tail(path, verdict, 0, manifest.durable_end())
}

pub(crate) fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id}.wal"))
}

pub(crate) fn segment_ids(dir: &Path) -> Result<Vec<u64>, WalError> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(number) = name
            .strip_prefix("seg-")
            .and_then(|name| name.strip_suffix(".wal"))
        else {
            continue;
        };
        let id = number
            .parse::<u64>()
            .ok()
            .filter(|id| id.to_string() == number)
            .ok_or_else(|| WalError::SegmentLayout(format!("invalid segment name {name}")))?;
        if !entry.file_type()?.is_file() {
            return Err(WalError::SegmentLayout(format!(
                "{name} is not a regular file"
            )));
        }
        ids.push(id);
    }
    ids.sort_unstable();
    Ok(ids)
}

pub(crate) struct RecoveredLog {
    pub current: Segment,
    pub segment_id: u64,
    pub segment_base: u64,
    pub next_sequence: u64,
    pub durable_next_sequence: u64,
    pub boundaries: VecDeque<LogStart>,
}

pub(crate) fn recover_log(
    dir: &Path,
    ids: &[u64],
    manifest: &Manifest,
) -> Result<RecoveredLog, WalError> {
    let durable_end = manifest.durable_end();
    let start = manifest.start();
    let mut boundaries = VecDeque::new();
    for (index, &id) in ids.iter().enumerate() {
        let expected = start
            .segment
            .checked_add(index as u64)
            .ok_or(WalError::LogFull)?;
        if id != expected {
            return Err(WalError::SegmentLayout(format!(
                "expected seg-{expected}.wal, found seg-{id}.wal"
            )));
        }
    }
    let Some((&tail_id, sealed_ids)) = ids.split_last() else {
        if durable_end != 0 || start.segment != 0 {
            return Err(WalError::SegmentLayout(
                "manifest references missing segments".into(),
            ));
        }
        return Ok(RecoveredLog {
            current: Segment::create(segment_path(dir, 0))?,
            segment_id: 0,
            segment_base: 0,
            next_sequence: 0,
            durable_next_sequence: 0,
            boundaries,
        });
    };
    let mut segment_base = start.offset;
    let mut next_sequence = start.sequence;
    let mut last_durable = None;

    for &id in sealed_ids {
        let mut file = File::open(segment_path(dir, id))?;
        let local_watermark = durable_end
            .saturating_sub(segment_base)
            .min(file.metadata()?.len());
        match scan_file(
            &mut file,
            local_watermark,
            Some(next_sequence),
            true,
            &mut last_durable,
        )? {
            RecoveryVerdict::Clean {
                last_valid_offset,
                last_seq: Some(last_seq),
            } => {
                segment_base = segment_base
                    .checked_add(last_valid_offset)
                    .ok_or(WalError::LogFull)?;
                next_sequence = last_seq.checked_add(1).ok_or(WalError::LogFull)?;
                boundaries.push_back(LogStart {
                    segment: id.checked_add(1).ok_or(WalError::LogFull)?,
                    offset: segment_base,
                    sequence: next_sequence,
                });
            }
            RecoveryVerdict::MidLogCorruption { offset, seq_id, .. } => {
                return Err(corruption(segment_base, offset, seq_id, durable_end));
            }
            _ => {
                return Err(WalError::SegmentLayout(format!(
                    "sealed segment {id} is incomplete"
                )));
            }
        }
    }

    let path = segment_path(dir, tail_id);
    let verdict = scan_file(
        &mut File::open(&path)?,
        durable_end.saturating_sub(segment_base),
        Some(next_sequence),
        false,
        &mut last_durable,
    )?;
    let (current, last_seq) = open_tail(&path, verdict, segment_base, durable_end)?;
    if let Some(sequence) = last_seq {
        next_sequence = sequence.checked_add(1).ok_or(WalError::LogFull)?;
    }
    segment_base
        .checked_add(current.next_offset())
        .ok_or(WalError::LogFull)?;
    Ok(RecoveredLog {
        current,
        segment_id: tail_id,
        segment_base,
        next_sequence,
        durable_next_sequence: match last_durable {
            Some(sequence) => sequence.checked_add(1).ok_or(WalError::LogFull)?,
            None => start.sequence,
        },
        boundaries,
    })
}

fn open_tail(
    path: &Path,
    verdict: RecoveryVerdict,
    segment_base: u64,
    durable_end: u64,
) -> Result<(Segment, Option<u64>), WalError> {
    match verdict {
        RecoveryVerdict::Clean { last_seq, .. } => Ok((Segment::open(path)?, last_seq)),
        RecoveryVerdict::TornTail {
            truncate_at,
            last_seq,
        } => {
            let mut segment = Segment::open(path)?;
            segment.set_next_offset(truncate_at)?;
            Ok((segment, last_seq))
        }
        RecoveryVerdict::MidLogCorruption { offset, seq_id, .. } => {
            Err(corruption(segment_base, offset, seq_id, durable_end))
        }
    }
}

fn corruption(segment_base: u64, offset: u64, seq_id: Option<u64>, durable_end: u64) -> WalError {
    match segment_base.checked_add(offset) {
        Some(offset) => WalError::MidLogCorruption {
            offset,
            seq_id: seq_id.unwrap_or(0),
            durable_end,
        },
        None => WalError::LogFull,
    }
}
