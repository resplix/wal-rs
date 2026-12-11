//! Read-only iteration over the confirmed durable prefix of a writer.

use std::fs::File;
use std::io::BufReader;
use std::iter::FusedIterator;
use std::path::Path;

use crate::error::WalError;
use crate::frame::{Frame, HEADER_LEN};
use crate::manifest::LogStart;
use crate::recovery::segment_path;

/// Streams durable frames in sequence order. A read or validation error
/// ends iteration. The originating writer stays borrowed until replay ends.
pub struct Replay<'a> {
    dir: &'a Path,
    next_segment: u64,
    last_segment: u64,
    remaining: u64,
    durable_end: u64,
    next_sequence: u64,
    segment: Option<(BufReader<File>, u64)>,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(dir: &'a Path, start: LogStart, last_segment: u64, durable_end: u64) -> Self {
        Self {
            dir,
            next_segment: start.segment,
            last_segment,
            remaining: durable_end - start.offset,
            durable_end,
            next_sequence: start.sequence,
            segment: None,
        }
    }

    fn read_frame(&mut self) -> Result<Frame, WalError> {
        if self
            .segment
            .as_ref()
            .is_none_or(|(_, remaining)| *remaining == 0)
        {
            if self.next_segment > self.last_segment {
                return Err(WalError::SegmentLayout(
                    "missing part of the durable prefix".into(),
                ));
            }
            let file = File::open(segment_path(self.dir, self.next_segment))?;
            self.next_segment = self.next_segment.checked_add(1).ok_or(WalError::LogFull)?;
            let size = file.metadata()?.len().min(self.remaining);
            self.segment = Some((BufReader::new(file), size));
        }

        let (reader, available) = self
            .segment
            .as_mut()
            .expect("segment is opened before decoding");
        let mut payload = Vec::new();
        let sequence_id = Frame::read_payload(reader, *available, &mut payload)?;
        if sequence_id != self.next_sequence {
            return Err(WalError::SequenceGap {
                expected: self.next_sequence,
                found: sequence_id,
                offset: self.durable_end - self.remaining,
            });
        }
        let len = HEADER_LEN as u64 + payload.len() as u64;
        *available -= len;
        self.remaining -= len;
        self.next_sequence = sequence_id.checked_add(1).ok_or(WalError::LogFull)?;
        Ok(Frame {
            sequence_id,
            payload,
        })
    }
}

impl Iterator for Replay<'_> {
    type Item = Result<Frame, WalError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let result = self.read_frame();
        if result.is_err() {
            self.remaining = 0;
        }
        Some(result)
    }
}

impl FusedIterator for Replay<'_> {}
