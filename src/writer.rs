//! Single-writer segmented WAL and its explicit commit boundary.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::frame::{Frame, HEADER_LEN, MAX_PAYLOAD_LEN};
use crate::manifest::{LogStart, Manifest};
use crate::recovery::{RecoveredLog, recover_log, segment_ids, segment_path};
use crate::replay::Replay;
use crate::segment::{FrameAppend, Segment};
use crate::sync::{create_directory, sync_removed_segments};

/// Default maximum size of a segment after a successful append.
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct WriterOptions {
    pub max_segment_bytes: u64,
    pub max_payload_bytes: u32,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_payload_bytes: MAX_PAYLOAD_LEN,
        }
    }
}

#[derive(Debug)]
#[must_use = "check whether the WAL operation reached its durability boundary"]
pub enum AppendOutcome {
    Durable,
    WrittenNotSynced,
    PartialWrite {
        bytes_written: usize,
        source: io::Error,
    },
    SyncFailed {
        source: io::Error,
    },
}

#[cfg(feature = "sentinel")]
#[derive(Debug)]
#[must_use = "check the WAL durability outcome"]
pub struct SyncObservation {
    pub outcome: AppendOutcome,
    pub event: Option<sentinel_io::StorageEvent>,
}

pub struct Writer {
    dir: PathBuf,
    current: Segment,
    manifest: Manifest,
    segment_id: u64,
    segment_base: u64,
    next_seq: u64,
    durable_next_seq: u64,
    boundaries: VecDeque<LogStart>,
    max_retained_bytes: Option<u64>,
    max_segment_bytes: u64,
    max_payload_bytes: u32,
    poisoned: bool,
    #[cfg(feature = "sentinel")]
    shutdown: Option<sentinel_io::ShutdownSignals>,
    _lock: File,
}

impl Writer {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, WalError> {
        Self::open_with_options(dir, WriterOptions::default())
    }

    /// Opens a WAL, acquires its exclusive writer lock and runs recovery.
    pub fn open_with_options(
        dir: impl AsRef<Path>,
        options: WriterOptions,
    ) -> Result<Self, WalError> {
        Self::open_inner(dir.as_ref(), options, None)
    }

    /// Opens a writer with a cap on retained encoded frame bytes.
    /// The caller supplies disk headroom for filesystem and manifest metadata.
    pub fn open_bounded(
        dir: impl AsRef<Path>,
        options: WriterOptions,
        max_retained_bytes: u64,
    ) -> Result<Self, WalError> {
        if max_retained_bytes < HEADER_LEN as u64 {
            return Err(WalError::FrameExceedsRetention {
                size: HEADER_LEN as u64,
                limit: max_retained_bytes,
            });
        }
        Self::open_inner(dir.as_ref(), options, Some(max_retained_bytes))
    }

    fn open_inner(
        dir: &Path,
        options: WriterOptions,
        max_retained_bytes: Option<u64>,
    ) -> Result<Self, WalError> {
        if options.max_payload_bytes > MAX_PAYLOAD_LEN {
            return Err(WalError::PayloadTooLarge {
                size: options.max_payload_bytes as usize,
                max: MAX_PAYLOAD_LEN,
            });
        }
        if options.max_segment_bytes < HEADER_LEN as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment limit must fit a frame header",
            )
            .into());
        }

        let dir = dir.to_path_buf();
        create_directory(&dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(WalError::WriterBusy),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }

        let segments = segment_ids(&dir)?;
        let manifest_path = dir.join("MANIFEST");
        let manifest = match Manifest::open(&manifest_path) {
            Err(WalError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                if !segments.is_empty() {
                    return Err(WalError::ManifestCorrupt {
                        reason: "missing manifest for existing segments".into(),
                    });
                }
                Manifest::create(&manifest_path)?
            }
            result => result?,
        };
        let pivot = segments.partition_point(|id| *id < manifest.start().segment);
        let RecoveredLog {
            current,
            segment_id,
            segment_base,
            next_sequence,
            durable_next_sequence,
            boundaries,
        } = recover_log(&dir, &segments[pivot..], &manifest)?;
        if pivot != 0 {
            for &id in &segments[..pivot] {
                fs::remove_file(segment_path(&dir, id))?;
            }
            sync_removed_segments(&dir)?;
        }

        Ok(Self {
            dir,
            current,
            manifest,
            segment_id,
            segment_base,
            next_seq: next_sequence,
            durable_next_seq: durable_next_sequence,
            boundaries,
            max_retained_bytes,
            max_segment_bytes: options.max_segment_bytes,
            max_payload_bytes: options.max_payload_bytes,
            poisoned: false,
            #[cfg(feature = "sentinel")]
            shutdown: None,
            _lock: lock,
        })
    }

    pub fn next_sequence_id(&self) -> u64 {
        self.next_seq
    }
    pub fn durable_end(&self) -> u64 {
        self.manifest.durable_end()
    }

    /// Exclusive sequence boundary confirmed by the manifest.
    /// Frames beyond this boundary are pending even if they survived recovery.
    pub fn durable_next_sequence_id(&self) -> u64 {
        self.durable_next_seq
    }

    /// First sequence still available to replay.
    pub fn first_sequence_id(&self) -> u64 {
        self.manifest.start().sequence
    }

    /// Encoded bytes kept in segment files, including unsynced frames.
    pub fn retained_bytes(&self) -> u64 {
        self.end().expect("validated log offset") - self.manifest.start().offset
    }

    /// Streams the retained prefix confirmed by the manifest, excluding pending appends.
    pub fn replay(&self) -> Replay<'_> {
        Replay::new(
            &self.dir,
            self.manifest.start(),
            self.segment_id,
            self.durable_end(),
        )
    }

    /// Streams confirmed records at or after an absolute sequence ID.
    /// Callers can collect a bounded batch and release the writer before I/O.
    pub fn replay_from(
        &self,
        sequence: u64,
    ) -> Result<impl Iterator<Item = Result<Frame, WalError>> + '_, WalError> {
        let first = self.manifest.start();
        if sequence < first.sequence {
            return Err(WalError::SequenceReclaimed {
                sequence,
                first: first.sequence,
            });
        }
        let durable_end = self.durable_end();
        let index = self.boundaries.partition_point(|boundary| {
            boundary.sequence <= sequence && boundary.offset <= durable_end
        });
        let start = index
            .checked_sub(1)
            .map_or(first, |index| self.boundaries[index]);
        Ok(Replay::new(&self.dir, start, self.segment_id, durable_end)
            .skip_while(move |frame| matches!(frame, Ok(frame) if frame.sequence_id < sequence)))
    }

    /// Reclaims complete durable segments whose sequence IDs are below the
    /// downstream's durably acknowledged exclusive sequence boundary.
    ///
    /// Returns the number of encoded bytes reclaimed. An acknowledged prefix
    /// within a segment remains available until the rest of that segment can
    /// be reclaimed.
    pub fn reclaim_before(&mut self, acknowledged: u64) -> Result<u64, WalError> {
        self.check_writable()?;
        if acknowledged > self.durable_next_seq {
            return Err(WalError::InvalidAcknowledgement {
                acknowledged,
                next: self.durable_next_seq,
            });
        }
        let result = self.reclaim(acknowledged);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn reclaim(&mut self, acknowledged: u64) -> Result<u64, WalError> {
        if acknowledged == self.next_seq
            && self.current.next_offset() != 0
            && self.end() == Some(self.durable_end())
        {
            // Seal even an underfilled tail when the consumer caught up so a
            // bounded writer can always get space back after draining.
            self.rotate()?;
        }
        let durable_end = self.durable_end();
        let count = self
            .boundaries
            .iter()
            .take_while(|boundary| {
                boundary.sequence <= acknowledged && boundary.offset <= durable_end
            })
            .count();
        let Some(target) = count.checked_sub(1).map(|index| self.boundaries[index]) else {
            return Ok(0);
        };
        let previous = self.manifest.start();
        self.manifest.retain_from(target)?;
        self.boundaries.drain(..count);
        for id in previous.segment..target.segment {
            fs::remove_file(segment_path(&self.dir, id))?;
        }
        sync_removed_segments(&self.dir)?;
        Ok(target.offset - previous.offset)
    }

    /// Attaches the application's process-wide signal latch. Pending
    /// records can still be committed after a shutdown request.
    #[cfg(feature = "sentinel")]
    pub fn watch_shutdown(&mut self, signals: sentinel_io::ShutdownSignals) {
        self.shutdown = Some(signals);
    }

    /// Returns the latched shutdown request, if one has been received.
    #[cfg(feature = "sentinel")]
    pub fn shutdown_requested(&self) -> Option<sentinel_io::ShutdownSignal> {
        self.shutdown.and_then(|signals| signals.received())
    }

    /// Appends a frame. Call `sync` before acknowledging it as durable.
    pub fn append(&mut self, payload: Vec<u8>) -> Result<AppendOutcome, WalError> {
        self.check_writable()?;
        #[cfg(feature = "sentinel")]
        if let Some(signal) = self.shutdown_requested() {
            return Err(WalError::ShutdownRequested { signal });
        }
        if payload.len() > self.max_payload_bytes as usize {
            return Err(WalError::PayloadTooLarge {
                size: payload.len(),
                max: self.max_payload_bytes,
            });
        }
        let frame = Frame::new(self.next_seq, payload)?;
        let next_sequence = self.next_seq.checked_add(1).ok_or(WalError::LogFull)?;
        let size = frame.encoded_len() as u64;
        if size > self.max_segment_bytes {
            return Err(WalError::FrameExceedsSegment {
                size,
                limit: self.max_segment_bytes,
            });
        }
        self.end()
            .and_then(|end| end.checked_add(size))
            .ok_or(WalError::LogFull)?;

        if let Some(limit) = self.max_retained_bytes {
            if size > limit {
                return Err(WalError::FrameExceedsRetention { size, limit });
            }
            let retained = self.retained_bytes();
            if size > limit.saturating_sub(retained) {
                return Err(WalError::RetentionFull {
                    retained,
                    size,
                    limit,
                });
            }
        }

        let remaining = self
            .max_segment_bytes
            .saturating_sub(self.current.next_offset());
        if size > remaining
            && let Err(error) = self.rotate()
        {
            return self.fail_io(error);
        }

        match self.current.append_frame(&frame)? {
            FrameAppend::Complete { .. } => {
                self.next_seq = next_sequence;
                Ok(AppendOutcome::WrittenNotSynced)
            }
            FrameAppend::Partial {
                bytes_written,
                source,
                ..
            } => {
                self.poisoned = true;
                Ok(AppendOutcome::PartialWrite {
                    bytes_written,
                    source,
                })
            }
        }
    }

    /// Syncs the full pending prefix and publishes the durable watermark.
    pub fn sync(&mut self) -> Result<AppendOutcome, WalError> {
        self.check_writable()?;
        let end = self.end().ok_or(WalError::LogFull)?;
        if end == self.durable_end() {
            return Ok(AppendOutcome::Durable);
        }
        if let Err(error) = self
            .current
            .sync()
            .and_then(|()| self.manifest.advance(end))
        {
            return self.fail_io(error);
        }
        self.durable_next_seq = self.next_seq;
        Ok(AppendOutcome::Durable)
    }

    /// Times a real commit with Sentinel and preserves the WAL outcome.
    /// An already-durable prefix produces no event.
    #[cfg(feature = "sentinel")]
    pub fn sync_observed(
        &mut self,
        probe: &sentinel_io::StorageProbe,
    ) -> Result<SyncObservation, WalError> {
        let pending = self.end() != Some(self.durable_end());
        let started = std::time::Instant::now();
        let outcome = self.sync()?;
        let result = match &outcome {
            AppendOutcome::Durable if pending => Some(Ok(())),
            AppendOutcome::SyncFailed { source } => Some(Err(io::Error::from(source.kind()))),
            _ => None,
        };
        let event = result.and_then(|result| probe.observe_sync(started.elapsed(), &result));
        Ok(SyncObservation { outcome, event })
    }

    fn check_writable(&self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned {
                reason: "writer poisoned by prior I/O failure".into(),
            });
        }
        Ok(())
    }

    fn end(&self) -> Option<u64> {
        self.segment_base.checked_add(self.current.next_offset())
    }

    fn rotate(&mut self) -> Result<(), WalError> {
        let id = self.segment_id.checked_add(1).ok_or(WalError::LogFull)?;
        let base = self.end().ok_or(WalError::LogFull)?;
        // Sync sealed data before publishing a successor. The manifest
        // advances only when the caller commits the full pending prefix.
        self.current.sync()?;
        let segment = Segment::create(segment_path(&self.dir, id))?;
        self.current = segment;
        self.segment_id = id;
        self.segment_base = base;
        self.boundaries.push_back(LogStart {
            segment: id,
            offset: base,
            sequence: self.next_seq,
        });
        Ok(())
    }

    fn fail_io(&mut self, error: WalError) -> Result<AppendOutcome, WalError> {
        self.poisoned = true;
        match error {
            WalError::Io(source) => Ok(AppendOutcome::SyncFailed { source }),
            error => Err(error),
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn append_returns_the_storage_error_and_poisons_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = Writer::open(dir.path()).unwrap();
        writer.current = Segment::open("/dev/full").unwrap();

        let outcome = writer.append(b"record".to_vec()).unwrap();
        assert!(
            matches!(outcome, AppendOutcome::PartialWrite { bytes_written: 0, source }
            if source.kind() == io::ErrorKind::StorageFull)
        );
        assert_eq!(writer.durable_end(), 0);
        assert_eq!(writer.next_sequence_id(), 0);
        assert!(matches!(writer.sync(), Err(WalError::Poisoned { .. })));
    }
}
