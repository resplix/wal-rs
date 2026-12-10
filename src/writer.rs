//! Single-writer segmented WAL and its explicit commit boundary.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::frame::{Frame, HEADER_LEN, MAX_PAYLOAD_LEN};
use crate::manifest::Manifest;
use crate::recovery::{RecoveredLog, recover_log, segment_ids, segment_path};
use crate::replay::Replay;
use crate::segment::{FrameAppend, Segment};
use crate::sync::create_directory;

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

        let dir = dir.as_ref().to_path_buf();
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
        let RecoveredLog {
            current,
            segment_id,
            segment_base,
            next_sequence,
        } = recover_log(&dir, &segments, &manifest)?;

        Ok(Self {
            dir,
            current,
            manifest,
            segment_id,
            segment_base,
            next_seq: next_sequence,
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

    /// Streams the prefix confirmed by the manifest, excluding pending appends.
    pub fn replay(&self) -> Replay<'_> {
        Replay::new(&self.dir, self.segment_id, self.durable_end())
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
