//! The WAL writer. Owns the current segment and the manifest.
//! Enforces the fsync ordering from docs/durability.md.

use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::frame::Frame;
use crate::manifest::Manifest;
use crate::segment::Segment;

#[derive(Debug)]
pub enum AppendOutcome {
    Durable,
    WrittenNotSynced,
    PartialWrite { bytes_written: usize },
    SyncFailed { source: std::io::Error },
}

pub struct Writer {
    dir: PathBuf,
    current: Segment,
    manifest: Manifest,
    next_seq: u64,
    poisoned: bool,
}

impl Writer {
    /// Open or create a writer rooted at `dir`. Runs recovery on the
    /// existing segment before allowing appends.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, WalError> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;

        let seg_path = dir.join("seg-0.wal");
        let man_path = dir.join("MANIFEST");

        let manifest = Manifest::open_or_create(&man_path)?;

        let (current, next_seq) = if seg_path.exists() {
            let (seg, last_seq) = crate::recovery::recover_and_open(&seg_path, &manifest)?;
            (seg, last_seq.map(|s| s + 1).unwrap_or(0))
        } else {
            (Segment::create(&seg_path)?, 0)
        };

        Ok(Self {
            dir,
            current,
            manifest,
            next_seq,
            poisoned: false,
        })
    }

    pub fn next_sequence_id(&self) -> u64 { self.next_seq }

    /// Append a frame. Does not sync. Use `sync()` to make it durable.
    pub fn append(&mut self, payload: Vec<u8>) -> Result<AppendOutcome, WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned {
                reason: "writer poisoned by prior failure".into(),
            });
        }
        let frame = Frame::new(self.next_seq, payload)?;
        match self.current.append_frame(&frame) {
            Ok(_) => {
                self.next_seq += 1;
                Ok(AppendOutcome::WrittenNotSynced)
            }
            Err(e) => {
                self.poisoned = true;
                let bytes = 0; // Segment::append_frame doesn't expose it yet; refine later.
                Ok(AppendOutcome::PartialWrite { bytes_written: bytes })
            }
        }
    }

    /// Make everything appended so far durable. Enforces the ordering:
    /// segment fdatasync → manifest update → manifest fdatasync.
    pub fn sync(&mut self) -> Result<AppendOutcome, WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned { reason: "writer poisoned".into() });
        }

        // Step 2: segment fsync
        if let Err(e) = self.current.sync() {
            self.poisoned = true;
            return Ok(AppendOutcome::SyncFailed {
                source: match e {
                    WalError::Io(io) => io,
                    _ => std::io::Error::other("segment sync failed"),
                },
            });
        }

        // Step 4 + 5: manifest update + fsync
        if let Err(e) = self.manifest.advance(self.current.next_offset()) {
            self.poisoned = true;
            return Ok(AppendOutcome::SyncFailed {
                source: match e {
                    WalError::Io(io) => io,
                    _ => std::io::Error::other("manifest sync failed"),
                },
            });
        }

        Ok(AppendOutcome::Durable)
    }

    pub fn durable_end(&self) -> u64 { self.manifest.durable_end() }
}