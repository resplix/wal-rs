//! One WAL segment file. Owns the file handle, the append cursor,
//! and the poison state.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, Write};
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::frame::Frame;
use crate::sync;

pub struct Segment {
    path: PathBuf,
    file: File,
    /// Byte offset where the next frame will start.
    next_offset: u64,
    /// True once a partial write or sync failure occurred.
    /// No further appends until recovery clears it.
    poisoned: bool,
}

/// Result of a single frame append. Distinguishes "all bytes accepted"
/// from "some bytes accepted, then failure" - the latter poisons the
/// segment and leaves a torn frame at the tail.
#[derive(Debug)]
pub enum FrameAppend {
    /// All bytes of the frame were handed to the OS.
    Complete { start_offset: u64 },
    /// A write error occurred after `bytes_written` bytes landed.
    /// The segment is now poisoned; `start_offset` is where the torn
    /// frame began, so recovery knows where to truncate.
    Partial {
        start_offset: u64,
        bytes_written: usize,
        source: std::io::Error,
    },
}

impl Segment {
    pub fn create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self { path, file, next_offset: 0, poisoned: false })
    }

    /// Open an existing segment. Does NOT run recovery — the caller
    /// (Writer::open) must scan first and call `set_next_offset`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len();
        Ok(Self { path, file, next_offset: len, poisoned: false })
    }

    pub fn path(&self) -> &Path { &self.path }
    pub fn next_offset(&self) -> u64 { self.next_offset }
    pub fn is_poisoned(&self) -> bool { self.poisoned }

    /// Called by recovery after truncation. Not for general use.
    pub(crate) fn set_next_offset(&mut self, offset: u64) -> Result<(), WalError> {
        self.file.set_len(offset)?;
        self.file.seek(io::SeekFrom::Start(offset))?;
        self.next_offset = offset;
        self.poisoned = false;
        Ok(())
    }

    /// Append a single frame. Does NOT sync. Returns the byte offset
    /// where the frame started, or a partial-write error.
    ///
    /// On PartialWrite, the segment is poisoned and `next_offset` is
    /// left at the last known-good boundary (the start of the torn
    /// frame), so recovery can find it.
pub fn append_frame(&mut self, frame: &Frame) -> Result<FrameAppend, WalError> {
    if self.poisoned {
        return Err(WalError::Poisoned {
            reason: "segment poisoned by prior partial write".into(),
        });
    }

    let start = self.next_offset;
    let mut buf = Vec::with_capacity(frame.encoded_len());
    frame.encode_into(&mut buf);

    let mut written = 0usize;
    while written < buf.len() {
        match self.file.write(&buf[written..]) {
            Ok(0) => {
                self.poisoned = true;
                return Ok(FrameAppend::Partial {
                    start_offset: start,
                    bytes_written: written,
                    source: io::Error::new(io::ErrorKind::WriteZero, "write returned 0"),
                });
            }
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                self.poisoned = true;
                return Ok(FrameAppend::Partial {
                    start_offset: start,
                    bytes_written: written,
                    source: e,
                });
            }
        }
    }

    self.next_offset = start + buf.len() as u64;
    Ok(FrameAppend::Complete { start_offset: start })
}
    /// Sync this segment. On error, poison the segment.
    pub fn sync(&mut self) -> Result<(), WalError> {
        if let Err(e) = sync::fdatasync(&self.file) {
            self.poisoned = true;
            return Err(WalError::Io(e));
        }
        Ok(())
    }
}