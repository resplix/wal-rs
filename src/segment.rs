//! One appendable WAL segment file.

use std::fs::{File, OpenOptions};
use std::io::{self, IoSlice, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::WalError;
use crate::frame::{Frame, validate_payload_len};
use crate::sync;

pub struct Segment {
    path: PathBuf,
    file: File,
    next_offset: u64,
    poisoned: bool,
}

#[derive(Debug)]
pub enum FrameAppend {
    Complete {
        start_offset: u64,
    },
    Partial {
        start_offset: u64,
        bytes_written: usize,
        source: io::Error,
    },
}

impl Segment {
    pub fn create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref();
        sync::publish_file(path, &[], false)?;
        Self::open(path)
    }

    /// Opens an existing segment at EOF. Use the WAL writer to recover the
    /// segment and coordinate exclusive access before appending.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        let next_offset = file.seek(SeekFrom::End(0))?;
        Ok(Self {
            path,
            file,
            next_offset,
            poisoned: false,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub(crate) fn set_next_offset(&mut self, offset: u64) -> Result<(), WalError> {
        self.file.set_len(offset)?;
        self.file.seek(SeekFrom::Start(offset))?;
        sync::fsync(&self.file)?;
        self.next_offset = offset;
        Ok(())
    }

    /// Appends one frame. A failed write poisons the segment and leaves
    /// the reported cursor at the beginning of the incomplete frame.
    pub fn append_frame(&mut self, frame: &Frame) -> Result<FrameAppend, WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned {
                reason: "segment poisoned by prior I/O failure".into(),
            });
        }
        validate_payload_len(frame.payload.len())?;
        let start_offset = self.next_offset;
        let end = start_offset
            .checked_add(frame.encoded_len() as u64)
            .ok_or(WalError::LogFull)?;

        let header = frame.header_bytes();
        let mut buffers = [IoSlice::new(&header), IoSlice::new(&frame.payload)];
        let mut remaining = buffers.as_mut_slice();
        let mut bytes_written = 0;
        while bytes_written < frame.encoded_len() {
            let error = match self.file.write_vectored(remaining) {
                Ok(0) => io::Error::new(io::ErrorKind::WriteZero, "write returned zero"),
                Ok(written) => {
                    bytes_written += written;
                    IoSlice::advance_slices(&mut remaining, written);
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => error,
            };
            self.poisoned = true;
            return Ok(FrameAppend::Partial {
                start_offset,
                bytes_written,
                source: error,
            });
        }

        self.next_offset = end;
        Ok(FrameAppend::Complete { start_offset })
    }

    pub fn sync(&mut self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned {
                reason: "segment poisoned by prior I/O failure".into(),
            });
        }
        if let Err(error) = sync::fdatasync(&self.file) {
            self.poisoned = true;
            return Err(error.into());
        }
        Ok(())
    }
}
