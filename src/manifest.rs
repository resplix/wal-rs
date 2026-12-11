//! Durable watermark manifest.
//!
//! Published atomically on every sync. Untrimmed logs keep the original layout.
//! See docs/recovery-model.md for why the manifest exists and why
//! fsync ordering matters.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use crate::checksum::crc32c_bare;
use crate::error::WalError;
use crate::sync::publish_file;

pub const MANIFEST_MAGIC: u32 = 0x5253_4D4E;
pub const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_LEN: usize = 20;
const RETAINED_VERSION: u32 = 2;
const RETAINED_LEN: usize = 44;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LogStart {
    pub segment: u64,
    pub offset: u64,
    pub sequence: u64,
}

#[derive(Debug)]
pub struct Manifest {
    path: PathBuf,
    durable_end: u64,
    start: LogStart,
}

impl Manifest {
    /// Opens an existing manifest, or creates a zero watermark.
    ///
    /// Use the WAL writer for opening a directory with existing segments.
    /// It can distinguish a new log from one whose manifest went missing.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref();
        match Self::open(path) {
            Err(WalError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                match Self::create(path) {
                    Err(WalError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists => {
                        Self::open(path)
                    }
                    result => result,
                }
            }
            result => result,
        }
    }

    /// Opens an existing manifest. An invalid length, version or CRC fails closed.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        let len = file.metadata()?.len();
        let len = match len {
            20 => MANIFEST_LEN,
            44 => RETAINED_LEN,
            other => return Err(corrupt(format!("unsupported manifest length {other}"))),
        };
        let mut buf = [0u8; RETAINED_LEN];
        file.read_exact(&mut buf[..len])?;
        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let durable_end = u64_at(&buf, 8);
        if magic != MANIFEST_MAGIC {
            return Err(corrupt(format!("bad magic 0x{magic:08X}")));
        }
        let start = match (version, len) {
            (MANIFEST_VERSION, MANIFEST_LEN) => LogStart::default(),
            (RETAINED_VERSION, RETAINED_LEN) => LogStart {
                segment: u64_at(&buf, 16),
                offset: u64_at(&buf, 24),
                sequence: u64_at(&buf, 32),
            },
            _ => {
                return Err(corrupt(format!(
                    "incompatible version {version} and length {len}"
                )));
            }
        };
        let stored_crc = u32::from_le_bytes(buf[len - 4..len].try_into().unwrap());
        let computed_crc = crc32c_bare(&buf[..len - 4]);
        if computed_crc != stored_crc {
            return Err(corrupt(format!(
                "CRC mismatch: stored 0x{stored_crc:08X}, computed 0x{computed_crc:08X}"
            )));
        }
        if version == RETAINED_VERSION
            && (start.segment == 0
                || start.sequence < start.segment
                || start.sequence > start.offset / crate::frame::HEADER_LEN as u64
                || start.offset > durable_end)
        {
            return Err(corrupt("invalid retained origin".into()));
        }
        Ok(Self {
            path: path.to_path_buf(),
            durable_end,
            start,
        })
    }

    pub(crate) fn create(path: &Path) -> Result<Self, WalError> {
        write_manifest(path, 0, LogStart::default(), false)?;
        Ok(Self {
            path: path.to_path_buf(),
            durable_end: 0,
            start: LogStart::default(),
        })
    }

    pub fn durable_end(&self) -> u64 {
        self.durable_end
    }
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Publishes a new watermark after the caller has synced its records.
    pub fn advance(&mut self, new_durable_end: u64) -> Result<(), WalError> {
        if new_durable_end < self.durable_end {
            return Err(WalError::WatermarkRegression {
                current: self.durable_end,
                proposed: new_durable_end,
            });
        }
        if new_durable_end != self.durable_end {
            write_manifest(&self.path, new_durable_end, self.start, true)?;
            self.durable_end = new_durable_end;
        }
        Ok(())
    }

    pub(crate) fn start(&self) -> LogStart {
        self.start
    }

    pub(crate) fn retain_from(&mut self, start: LogStart) -> Result<(), WalError> {
        write_manifest(&self.path, self.durable_end, start, true)?;
        self.start = start;
        Ok(())
    }
}

fn corrupt(reason: String) -> WalError {
    WalError::ManifestCorrupt { reason }
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn write_manifest(path: &Path, durable_end: u64, start: LogStart, replace: bool) -> io::Result<()> {
    let mut buf = [0u8; RETAINED_LEN];
    buf[0..4].copy_from_slice(&MANIFEST_MAGIC.to_le_bytes());
    buf[8..16].copy_from_slice(&durable_end.to_le_bytes());
    let (version, len) = if start.segment == 0 {
        (MANIFEST_VERSION, MANIFEST_LEN)
    } else {
        buf[16..24].copy_from_slice(&start.segment.to_le_bytes());
        buf[24..32].copy_from_slice(&start.offset.to_le_bytes());
        buf[32..40].copy_from_slice(&start.sequence.to_le_bytes());
        (RETAINED_VERSION, RETAINED_LEN)
    };
    buf[4..8].copy_from_slice(&version.to_le_bytes());
    let crc = crc32c_bare(&buf[..len - 4]);
    buf[len - 4..len].copy_from_slice(&crc.to_le_bytes());
    publish_file(path, &buf[..len], replace)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn round_trip() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("MANIFEST");

        {
            let mut m = Manifest::open_or_create(&path).unwrap();
            assert_eq!(m.durable_end(), 0);
            m.advance(4096).unwrap();
        }

        let m = Manifest::open_or_create(&path).unwrap();
        assert_eq!(m.durable_end(), 4096);
    }

    #[test]
    fn detects_corruption() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("MANIFEST");

        {
            let mut m = Manifest::open_or_create(&path).unwrap();
            m.advance(1234).unwrap();
        }

        // Flip a byte in the durable field.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[8] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        assert!(matches!(
            Manifest::open_or_create(&path),
            Err(WalError::ManifestCorrupt { .. })
        ));
    }
}
