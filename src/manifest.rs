//! Durable watermark manifest.
//!
//! 20-byte fixed layout, overwritten in place on every sync.
//! See docs/recovery-model.md for why the manifest exists and why
//! fsync ordering matters.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::checksum::crc32c_bare;
use crate::error::WalError;

pub const MANIFEST_MAGIC: u32 = 0x5253_4D4E; // "RSMN"
pub const MANIFEST_VERSION: u32 = 1;
pub const MANIFEST_LEN: usize = 20;

#[derive(Debug)]
pub struct Manifest {
    path: PathBuf,
    file: File,
    durable_end: u64,
}


impl Manifest {
    /// Open or create the manifest at `path`. On open, read the existing
    /// durable watermark. On create, initialize to 0.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let exists = path.exists();

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;

        if !exists || file.metadata()?.len() == 0 {
            let mut me = Self {
                path,
                file,
                durable_end: 0,
            };
            me.write_and_sync()?;
            return Ok(me);
        }

        let mut buf = [0u8; MANIFEST_LEN];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut buf)?;

        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let durable = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(buf[16..20].try_into().unwrap());

        if magic != MANIFEST_MAGIC {
            return Err(WalError::ManifestCorrupt {
                reason: format!("bad magic 0x{magic:08X}"),
            });
        }
        if version != MANIFEST_VERSION {
            return Err(WalError::ManifestCorrupt {
                reason: format!("unsupported version {version}"),
            });
        }
        let computed_crc = crc32c_bare(&buf[0..16]);
        if computed_crc != stored_crc {
            return Err(WalError::ManifestCorrupt {
                reason: format!(
                    "CRC mismatch: stored 0x{stored_crc:08X}, computed 0x{computed_crc:08X}"
                ),
            });
        }

        Ok(Self {
            path,
            file,
            durable_end: durable,
        })
    }

    pub fn durable_end(&self) -> u64 {
        self.durable_end
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Update the durable watermark and fsync. Must be called AFTER
    /// the corresponding segment data has been fsynced.
    pub fn advance(&mut self, new_durable_end: u64) -> Result<(), WalError> {
        debug_assert!(new_durable_end >= self.durable_end);
        self.durable_end = new_durable_end;
        self.write_and_sync()
    }

    fn write_and_sync(&mut self) -> Result<(), WalError> {
        let mut buf = [0u8; MANIFEST_LEN];
        buf[0..4].copy_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&MANIFEST_VERSION.to_le_bytes());
        buf[8..16].copy_from_slice(&self.durable_end.to_le_bytes());
        let crc = crc32c_bare(&buf[0..16]);
        buf[16..20].copy_from_slice(&crc.to_le_bytes());

        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&buf)?;
        self.file.sync_data()?;
        Ok(())
    }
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