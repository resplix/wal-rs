//! Data and metadata durability barriers for the WAL.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

/// Requests durability for file contents and the metadata required to read them.
pub fn fdatasync(file: &File) -> io::Result<()> {
    file.sync_data()
}

/// Requests durability for file contents and metadata.
pub fn fsync(file: &File) -> io::Result<()> {
    file.sync_all()
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub(crate) fn create_directory(path: &Path) -> io::Result<()> {
    if path.is_dir() {
        #[cfg(not(windows))]
        if path.parent().is_some() {
            sync_directory(parent_dir(path))?;
        }
        return Ok(());
    }

    let parent = parent_dir(path);
    if parent == path {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no existing WAL directory ancestor",
        ));
    }
    create_directory(parent)?;

    #[cfg(windows)]
    let creation = {
        let temp = tempfile::tempdir_in(parent)?;
        move_windows(temp.path(), path, false)
    };
    #[cfg(not(windows))]
    let creation = std::fs::create_dir(path);

    match creation {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(error) => return Err(error),
    }
    #[cfg(not(windows))]
    sync_directory(parent)?;
    Ok(())
}

/// Writes a temporary file in the destination directory, syncs it, and
/// publishes its name durably. The destination is untouched before publication.
pub(crate) fn publish_file(path: &Path, bytes: &[u8], replace: bool) -> io::Result<()> {
    let parent = parent_dir(path);
    let mut temp = tempfile::Builder::new()
        .prefix(".wal-")
        .tempfile_in(parent)?;
    temp.write_all(bytes)?;
    fsync(temp.as_file())?;

    #[cfg(windows)]
    {
        let temp = temp.into_temp_path();
        move_windows(&temp, path, replace)
    }
    #[cfg(not(windows))]
    {
        if replace {
            temp.persist(path).map_err(|error| error.error)?;
        } else {
            temp.persist_noclobber(path).map_err(|error| error.error)?;
        }
        sync_directory(parent)
    }
}

pub(crate) fn sync_removed_segments(_dir: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    sync_directory(_dir)?;
    // Recovery ignores deleted prefixes even if an unsynced removal is replayed.
    Ok(())
}

#[cfg(target_os = "macos")]
fn sync_directory(path: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let directory = File::open(path)?;
    // SAFETY: The directory handle keeps this file descriptor open.
    if unsafe { libc::fsync(directory.as_raw_fd()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(target_os = "macos", windows)))]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(windows)]
fn move_windows(source: &Path, target: &Path, replace: bool) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    fn encode(path: &Path) -> io::Result<Vec<u16>> {
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing WAL file name"))?;
        let path = parent_dir(path).canonicalize()?.join(name);
        let mut units: Vec<_> = path.as_os_str().encode_wide().collect();
        if units.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "WAL path contains NUL",
            ));
        }
        units.push(0);
        Ok(units)
    }

    let source = encode(source)?;
    let target = encode(target)?;
    let mut flags = MOVEFILE_WRITE_THROUGH;
    if replace {
        flags |= MOVEFILE_REPLACE_EXISTING;
    }
    // SAFETY: Both paths are valid, NUL-terminated buffers for the call.
    if unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), flags) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
