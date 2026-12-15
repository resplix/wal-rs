#![doc = include_str!("../README.md")]

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{Condvar, Mutex, MutexGuard},
    thread,
    time::Duration,
};

mod reader;

pub use reader::{RestoreChunk, RestoreReader, relay_with_reader};
use sentinel_io::DiskSpaceSample;
use thiserror::Error;
use wal_rs::{
    AppendOutcome, Frame, HEADER_LEN, MAX_PAYLOAD_LEN, Manifest, Segment, WalError, Writer,
    WriterOptions,
};

/// Independent limits for the relay and destination spools.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub chunk_bytes: u32,
    pub relay_bytes: u64,
    pub destination_bytes: u64,
    pub minimum_free_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            chunk_bytes: 1024 * 1024,
            relay_bytes: 64 * 1024 * 1024,
            destination_bytes: 64 * 1024 * 1024,
            minimum_free_bytes: 32 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Error)]
pub enum RelayError {
    #[error("backup relay I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("backup relay journal failed: {0}")]
    Wal(#[from] WalError),
    #[error("invalid backup relay state: {0}")]
    State(&'static str),
    #[error("background restore worker panicked")]
    WorkerPanicked,
}

/// The identity expected at the end of restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackupIdentity {
    pub bytes: u64,
    pub blake3: [u8; 32],
}

/// An immutable backup that can be reopened at a byte offset.
pub trait BackupSource: Sync {
    /// Return the identity of the current source, including on recovery.
    fn identity(&self) -> io::Result<BackupIdentity>;

    /// Open a new reader at the requested offset in the same immutable byte stream.
    fn open_at(&self, offset: u64) -> io::Result<Box<dyn Read + '_>>;
}

/// A completed backup stored in a regular file.
pub struct BackupFile<'a>(pub &'a Path);

impl BackupFile<'_> {
    fn open(&self) -> io::Result<File> {
        let file = File::open(self.0)?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "backup source must be a regular file",
            ));
        }
        Ok(file)
    }
}

impl BackupSource for BackupFile<'_> {
    fn identity(&self) -> io::Result<BackupIdentity> {
        fingerprint(self.open()?)
    }

    fn open_at(&self, offset: u64) -> io::Result<Box<dyn Read + '_>> {
        let mut file = self.open()?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(Box::new(file))
    }
}

/// Fingerprint a complete stream without materializing it in memory.
pub fn fingerprint(mut reader: impl Read) -> io::Result<BackupIdentity> {
    let mut digest = blake3::Hasher::new();
    let bytes = io::copy(&mut reader, &mut digest)?;
    Ok(BackupIdentity {
        bytes,
        blake3: *digest.finalize().as_bytes(),
    })
}

/// Destination adapter. Writes and final verification execute on one background worker.
pub trait RestoreSink: Send {
    /// Stable identity of the restore area. Return a different key for a
    /// different target or restore job.
    fn job_key(&self) -> &[u8];

    /// Prepare a fresh restore area. Called only before its first checkpoint.
    fn begin(&mut self) -> io::Result<()>;

    /// Confirm that previously checkpointed bytes are still present.
    fn resume(&mut self, durable_bytes: u64) -> io::Result<()>;

    /// Write the specified range and make it durable before returning. The
    /// same offset can be submitted again after an interrupted checkpoint.
    fn write_durable(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()>;

    /// Observe the persisted checkpoint after a successful durable write.
    fn checkpointed(&mut self, _durable_bytes: u64) -> io::Result<()> {
        Ok(())
    }

    /// Verify the complete restore against the backup identity before
    /// activation. This call can be retried after an interruption.
    fn finish(&mut self, backup: BackupIdentity) -> io::Result<()>;
}

/// A seekable, job-owned file in the target's restore area.
/// The caller must open a writable file and keep it private until verification
/// succeeds. The stable key identifies that same restore file across retries.
pub struct RestoreFile {
    file: File,
    key: Vec<u8>,
}

impl RestoreFile {
    pub fn open(path: &Path) -> Result<Self, RelayError> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(RelayError::State(
                    "restore destination must be a regular file",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Reuse the WAL's durable creation of an empty file. A
                // checkpoint must never depend on an unsynced directory entry.
                Segment::create(path)?;
            }
            Err(error) => return Err(error.into()),
        }
        let key = path.canonicalize()?.as_os_str().as_encoded_bytes().to_vec();
        let file = File::options().read(true).write(true).open(path)?;
        Ok(Self { file, key })
    }
}

impl RestoreSink for RestoreFile {
    fn job_key(&self) -> &[u8] {
        &self.key
    }

    fn begin(&mut self) -> io::Result<()> {
        if self.file.metadata()?.len() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "fresh restore requires an empty file",
            ));
        }
        Ok(())
    }

    fn resume(&mut self, durable_bytes: u64) -> io::Result<()> {
        let metadata = self.file.metadata()?;
        if !metadata.is_file() || metadata.len() < durable_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "restore file is missing confirmed data",
            ));
        }
        if metadata.len() != durable_bytes {
            self.file.set_len(durable_bytes)?;
            self.file.sync_all()?;
        }
        Ok(())
    }

    fn write_durable(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(bytes)?;
        self.file.sync_all()
    }

    fn finish(&mut self, backup: BackupIdentity) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(0))?;
        if fingerprint(&mut self.file)? != backup {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "restored bytes differ from the source backup",
            ));
        }
        self.file.sync_all()
    }
}

/// Relay a completed immutable backup with resumable, bounded intermediates.
/// Supply distinct, dedicated directories. They can reside on separate mounts.
/// The source file is fingerprinted again when resuming to bind the spools to
/// the same backup. This transport runs the receiver and restore worker in
/// the same process.
pub fn relay_backup(
    source: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
    sink: &mut impl RestoreSink,
) -> Result<BackupIdentity, RelayError> {
    relay_from_source(
        &BackupFile(source),
        relay_dir,
        destination_dir,
        config,
        sink,
    )
}

/// Relay a replayable backup while bounding both durable spools.
pub fn relay_from_source(
    source: &impl BackupSource,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
    sink: &mut impl RestoreSink,
) -> Result<BackupIdentity, RelayError> {
    let chunk = u64::from(config.chunk_bytes);
    let encoded = chunk + HEADER_LEN as u64;
    if chunk == 0
        || config.chunk_bytes > MAX_PAYLOAD_LEN
        || encoded > config.relay_bytes.min(config.destination_bytes)
    {
        return Err(RelayError::State("both spools must fit one encoded chunk"));
    }
    if sink.job_key().is_empty() || sink.job_key().len() > 4096 {
        return Err(RelayError::State("restore job key must be 1 to 4096 bytes"));
    }

    let backup = source.identity()?;
    let total = backup.bytes.div_ceil(chunk);

    let mut relay = open_spool(relay_dir, config.relay_bytes, config.chunk_bytes)?;
    let mut destination = open_spool(
        destination_dir,
        config.destination_bytes,
        config.chunk_bytes,
    )?;
    let mut binding = Vec::from(*b"RBL1");
    binding.extend(backup.bytes.to_le_bytes());
    binding.extend(backup.blake3);
    binding.extend(config.chunk_bytes.to_le_bytes());
    binding.extend_from_slice(sink.job_key());
    bind(relay_dir, &binding, relay.next_sequence_id())?;
    bind(destination_dir, &binding, destination.next_sequence_id())?;
    commit_pending(&mut relay)?;
    commit_pending(&mut destination)?;

    let checkpoint_path = destination_dir.join("RESTORE");
    let mut checkpoint = match Manifest::open(&checkpoint_path) {
        Err(WalError::Io(error))
            if error.kind() == io::ErrorKind::NotFound && destination.next_sequence_id() == 0 =>
        {
            sink.begin()?;
            Manifest::open_or_create(checkpoint_path)?
        }
        result => result?,
    };
    let consumed = checkpoint.durable_end();
    let received = destination.durable_next_sequence_id();
    if destination.first_sequence_id() > consumed
        || consumed > received
        || relay.first_sequence_id() > received
        || received > relay.durable_next_sequence_id()
        || relay.durable_next_sequence_id() > total
    {
        return Err(RelayError::State("spool and restore checkpoints disagree"));
    }
    sink.resume(byte_offset(consumed, chunk, backup.bytes)?)?;
    destination.reclaim_before(consumed)?;
    relay.reclaim_before(received)?;

    let shared = Shared {
        state: Mutex::new(Destination {
            journal: destination,
            stopped: false,
        }),
        changed: Condvar::new(),
    };
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let _stop = StopOnDrop(&shared);
            restore(&shared, &mut checkpoint, sink, chunk, total, backup)
        });
        let sent = pump(
            source,
            &mut relay,
            &shared,
            relay_dir,
            destination_dir,
            config,
            backup,
        );
        if sent.is_err() {
            shared.stop();
        }
        let restored = worker.join().map_err(|_| RelayError::WorkerPanicked)?;
        match (sent, restored) {
            (_, Err(error)) => Err(error),
            (Err(error), Ok(())) => Err(error),
            (Ok(()), Ok(())) => Ok(backup),
        }
    })
}

struct Destination {
    journal: Writer,
    stopped: bool,
}

struct Shared {
    state: Mutex<Destination>,
    changed: Condvar,
}

impl Shared {
    fn lock(&self) -> Result<MutexGuard<'_, Destination>, RelayError> {
        self.state.lock().map_err(|_| RelayError::WorkerPanicked)
    }

    fn stop(&self) {
        if let Ok(mut state) = self.lock() {
            state.stopped = true;
            self.changed.notify_all();
        }
    }
}

struct StopOnDrop<'a>(&'a Shared);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

fn open_spool(dir: &Path, limit: u64, chunk: u32) -> Result<Writer, RelayError> {
    let options = WriterOptions {
        max_segment_bytes: limit.min(WriterOptions::default().max_segment_bytes),
        max_payload_bytes: chunk,
    };
    Ok(Writer::open_bounded(dir.join("chunks"), options, limit)?)
}

fn bind(dir: &Path, expected: &[u8], next_sequence: u64) -> Result<(), RelayError> {
    let mut metadata = Writer::open(dir.join("job"))?;
    match metadata.next_sequence_id() {
        0 if next_sequence == 0 => {
            append(&mut metadata, expected.to_vec())?;
            commit_pending(&mut metadata)?;
        }
        1 => {
            commit_pending(&mut metadata)?;
            let record = metadata
                .replay()
                .next()
                .transpose()?
                .ok_or(RelayError::State("missing job identity"))?;
            if record.payload != expected {
                return Err(RelayError::State(
                    "backup, chunk size, or restore target changed",
                ));
            }
        }
        _ => return Err(RelayError::State("invalid or missing job identity")),
    }
    Ok(())
}

fn append(writer: &mut Writer, bytes: Vec<u8>) -> Result<(), RelayError> {
    match writer.append(bytes)? {
        AppendOutcome::WrittenNotSynced => Ok(()),
        AppendOutcome::PartialWrite { source, .. } | AppendOutcome::SyncFailed { source } => {
            Err(source.into())
        }
        AppendOutcome::Durable => Err(RelayError::State("unexpected append outcome")),
    }
}

fn commit_pending(writer: &mut Writer) -> Result<(), RelayError> {
    match writer.sync()? {
        AppendOutcome::Durable => Ok(()),
        AppendOutcome::PartialWrite { source, .. } | AppendOutcome::SyncFailed { source } => {
            Err(source.into())
        }
        AppendOutcome::WrittenNotSynced => Err(RelayError::State("WAL commit did not complete")),
    }
}

fn byte_offset(sequence: u64, chunk: u64, size: u64) -> Result<u64, RelayError> {
    if sequence == size.div_ceil(chunk) {
        return Ok(size);
    }
    sequence
        .checked_mul(chunk)
        .filter(|&offset| offset < size)
        .ok_or(RelayError::State("chunk sequence exceeds backup size"))
}

fn chunk_bounds(sequence: u64, chunk: u64, size: u64) -> Result<(u64, usize), RelayError> {
    let start = byte_offset(sequence, chunk, size)?;
    let bytes = (size - start).min(chunk);
    if bytes == 0 {
        return Err(RelayError::State(
            "unexpected chunk past the end of the backup",
        ));
    }
    Ok((start, bytes as usize))
}

fn room(dir: &Path, reserve: u64, bytes: u64) -> Result<bool, RelayError> {
    Ok(DiskSpaceSample::read(dir)?
        .available_bytes
        .saturating_sub(reserve)
        >= bytes)
}

fn pump(
    source: &impl BackupSource,
    relay: &mut Writer,
    shared: &Shared,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
    backup: BackupIdentity,
) -> Result<(), RelayError> {
    let chunk = u64::from(config.chunk_bytes);
    let max_encoded = chunk + HEADER_LEN as u64;
    let total = backup.bytes.div_ceil(chunk);
    let mut input = None;
    loop {
        let mut progressed = false;
        let mut reclaimed_to = None;
        let (received, destination_retained) = {
            let mut destination = shared.lock()?;
            let received = destination.journal.durable_next_sequence_id();
            if received == total || destination.stopped {
                return Ok(());
            }

            let frame = relay.replay_from(received)?.next().transpose()?;
            if let Some(frame) = frame {
                let encoded = frame.payload.len() as u64 + HEADER_LEN as u64;
                if encoded
                    <= config
                        .destination_bytes
                        .saturating_sub(destination.journal.retained_bytes())
                    && room(destination_dir, config.minimum_free_bytes, encoded)?
                {
                    append(&mut destination.journal, frame.payload)?;
                    commit_pending(&mut destination.journal)?;
                    reclaimed_to = Some(destination.journal.durable_next_sequence_id());
                    progressed = true;
                    shared.changed.notify_all();
                }
            }
            (received, destination.journal.retained_bytes())
        };

        if let Some(acknowledged) = reclaimed_to {
            relay.reclaim_before(acknowledged)?;
        }

        let next = relay.next_sequence_id();
        if next < total {
            let (offset, length) = chunk_bounds(next, chunk, backup.bytes)?;
            let encoded = length as u64 + HEADER_LEN as u64;
            if encoded <= config.relay_bytes.saturating_sub(relay.retained_bytes())
                && room(relay_dir, config.minimum_free_bytes, encoded + max_encoded)?
            {
                let mut bytes = vec![0; length];
                if input.is_none() {
                    input = Some(source.open_at(offset)?);
                }
                input
                    .as_mut()
                    .expect("backup reader is open")
                    .read_exact(&mut bytes)?;
                append(relay, bytes)?;
                commit_pending(relay)?;
                continue;
            }
        }
        if !progressed {
            let destination = shared.lock()?;
            if destination.stopped
                || destination.journal.durable_next_sequence_id() != received
                || destination.journal.retained_bytes() != destination_retained
            {
                continue;
            }
            // A timed recheck also resumes intake when another process frees disk space.
            let _ = shared
                .changed
                .wait_timeout(destination, Duration::from_millis(100))
                .map_err(|_| RelayError::WorkerPanicked)?;
        }
    }
}

fn restore(
    shared: &Shared,
    checkpoint: &mut Manifest,
    sink: &mut impl RestoreSink,
    chunk: u64,
    total: u64,
    backup: BackupIdentity,
) -> Result<(), RelayError> {
    while checkpoint.durable_end() < total {
        let sequence = checkpoint.durable_end();
        let frame: Frame = {
            let destination = shared
                .changed
                .wait_while(shared.lock()?, |destination| {
                    !destination.stopped
                        && destination.journal.durable_next_sequence_id() <= sequence
                })
                .map_err(|_| RelayError::WorkerPanicked)?;
            if destination.stopped {
                return Ok(());
            }
            destination
                .journal
                .replay_from(sequence)?
                .next()
                .transpose()?
                .ok_or(RelayError::State(
                    "durable chunk missing from destination spool",
                ))?
        };
        let (offset, length) = chunk_bounds(sequence, chunk, backup.bytes)?;
        if frame.sequence_id != sequence || frame.payload.len() != length {
            return Err(RelayError::State(
                "destination chunk does not match its expected range",
            ));
        }
        sink.write_durable(offset, &frame.payload)?;
        checkpoint.advance(sequence + 1)?;
        sink.checkpointed(byte_offset(sequence + 1, chunk, backup.bytes)?)?;
        shared.lock()?.journal.reclaim_before(sequence + 1)?;
        shared.changed.notify_all();
    }
    sink.finish(backup)?;
    Ok(())
}
