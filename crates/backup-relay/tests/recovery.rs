use std::{
    fs::{self, File},
    io,
    path::Path,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread,
    time::{Duration, Instant},
};

use resplix_backup_relay::{
    BackupIdentity, Config, RelayError, RestoreFile, RestoreSink, relay_backup,
};
use tempfile::tempdir;
use wal_rs::HEADER_LEN;

const CHUNK: usize = 128;
const LIMIT: u64 = 2 * (CHUNK + HEADER_LEN) as u64;

fn settings() -> Config {
    Config {
        chunk_bytes: CHUNK as u32,
        relay_bytes: LIMIT,
        destination_bytes: LIMIT,
        minimum_free_bytes: 0,
    }
}

fn open_restore(path: &Path) -> RestoreFile {
    RestoreFile::open(path).unwrap()
}

struct Interrupted {
    file: RestoreFile,
    fail_after_write: bool,
    gate: Option<(SyncSender<()>, Receiver<()>)>,
}

impl RestoreSink for Interrupted {
    fn job_key(&self) -> &[u8] {
        self.file.job_key()
    }

    fn begin(&mut self) -> io::Result<()> {
        self.file.begin()
    }

    fn resume(&mut self, durable_bytes: u64) -> io::Result<()> {
        self.file.resume(durable_bytes)
    }

    fn write_durable(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if let Some((ready, proceed)) = self.gate.take() {
            ready.send(()).unwrap();
            proceed.recv_timeout(Duration::from_secs(15)).unwrap();
        }
        self.file.write_durable(offset, bytes)?;
        if self.fail_after_write && offset == CHUNK as u64 {
            return Err(io::Error::other(
                "interrupted after writing an uncheckpointed chunk",
            ));
        }
        Ok(())
    }

    fn finish(&mut self, identity: BackupIdentity) -> io::Result<()> {
        self.file.finish(identity)
    }
}

fn data() -> Vec<u8> {
    (0..CHUNK * 36 + 19)
        .map(|index| (index % 251) as u8)
        .collect()
}

fn retained_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir.join("chunks"))
        .unwrap()
        .flatten()
        .filter_map(|entry| {
            (entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "wal"))
            .then(|| entry.metadata().ok().map(|metadata| metadata.len()))
            .flatten()
        })
        .sum()
}

#[test]
fn a_stalled_restore_worker_fills_both_spools_and_resumes_in_order() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let relay = root.path().join("relay");
    let destination = root.path().join("destination");
    let target = root.path().join("target");
    let data = data();
    fs::write(&source, &data).unwrap();
    let (ready, working) = sync_channel(0);
    let (release, proceed) = sync_channel(1);
    let mut sink = Interrupted {
        file: open_restore(&target),
        fail_after_write: false,
        gate: Some((ready, proceed)),
    };

    thread::scope(|scope| {
        let worker =
            scope.spawn(|| relay_backup(&source, &relay, &destination, settings(), &mut sink));
        working.recv_timeout(Duration::from_secs(10)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let observation = loop {
            let observed = (retained_bytes(&relay), retained_bytes(&destination));
            if observed == (LIMIT, LIMIT) || Instant::now() >= deadline {
                break observed;
            }
            thread::sleep(Duration::from_millis(10));
        };
        release.send(()).unwrap();
        assert_eq!(observation, (LIMIT, LIMIT));
        worker.join().unwrap().unwrap();
    });
    assert_eq!(fs::read(target).unwrap(), data);
    assert_eq!(retained_bytes(&relay), 0);
    assert_eq!(retained_bytes(&destination), 0);
}

#[test]
fn retry_rewrites_an_uncheckpointed_target_range_and_rejects_a_changed_source() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let relay = root.path().join("relay");
    let destination = root.path().join("destination");
    let target = root.path().join("target");
    let original = data();
    fs::write(&source, &original).unwrap();
    let mut sink = Interrupted {
        file: open_restore(&target),
        fail_after_write: true,
        gate: None,
    };

    let error = relay_backup(&source, &relay, &destination, settings(), &mut sink).unwrap_err();
    assert!(
        matches!(error, RelayError::Io(source) if source.to_string().contains("uncheckpointed"))
    );
    assert_eq!(
        File::open(&target).unwrap().metadata().unwrap().len(),
        (2 * CHUNK) as u64
    );
    drop(sink);

    let mut changed = original.clone();
    changed[0] ^= 1;
    fs::write(&source, &changed).unwrap();
    let mut sink = open_restore(&target);
    assert!(matches!(
        relay_backup(&source, &relay, &destination, settings(), &mut sink),
        Err(RelayError::State(_))
    ));
    fs::write(&source, &original).unwrap();

    let recovered = relay_backup(&source, &relay, &destination, settings(), &mut sink).unwrap();
    assert_eq!(recovered.bytes, original.len() as u64);
    assert_eq!(fs::read(&target).unwrap(), original);
    assert_eq!(
        relay_backup(&source, &relay, &destination, settings(), &mut sink).unwrap(),
        recovered
    );

    fs::remove_file(destination.join("RESTORE")).unwrap();
    assert!(matches!(
        relay_backup(&source, &relay, &destination, settings(), &mut sink),
        Err(RelayError::Wal(wal_rs::WalError::Io(error))) if error.kind() == io::ErrorKind::NotFound
    ));
    assert_eq!(fs::read(target).unwrap(), original);
}

#[test]
fn a_fresh_job_preserves_an_existing_nonempty_restore_file() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("target");
    fs::write(&source, data()).unwrap();
    fs::write(&target, b"existing data").unwrap();
    let mut sink = open_restore(&target);
    let result = relay_backup(
        &source,
        &root.path().join("relay"),
        &root.path().join("destination"),
        settings(),
        &mut sink,
    );
    assert!(
        matches!(result, Err(RelayError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(fs::read(target).unwrap(), b"existing data");
}

#[test]
fn pull_consumer_replays_only_the_unacknowledged_tail() -> Result<(), Box<dyn std::error::Error>> {
    use resplix_backup_relay::{BackupSource, fingerprint, relay_with_reader};
    use std::{io::Read, sync::Mutex};

    struct Source {
        bytes: Vec<u8>,
        opened: Mutex<Vec<u64>>,
    }

    impl BackupSource for Source {
        fn identity(&self) -> io::Result<BackupIdentity> {
            fingerprint(&self.bytes[..])
        }

        fn open_at(&self, offset: u64) -> io::Result<Box<dyn Read + '_>> {
            self.opened.lock().unwrap().push(offset);
            Ok(Box::new(&self.bytes[offset as usize..]))
        }
    }

    let root = tempdir()?;
    let relay = root.path().join("relay");
    let destination = root.path().join("destination");
    let source = Source {
        bytes: data(),
        opened: Mutex::new(Vec::new()),
    };
    let mut restored = Vec::new();
    let first = relay_with_reader(
        &source,
        &relay,
        &destination,
        settings(),
        b"consumer",
        |reader| {
            assert_eq!(reader.durable_offset(), 0);
            reader.confirm_resume()?;
            let first = reader.next_chunk()?.unwrap();
            assert_eq!(first.offset, 0);
            assert!(reader.acknowledge().is_err());
            let mut bytes = vec![0; first.bytes];
            reader.read_exact(&mut bytes)?;
            restored.extend(bytes);
            assert_eq!(reader.acknowledge()?, CHUNK as u64);

            let second = reader.next_chunk()?.unwrap();
            assert_eq!(second.offset, CHUNK as u64);
            let mut bytes = vec![0; second.bytes];
            reader.read_exact(&mut bytes)?;
            restored.extend(bytes);
            Err(io::Error::other("consumer exited before acknowledgement"))
        },
    );
    assert!(
        first
            .unwrap_err()
            .to_string()
            .contains("before acknowledgement")
    );
    assert_eq!(restored.len(), CHUNK * 2);

    assert!(
        relay_with_reader(&source, &relay, &destination, settings(), b"other", |_| {
            panic!("different job reached the consumer")
        })
        .is_err()
    );

    let identity = relay_with_reader(
        &source,
        &relay,
        &destination,
        settings(),
        b"consumer",
        |reader| {
            assert_eq!(reader.durable_offset(), CHUNK as u64);
            restored.truncate(reader.durable_offset() as usize);
            reader.confirm_resume()?;
            while let Some(chunk) = reader.next_chunk()? {
                assert_eq!(chunk.offset, restored.len() as u64);
                let mut bytes = vec![0; chunk.bytes];
                reader.read_exact(&mut bytes)?;
                restored.extend(bytes);
                assert_eq!(reader.acknowledge()?, restored.len() as u64);
            }
            assert_eq!(reader.read(&mut [0])?, 0);
            let identity = fingerprint(restored.as_slice())?;
            assert_eq!(reader.expected_identity(), Some(identity));
            reader.verify(identity)
        },
    )?;
    assert_eq!(restored, source.bytes);
    assert_eq!(identity, source.identity()?);
    let opened = source.opened.lock().unwrap();
    assert_eq!(opened.len(), 2);
    assert_eq!(opened[0], 0);
    assert!(opened[1] >= CHUNK as u64);
    Ok(())
}
