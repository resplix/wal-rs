use std::fs::{self, OpenOptions};
use std::io::Write;

use tempfile::TempDir;
use wal_rs::{
    AppendOutcome, Frame, HEADER_LEN, LEGACY_MAGIC, Manifest, WalError, Writer, WriterOptions,
    checksum::crc32c_bare,
};

fn append(writer: &mut Writer, payload: &[u8]) {
    assert!(matches!(
        writer.append(payload.to_vec()).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
}

fn commit(writer: &mut Writer) {
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
}

fn options() -> WriterOptions {
    WriterOptions {
        max_segment_bytes: 2 * (HEADER_LEN as u64 + 1),
        ..WriterOptions::default()
    }
}

#[test]
fn rotation_preserves_one_commit_boundary_and_global_sequences() {
    let dir = TempDir::new().unwrap();
    let expected: Vec<_> = (0..5)
        .map(|id| Frame::new(id, vec![id as u8]).unwrap())
        .collect();
    {
        let mut writer = Writer::open_with_options(dir.path(), options()).unwrap();
        for frame in &expected {
            append(&mut writer, &frame.payload);
        }
        assert_eq!(writer.durable_end(), 0);
        assert_eq!(writer.replay().count(), 0);
        assert_eq!(
            fs::metadata(dir.path().join("seg-1.wal")).unwrap().len(),
            options().max_segment_bytes
        );
        commit(&mut writer);
        assert_eq!(writer.durable_end(), 5 * (HEADER_LEN as u64 + 1));
    }

    let mut writer = Writer::open_with_options(dir.path(), options()).unwrap();
    assert_eq!(writer.next_sequence_id(), 5);
    append(&mut writer, b"z");
    let replayed = writer.replay().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(replayed, expected);
    commit(&mut writer);
    let last = writer.replay().last().unwrap().unwrap();
    assert_eq!(last, Frame::new(5, b"z".to_vec()).unwrap());
}

#[test]
fn reopening_a_legacy_log_appends_and_preserves_the_original_bytes() {
    let dir = TempDir::new().unwrap();
    let segment = dir.path().join("seg-0.wal");
    let legacy_payload = b"legacy";
    let mut legacy = Vec::new();
    legacy.extend_from_slice(&LEGACY_MAGIC.to_le_bytes());
    legacy.extend_from_slice(&0_u64.to_le_bytes());
    legacy.extend_from_slice(&(legacy_payload.len() as u32).to_le_bytes());
    legacy.extend_from_slice(&crc32c_bare(legacy_payload).to_le_bytes());
    legacy.extend_from_slice(legacy_payload);
    fs::write(&segment, &legacy).unwrap();
    OpenOptions::new()
        .write(true)
        .open(&segment)
        .unwrap()
        .sync_all()
        .unwrap();
    Manifest::open_or_create(dir.path().join("MANIFEST"))
        .unwrap()
        .advance(legacy.len() as u64)
        .unwrap();

    let mut writer = Writer::open(dir.path()).unwrap();
    append(&mut writer, b"new");
    commit(&mut writer);
    assert!(fs::read(segment).unwrap().starts_with(&legacy));
    assert_eq!(
        writer.replay().collect::<Result<Vec<_>, _>>().unwrap(),
        [
            Frame::new(0, legacy_payload.to_vec()).unwrap(),
            Frame::new(1, b"new".to_vec()).unwrap()
        ]
    );
}

#[test]
fn second_writer_cannot_open_until_the_first_releases_its_lock() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nested").join("wal");
    let first = Writer::open(&path).unwrap();
    assert!(matches!(Writer::open(&path), Err(WalError::WriterBusy)));
    drop(first);
    Writer::open(&path).unwrap();
}

#[test]
fn missing_manifest_and_exact_boundary_data_loss_fail_closed() {
    let dir = TempDir::new().unwrap();
    let segment = dir.path().join("seg-0.wal");
    {
        let mut writer = Writer::open(dir.path()).unwrap();
        append(&mut writer, b"a");
        append(&mut writer, b"b");
        commit(&mut writer);
    }
    let first_end = HEADER_LEN as u64 + 1;
    let file = OpenOptions::new().write(true).open(&segment).unwrap();
    file.set_len(first_end).unwrap();
    drop(file);
    assert!(
        matches!(Writer::open(dir.path()), Err(WalError::MidLogCorruption { offset, .. }) if offset == first_end)
    );

    let manifest = dir.path().join("MANIFEST");
    fs::remove_file(&manifest).unwrap();
    assert!(matches!(
        Writer::open(dir.path()),
        Err(WalError::ManifestCorrupt { .. })
    ));
    assert!(!manifest.exists());
    assert_eq!(fs::metadata(segment).unwrap().len(), first_end);
}

#[test]
fn recovery_repairs_the_active_tail_but_rejects_corruption_in_sealed_segments() {
    let dir = TempDir::new().unwrap();
    {
        let mut writer = Writer::open_with_options(dir.path(), options()).unwrap();
        for payload in [b"a", b"b", b"c"] {
            append(&mut writer, payload);
        }
        commit(&mut writer);
    }
    let tail = dir.path().join("seg-1.wal");
    OpenOptions::new()
        .append(true)
        .open(&tail)
        .unwrap()
        .write_all(b"torn")
        .unwrap();
    {
        let writer = Writer::open_with_options(dir.path(), options()).unwrap();
        assert_eq!(writer.next_sequence_id(), 3);
        assert_eq!(writer.replay().count(), 3);
        assert_eq!(fs::metadata(tail).unwrap().len(), HEADER_LEN as u64 + 1);
    }

    let sealed = dir.path().join("seg-0.wal");
    let mut data = fs::read(&sealed).unwrap();
    data.push(0xff);
    fs::write(&sealed, data).unwrap();
    assert!(matches!(
        Writer::open(dir.path()),
        Err(WalError::MidLogCorruption { .. })
    ));
}

#[test]
fn manifest_publication_failure_preserves_the_in_memory_watermark_and_poisons() {
    let dir = TempDir::new().unwrap();
    let mut writer = Writer::open(dir.path()).unwrap();
    append(&mut writer, b"confirmed");
    commit(&mut writer);
    let durable_end = writer.durable_end();

    let manifest = dir.path().join("MANIFEST");
    let backup = dir.path().join("original");
    fs::rename(&manifest, &backup).unwrap();
    fs::create_dir(&manifest).unwrap();
    append(&mut writer, b"pending");

    assert!(matches!(
        writer.sync().unwrap(),
        AppendOutcome::SyncFailed { .. }
    ));
    assert_eq!(writer.durable_end(), durable_end);
    assert!(matches!(
        writer.append(b"rejected".to_vec()),
        Err(WalError::Poisoned { .. })
    ));
    assert_eq!(
        writer
            .replay()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        1
    );
    drop(writer);

    fs::remove_dir(&manifest).unwrap();
    fs::rename(backup, manifest).unwrap();
    let writer = Writer::open(dir.path()).unwrap();
    assert_eq!(writer.durable_end(), durable_end);
    assert_eq!(writer.next_sequence_id(), 2);
}

#[test]
fn a_lower_payload_limit_preserves_existing_records() {
    let dir = TempDir::new().unwrap();
    {
        let mut writer = Writer::open(dir.path()).unwrap();
        append(&mut writer, b"existing");
        commit(&mut writer);
    }

    let mut writer = Writer::open_with_options(
        dir.path(),
        WriterOptions {
            max_payload_bytes: 1,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        writer.replay().next().unwrap().unwrap().payload,
        b"existing"
    );
    assert!(matches!(
        writer.append(b"too large".to_vec()),
        Err(WalError::PayloadTooLarge { .. })
    ));
    assert_eq!(writer.next_sequence_id(), 1);
    append(&mut writer, b"x");
    commit(&mut writer);
}

#[test]
fn a_watermark_inside_a_frame_fails_closed() {
    let dir = TempDir::new().unwrap();
    let segment = dir.path().join("seg-0.wal");
    {
        let mut writer = Writer::open(dir.path()).unwrap();
        append(&mut writer, b"record");
    }
    let length = fs::metadata(&segment).unwrap().len();
    Manifest::open(dir.path().join("MANIFEST"))
        .unwrap()
        .advance(length - 1)
        .unwrap();
    assert!(matches!(
        Writer::open(dir.path()),
        Err(WalError::MidLogCorruption { offset: 0, .. })
    ));
    assert_eq!(fs::metadata(&segment).unwrap().len(), length);
}

#[cfg(feature = "sentinel")]
#[test]
fn sentinel_observes_commit_without_changing_the_durability_outcome() {
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    let mut writer = Writer::open(dir.path()).unwrap();
    let probe = sentinel_io::StorageProbe::new(Duration::ZERO);
    assert!(writer.sync_observed(&probe).unwrap().event.is_none());

    append(&mut writer, b"record");
    let observation = writer.sync_observed(&probe).unwrap();
    assert!(matches!(observation.outcome, AppendOutcome::Durable));
    assert!(matches!(
        observation.event.unwrap().kind,
        sentinel_io::StorageEventKind::SlowSync { .. }
    ));
}
