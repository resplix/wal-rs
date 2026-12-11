use std::fs;

use tempfile::tempdir;
use wal_rs::{AppendOutcome, HEADER_LEN, WalError, Writer, WriterOptions};

const RECORD_LEN: u64 = HEADER_LEN as u64 + 1;

fn options() -> WriterOptions {
    WriterOptions {
        max_segment_bytes: 2 * RECORD_LEN,
        ..WriterOptions::default()
    }
}

fn append(writer: &mut Writer, value: u8) {
    assert!(matches!(
        writer.append(vec![value]).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
}

fn commit(writer: &mut Writer) {
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
}

#[test]
fn bounded_writer_backpressures_without_creating_a_segment_and_drains_an_underfilled_tail() {
    let dir = tempdir().unwrap();
    let mut writer = Writer::open_bounded(dir.path(), options(), RECORD_LEN).unwrap();
    append(&mut writer, 7);
    assert!(matches!(
        writer.append(vec![8]),
        Err(WalError::RetentionFull { .. })
    ));
    assert!(!dir.path().join("seg-1.wal").exists());
    assert_eq!(writer.next_sequence_id(), 1);
    assert_eq!(writer.retained_bytes(), RECORD_LEN);
    assert_eq!(writer.reclaim_before(1).unwrap(), 0);
    commit(&mut writer);
    assert_eq!(writer.reclaim_before(1).unwrap(), RECORD_LEN);
    assert_eq!(writer.retained_bytes(), 0);
    assert_eq!(writer.durable_end(), RECORD_LEN);
    drop(writer);

    let mut writer = Writer::open_bounded(dir.path(), options(), RECORD_LEN).unwrap();
    assert_eq!(writer.first_sequence_id(), 1);
    assert_eq!(writer.next_sequence_id(), 1);
    assert!(writer.replay().next().is_none());
    assert!(matches!(
        writer.replay_from(0),
        Err(WalError::SequenceReclaimed { .. })
    ));
    assert!(matches!(
        writer.append(vec![0; 2]),
        Err(WalError::FrameExceedsRetention { .. })
    ));
    append(&mut writer, 8);
    commit(&mut writer);
    assert_eq!(writer.replay().next().unwrap().unwrap().sequence_id, 1);
}

#[test]
fn recovery_finishes_an_interrupted_reclaim_without_hiding_retained_damage() {
    let dir = tempdir().unwrap();
    let expired = dir.path().join("seg-0.wal");
    {
        let mut writer = Writer::open_with_options(dir.path(), options()).unwrap();
        for value in 0..5 {
            append(&mut writer, value);
        }
        commit(&mut writer);
        let old_segment = fs::read(&expired).unwrap();
        assert_eq!(writer.reclaim_before(1).unwrap(), 0);
        assert_eq!(writer.reclaim_before(2).unwrap(), 2 * RECORD_LEN);
        assert!(matches!(
            writer.reclaim_before(6),
            Err(WalError::InvalidAcknowledgement { .. })
        ));
        assert_eq!(
            writer
                .replay_from(3)
                .unwrap()
                .map(|frame| frame.unwrap().sequence_id)
                .collect::<Vec<_>>(),
            [3, 4]
        );
        append(&mut writer, 5);
        assert!(writer.replay_from(5).unwrap().next().is_none());
        // Simulate a crash after publishing the new origin and before the unlink.
        fs::write(&expired, old_segment).unwrap();
    }

    let writer = Writer::open_with_options(dir.path(), options()).unwrap();
    assert!(!expired.exists());
    assert_eq!(writer.first_sequence_id(), 2);
    assert_eq!(writer.next_sequence_id(), 6);
    assert_eq!(
        writer
            .replay()
            .map(|frame| frame.unwrap().sequence_id)
            .collect::<Vec<_>>(),
        [2, 3, 4]
    );
    drop(writer);

    fs::remove_file(dir.path().join("seg-1.wal")).unwrap();
    assert!(matches!(
        Writer::open(dir.path()),
        Err(WalError::SegmentLayout(_))
    ));
}

#[test]
fn failed_origin_publication_keeps_all_segments_and_poisons_the_writer() {
    let dir = tempdir().unwrap();
    let mut writer = Writer::open_with_options(dir.path(), options()).unwrap();
    for value in 0..3 {
        append(&mut writer, value);
    }
    commit(&mut writer);
    let manifest = dir.path().join("MANIFEST");
    fs::rename(&manifest, dir.path().join("before")).unwrap();
    fs::create_dir(&manifest).unwrap();

    assert!(writer.reclaim_before(2).is_err());
    assert_eq!(writer.first_sequence_id(), 0);
    assert!(dir.path().join("seg-0.wal").is_file());
    assert!(matches!(
        writer.append(vec![3]),
        Err(WalError::Poisoned { .. })
    ));
    drop(writer);

    fs::remove_dir(&manifest).unwrap();
    fs::rename(dir.path().join("before"), manifest).unwrap();
    let writer = Writer::open(dir.path()).unwrap();
    assert_eq!(writer.replay().count(), 3);
}
