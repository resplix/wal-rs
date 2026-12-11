use std::fs;
use std::io::Write;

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
    assert_eq!(writer.durable_next_sequence_id(), 0);
    assert!(matches!(
        writer.reclaim_before(1),
        Err(WalError::InvalidAcknowledgement { .. })
    ));
    commit(&mut writer);
    assert_eq!(writer.durable_next_sequence_id(), 1);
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
    assert_eq!(writer.durable_next_sequence_id(), 5);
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

#[test]
fn two_bounded_spools_propagate_backpressure_and_restart_in_order() {
    let dir = tempdir().unwrap();
    let relay_path = dir.path().join("relay");
    let destination_path = dir.path().join("destination");
    let limit = 2 * RECORD_LEN;
    let mut relay = Writer::open_bounded(&relay_path, options(), limit).unwrap();
    let mut destination = Writer::open_bounded(&destination_path, options(), limit).unwrap();
    let data: Vec<u8> = (0..18).collect();

    // Let the destination receiver take the first two frames while its
    // restore worker is stalled. Then fill the relay behind it.
    for &byte in &data[..2] {
        append(&mut relay, byte);
    }
    commit(&mut relay);
    relay_to_destination(&mut relay, &mut destination);
    for &byte in &data[2..4] {
        append(&mut relay, byte);
    }
    commit(&mut relay);
    let frame = relay.replay().next().unwrap().unwrap();
    assert!(matches!(
        destination.append(frame.payload),
        Err(WalError::RetentionFull { .. })
    ));
    assert!(matches!(
        relay.append(vec![4]),
        Err(WalError::RetentionFull { .. })
    ));
    drop(relay);
    drop(destination);

    let mut relay = Writer::open_bounded(&relay_path, options(), limit).unwrap();
    let mut destination = Writer::open_bounded(&destination_path, options(), limit).unwrap();
    assert_eq!(destination.durable_next_sequence_id(), 2);
    assert_eq!(relay.first_sequence_id(), 2);

    let mut restored = Vec::new();
    let output = dir.path().join("restore-bytes");
    let mut remaining = data[4..].iter().copied();
    for _ in data.chunks(2) {
        for frame in destination.replay() {
            restored.extend(frame.unwrap().payload);
        }
        // The test writes and syncs the restore area before returning space.
        let mut file = fs::File::create(&output).unwrap();
        file.write_all(&restored).unwrap();
        file.sync_all().unwrap();
        destination.reclaim_before(restored.len() as u64).unwrap();

        relay_to_destination(&mut relay, &mut destination);
        for byte in remaining.by_ref().take(2) {
            append(&mut relay, byte);
        }
        commit(&mut relay);
        assert!(relay.retained_bytes() <= limit);
        assert!(destination.retained_bytes() <= limit);
    }
    assert_eq!(fs::read(output).unwrap(), data);
}

fn relay_to_destination(relay: &mut Writer, destination: &mut Writer) {
    for frame in relay
        .replay_from(destination.durable_next_sequence_id())
        .unwrap()
    {
        let frame = frame.unwrap();
        assert_eq!(destination.next_sequence_id(), frame.sequence_id);
        assert!(matches!(
            destination.append(frame.payload).unwrap(),
            AppendOutcome::WrittenNotSynced
        ));
    }
    commit(destination);
    relay
        .reclaim_before(destination.durable_next_sequence_id())
        .unwrap();
}
