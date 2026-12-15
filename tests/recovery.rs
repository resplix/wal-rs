use std::io::{Seek, SeekFrom, Write};

use wal_rs::frame::Frame;
use wal_rs::manifest::Manifest;
use wal_rs::reader::{RecoveryVerdict, scan_segment};
use wal_rs::{AppendOutcome, Writer, WriterOptions};

use tempfile::TempDir;

fn write_frames(path: &std::path::Path, frames: &[Frame]) {
    let mut f = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut buf = Vec::new();
    for frame in frames {
        frame.encode_into(&mut buf);
    }
    f.write_all(&buf).unwrap();
    f.sync_data().unwrap();
}

fn frame(seq: u64, payload: &[u8]) -> Frame {
    Frame::new(seq, payload.to_vec()).unwrap()
}

#[test]
fn clean_recovery() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    let frames = vec![frame(0, b"a"), frame(1, b"bb"), frame(2, b"ccc")];
    write_frames(&seg, &frames);

    let total: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();
    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(total).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::Clean {
            last_valid_offset,
            last_seq,
        } => {
            assert_eq!(last_valid_offset, total);
            assert_eq!(last_seq, Some(2));
        }
        v => panic!("expected Clean, got {v:?}"),
    }
}

#[test]
fn torn_tail_header() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    let frames = vec![frame(0, b"a"), frame(1, b"bb")];
    write_frames(&seg, &frames);
    let good_end: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();

    // Append half a header — torn write.
    let mut f = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[0x58, 0x50, 0x53, 0x52, 0, 0, 0, 0]).unwrap();
    f.sync_data().unwrap();

    // Manifest advanced only to good_end (fsync didn't complete).
    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(good_end).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::TornTail {
            truncate_at,
            last_seq,
        } => {
            assert_eq!(truncate_at, good_end);
            assert_eq!(last_seq, Some(1));
        }
        v => panic!("expected TornTail, got {v:?}"),
    }
}

#[test]
fn torn_tail_payload() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    let frames = vec![frame(0, b"a"), frame(1, b"b".repeat(100).as_slice())];
    write_frames(&seg, &frames);
    let good_end: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();

    // Truncate mid-payload of frame 1.
    let f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
    f.set_len(good_end - 50).unwrap();
    f.sync_data().unwrap();

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(frames[0].encoded_len() as u64).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::TornTail { truncate_at, .. } => {
            // The watermark only confirmed frame 0.
            assert_eq!(truncate_at, frames[0].encoded_len() as u64);
        }
        v => panic!("expected TornTail, got {v:?}"),
    }
}

#[test]
fn mid_log_corruption_fails_closed() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    let frames: Vec<_> = (0..5)
        .map(|i| frame(i, format!("p{i}").as_bytes()))
        .collect();
    write_frames(&seg, &frames);
    let total: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(total).unwrap();

    // Corrupt a byte in the middle of frame 2's payload.
    let offset_of_frame_2: u64 = frames[..2].iter().map(|f| f.encoded_len() as u64).sum();
    let corrupt_at = offset_of_frame_2 + 20 + 1; // header + 1 byte into payload
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg)
        .unwrap();
    f.seek(SeekFrom::Start(corrupt_at)).unwrap();
    let mut byte = [0u8; 1];
    std::io::Read::read_exact(&mut f, &mut byte).unwrap();
    byte[0] ^= 0xFF;
    f.seek(SeekFrom::Start(corrupt_at)).unwrap();
    f.write_all(&byte).unwrap();
    f.sync_data().unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption {
            offset,
            durable_end,
            ..
        } => {
            assert_eq!(offset, offset_of_frame_2);
            assert_eq!(durable_end, total);
        }
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn sequence_gap_fails_closed() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    // Gap: seq 0, 1, 5, 6
    let frames = vec![
        frame(0, b"a"),
        frame(1, b"b"),
        frame(5, b"c"),
        frame(6, b"d"),
    ];
    write_frames(&seg, &frames);
    let total: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(total).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption { seq_id, .. } => {
            assert_eq!(seq_id, Some(5));
        }
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn garbage_tail_is_torn() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    let frames = vec![frame(0, b"a"), frame(1, b"bb")];
    write_frames(&seg, &frames);
    let good_end: u64 = frames.iter().map(|f| f.encoded_len() as u64).sum();

    // Append random garbage beyond the durable watermark.
    let mut f = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[0xAA; 64]).unwrap();
    f.sync_data().unwrap();

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(good_end).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::TornTail { truncate_at, .. } => {
            assert_eq!(truncate_at, good_end);
        }
        v => panic!("expected TornTail, got {v:?}"),
    }
}

#[test]
fn stale_manifest_is_conservative() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    // Write 3 frames, but manifest only knows about the first 2.
    let frames = vec![frame(0, b"a"), frame(1, b"bb"), frame(2, b"ccc")];
    write_frames(&seg, &frames);
    let durable_prefix: u64 = frames[..2].iter().map(|f| f.encoded_len() as u64).sum();

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(durable_prefix).unwrap();

    // Corrupt frame 2 (which is *beyond* the manifest's watermark).
    // Note: we don't corrupt the header, just flip a payload byte.
    let offset_of_frame_2 = durable_prefix;
    let corrupt_at = offset_of_frame_2 + 20;
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg)
        .unwrap();
    f.seek(SeekFrom::Start(corrupt_at)).unwrap();
    let mut b = [0u8; 1];
    std::io::Read::read_exact(&mut f, &mut b).unwrap();
    b[0] ^= 0xFF;
    f.seek(SeekFrom::Start(corrupt_at)).unwrap();
    f.write_all(&b).unwrap();
    f.sync_data().unwrap();

    // Corruption is at offset_of_frame_2, which equals durable_end.
    // Per the model, X >= D → torn tail. Truncate at last good (= durable_end).
    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::TornTail { truncate_at, .. } => {
            assert_eq!(truncate_at, durable_prefix);
        }
        v => panic!("expected TornTail (conservative), got {v:?}"),
    }
}

#[test]
fn bounded_reclaim_upgrades_manifest_and_preserves_offsets_across_reopen() {
    let dir = TempDir::new().unwrap();
    let options = WriterOptions {
        max_segment_bytes: 64,
        max_payload_bytes: 32,
    };
    let mut writer = Writer::open_bounded(dir.path(), options, 96).unwrap();

    // Two 32-byte frames (20-byte header + 12-byte payload) fill one 64-byte segment.
    for seq in 0..2 {
        assert!(matches!(
            writer.append(vec![seq as u8; 12]).unwrap(),
            AppendOutcome::WrittenNotSynced
        ));
    }
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
    assert_eq!(writer.retained_bytes(), 64);

    // A third 32-byte frame fits within 96 bytes after rotating, a fourth hits RetentionFull.
    assert!(matches!(
        writer.append(vec![2u8; 12]).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
    assert!(matches!(
        writer.append(vec![3u8; 12]),
        Err(wal_rs::WalError::RetentionFull { .. })
    ));

    // Reclaim the caught-up log, sealing the active segment too.
    let reclaimed = writer.reclaim_before(3).unwrap();
    assert_eq!(reclaimed, 96);
    assert_eq!(writer.retained_bytes(), 0);
    assert_eq!(writer.first_sequence_id(), 3);
    assert_eq!(writer.durable_next_sequence_id(), 3);
    drop(writer);

    // Reopen and verify retained origin, Manifest v2 persistence, and sequence continuity.
    let mut reopened = Writer::open_bounded(dir.path(), options, 96).unwrap();
    assert_eq!(reopened.first_sequence_id(), 3);
    assert_eq!(reopened.next_sequence_id(), 3);
    assert_eq!(reopened.durable_end(), 96);
    assert!(matches!(
        reopened.replay_from(0),
        Err(wal_rs::WalError::SequenceReclaimed {
            sequence: 0,
            first: 3
        })
    ));
    assert!(matches!(
        reopened.append(vec![3u8; 12]).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
    assert!(matches!(reopened.sync().unwrap(), AppendOutcome::Durable));
    let frames: Vec<_> = reopened.replay().map(|r| r.unwrap()).collect();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].sequence_id, 3);
    assert_eq!(frames[0].payload, vec![3u8; 12]);
}
