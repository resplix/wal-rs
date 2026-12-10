//! Corruption scenarios: bytes mutated *after* the writer confirmed
//! durability. These must all fail closed. The manifest's watermark
//! is >= the corruption offset, so the scanner classifies them as
//! MidLogCorruption, and recovery refuses to open.

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};

use wal_rs::WalError;
use wal_rs::frame::{Frame, HEADER_LEN};
use wal_rs::manifest::Manifest;
use wal_rs::reader::{RecoveryVerdict, scan_segment};
use wal_rs::writer::{AppendOutcome, Writer};

use tempfile::TempDir;

fn write_frames_synced(dir: &std::path::Path, payloads: &[&[u8]]) -> u64 {
    let mut w = Writer::open(dir).unwrap();
    for p in payloads {
        assert!(matches!(
            w.append(p.to_vec()).unwrap(),
            AppendOutcome::WrittenNotSynced
        ));
    }
    assert!(matches!(w.sync().unwrap(), AppendOutcome::Durable));
    w.durable_end()
}

fn flip_byte(path: &std::path::Path, offset: u64) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= 0xFF;
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(&b).unwrap();
    f.sync_data().unwrap();
}

#[test]
fn payload_bitflip_fails_closed() {
    let dir = TempDir::new().unwrap();
    let total = write_frames_synced(dir.path(), &[b"alpha", b"bravo", b"charlie"]);
    let seg = dir.path().join("seg-0.wal");

    // Flip a byte inside frame 1's payload (frame 0 header = 20,
    // frame 0 payload = 5, frame 1 header = 20, so payload starts at 45).
    flip_byte(&seg, 45 + 2);

    let m = Manifest::open_or_create(dir.path().join("MANIFEST")).unwrap();
    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption {
            offset,
            durable_end,
            ..
        } => {
            assert_eq!(offset, 25); // start of frame 1
            assert_eq!(durable_end, total);
        }
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn header_seq_bitflip_fails_closed() {
    let dir = TempDir::new().unwrap();
    write_frames_synced(dir.path(), &[b"alpha", b"bravo"]);
    let seg = dir.path().join("seg-0.wal");

    // Frame 1 starts at offset 25 (20 header + 5 payload for frame 0).
    // sequence_id is at frame_start + 4 = 29.
    flip_byte(&seg, 29);

    let m = Manifest::open_or_create(dir.path().join("MANIFEST")).unwrap();
    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption { .. } => {}
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn header_len_bitflip_fails_closed() {
    let dir = TempDir::new().unwrap();
    write_frames_synced(dir.path(), &[b"alpha", b"bravo"]);
    let seg = dir.path().join("seg-0.wal");

    // payload_len is at frame_start + 12 = 25 + 12 = 37.
    flip_byte(&seg, 37);

    let m = Manifest::open_or_create(dir.path().join("MANIFEST")).unwrap();
    match scan_segment(&seg, &m).unwrap() {
        // Corrupting payload_len makes the CRC mismatch (len is covered),
        // OR makes the length absurd. Either way, not Clean.
        RecoveryVerdict::MidLogCorruption { .. } => {}
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn recovery_refuses_to_open_on_mid_log_corruption() {
    let dir = TempDir::new().unwrap();
    write_frames_synced(dir.path(), &[b"one", b"two", b"three"]);
    let seg = dir.path().join("seg-0.wal");

    // Corrupt frame 1's payload.
    flip_byte(&seg, 20 + 3 + 20 + 1);

    // Writer::open must return MidLogCorruption, NOT truncate.
    match Writer::open(dir.path()) {
        Err(WalError::MidLogCorruption { .. }) => {}
        Ok(_) => panic!("expected MidLogCorruption, writer opened anyway"),
        Err(e) => panic!("expected MidLogCorruption, got {e:?}"),
    }
}

#[test]
fn bad_magic_fails_closed() {
    let dir = TempDir::new().unwrap();
    write_frames_synced(dir.path(), &[b"x", b"y"]);
    let seg = dir.path().join("seg-0.wal");

    let second_frame = HEADER_LEN as u64 + 1;
    for i in second_frame..second_frame + 4 {
        flip_byte(&seg, i);
    }

    let m = Manifest::open_or_create(dir.path().join("MANIFEST")).unwrap();
    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption { offset, .. } => assert_eq!(offset, second_frame),
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn sequence_gap_fails_closed() {
    let dir = TempDir::new().unwrap();
    let seg = dir.path().join("seg-0.wal");
    let man = dir.path().join("MANIFEST");

    // Hand-craft a segment with a sequence gap: 0, 1, 7.
    let frames = vec![
        Frame::new(0, b"a".to_vec()).unwrap(),
        Frame::new(1, b"b".to_vec()).unwrap(),
        Frame::new(7, b"c".to_vec()).unwrap(),
    ];
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&seg)
        .unwrap();
    let mut buf = Vec::new();
    for fr in &frames {
        fr.encode_into(&mut buf);
    }
    f.write_all(&buf).unwrap();
    f.sync_data().unwrap();
    let total = buf.len() as u64;

    let mut m = Manifest::open_or_create(&man).unwrap();
    m.advance(total).unwrap();

    match scan_segment(&seg, &m).unwrap() {
        RecoveryVerdict::MidLogCorruption { seq_id, .. } => assert_eq!(seq_id, Some(7)),
        v => panic!("expected MidLogCorruption, got {v:?}"),
    }
}

#[test]
fn manifest_corruption_fails_closed() {
    let dir = TempDir::new().unwrap();
    write_frames_synced(dir.path(), &[b"a", b"b"]);

    // Corrupt the manifest CRC.
    let man_path = dir.path().join("MANIFEST");
    let mut bytes = std::fs::read(&man_path).unwrap();
    bytes[8] ^= 0xFF; // flip a durable-field byte
    std::fs::write(&man_path, &bytes).unwrap();

    match Manifest::open_or_create(&man_path) {
        Err(WalError::ManifestCorrupt { .. }) => {}
        other => panic!("expected ManifestCorrupt, got {other:?}"),
    }
}
