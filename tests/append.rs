use wal_rs::writer::{AppendOutcome, Writer};
use wal_rs::reader::{scan_segment, RecoveryVerdict};
//use wal_rs::recovery::recover_and_open;  
use wal_rs::manifest::Manifest;
use tempfile::TempDir;

#[test]
fn append_sync_recover_round_trip() {
    let dir = TempDir::new().unwrap();

    let last_seq = {
        let mut w = Writer::open(dir.path()).unwrap();
        for i in 0..10u64 {
            assert!(matches!(
                w.append(format!("record-{i}").into_bytes()).unwrap(),
                AppendOutcome::WrittenNotSynced
            ));
        }
        assert!(matches!(w.sync().unwrap(), AppendOutcome::Durable));
        w.next_sequence_id() - 1
    };

    // Reopen — recovery should see Clean and resume at seq 10.
    let w = Writer::open(dir.path()).unwrap();
    assert_eq!(w.next_sequence_id(), 10);
    assert_eq!(w.durable_end() > 0, true);

    // Also verify with the raw scanner.
    let man = Manifest::open_or_create(dir.path().join("MANIFEST")).unwrap();
    match scan_segment(dir.path().join("seg-0.wal"), &man).unwrap() {
        RecoveryVerdict::Clean { last_seq: seen, .. } => assert_eq!(seen, Some(9)),
        v => panic!("expected Clean, got {v:?}"),
    }
    let _ = last_seq;
}