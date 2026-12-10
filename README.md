# wal-rs

A segmented, append-only write-ahead log for Rust storage and streaming applications. Use it to persist checkpoint records and replay them in sequence order.

## Append, commit, and replay

```no_run
use std::io;

use wal_rs::{AppendOutcome, Writer};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut wal = Writer::open("./checkpoints")?;
for record in wal.replay() {
    let record = record?;
    println!("confirmed record {}", record.sequence_id);
}

match wal.append(b"source position".to_vec())? {
    AppendOutcome::WrittenNotSynced => {}
    outcome => return Err(io::Error::other(format!("append failed: {outcome:?}")).into()),
}

match wal.sync()? {
    AppendOutcome::Durable => { /* The caller may now acknowledge the checkpoint. */ }
    outcome => return Err(io::Error::other(format!("commit failed: {outcome:?}")).into()),
}
# Ok(())
# }
```

Append multiple records before calling `sync` to commit them together. Rotation can sync a sealed segment while appending the batch. Only `AppendOutcome::Durable` confirms the full prefix for acknowledgement.

`Writer::open_with_options` sets the maximum size of newly appended records and the segment size limit. The defaults are a 64 MiB payload limit and a 256 MiB segment limit. Limits for new writes leave existing records readable. `Writer::open` takes an exclusive lock on the directory's `LOCK` file. Keep that file and the segment names intact while a writer is open.

## Recovery

Recovery validates records in order, rejects missing or damaged durable data, and truncates a torn suffix of the active segment. Replay streams only the durable prefix. Complete records past the watermark may survive recovery and become durable on a later sync. Plan downstream replay and deduplication around the possibility of an unacknowledged operation having survived.

New frames use CRC32C over the sequence, payload length, and payload. Existing payload-only frames remain readable under their original magic. After writing new frames, continue using a reader that supports the new framing. See the [recovery and wire format](docs/recovery-model.md) and [durability contract](docs/durability.md).

## Sentinel telemetry

Enable the `sentinel` feature to time commits with `resplix-sentinel-io`. Once the WAL has pending records, `Writer::sync_observed(&StorageProbe)` returns the original WAL outcome and an optional Sentinel storage event. An event can be logged or exported independently of the acknowledgement decision.

## Validation

Run `cargo test --all-features` and `cargo clippy --all-targets --all-features -- -D warnings`. Use a local filesystem whose file and metadata sync operations meet the durability assumptions described in the contract. Filesystem power-loss validation and Rust/Go wire compatibility remain release work.

## License

Apache-2.0 OR MIT
