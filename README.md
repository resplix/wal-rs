# wal-rs

A segmented, append-only write-ahead log for Rust storage and streaming applications. Use it to persist checkpoint records and replay them in sequence order.

## Installation

```toml
[dependencies]
wal_rs = { package = "resplix-wal-rs", version = "0.2" }
```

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

## Bounded retention

Open a spool with `Writer::open_bounded(path, options, max_retained_bytes)`. The cap counts encoded frames, including pending writes. Allow separate disk headroom for filesystem allocation and WAL metadata. Appends return `RetentionFull` before writing when the budget is exhausted. A frame that can never fit returns `FrameExceedsRetention`.

Read confirmed records with `replay_from(sequence)` and recover the local exclusive receipt boundary with `durable_next_sequence_id()`. After the downstream consumer durably commits a contiguous prefix, call `reclaim_before(next_sequence)` with its exclusive acknowledgement. The writer discards only fully acknowledged, durable segments. If the consumer has caught up, it seals and reclaims the active segment too. Sequence IDs and the absolute byte watermark continue from their previous values even when the spool is empty.

Version 0.2 can open existing 0.1 logs. Reclaiming the first segment upgrades that log to manifest version 2, which requires a retention-aware reader. [Recovery and wire format](docs/recovery-model.md).

The [backup relay crate](crates/backup-relay/README.md) uses these APIs to move an immutable backup through two bounded spools into a restore worker.

## Recovery

Recovery validates records in order, rejects missing or damaged durable data, and truncates a torn suffix of the active segment. Replay streams only the retained durable prefix. Complete records past the watermark may survive recovery and become durable on a later sync. Plan downstream replay and deduplication around the possibility of an unacknowledged operation having survived.

New frames use CRC32C over the sequence, payload length, and payload. Existing payload-only frames remain readable under their original magic. After writing new frames, continue using a reader that supports the new framing. See the [recovery and wire format](docs/recovery-model.md) and [durability contract](docs/durability.md).

## Sentinel telemetry

Enable the `sentinel` feature to time commits with `resplix-sentinel-io`. Once the WAL has pending records, `Writer::sync_observed(&StorageProbe)` returns the original WAL outcome and an optional Sentinel storage event. An event can be logged or exported independently of the acknowledgement decision.

### Shutdown and memory pressure

A CLI can install Sentinel's process-wide signal handlers at startup and
attach the latch with `Writer::watch_shutdown`. Subsequent appends return
`WalError::ShutdownRequested` once the writer observes the latch. An append
already in progress can finish. Stop intake, wait for in-flight work, then
call `sync()` or `sync_observed()` to commit accepted records. Applications
that already own signal handling can coordinate the same final sync directly.

```no_run
# #[cfg(feature = "sentinel")]
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use wal_rs::{AppendOutcome, Writer, sentinel::{MemoryProbe, ShutdownSignals}};

let mut wal = Writer::open("./checkpoints")?;
wal.watch_shutdown(ShutdownSignals::install()?);

let memory = MemoryProbe::new(Some(10.0), Some(5.0))?;
// Poll at a batch boundary, before requesting more work.
let stop_intake = wal.shutdown_requested().is_some() || match memory.poll() {
    Ok(pressure) => pressure.is_some(),
    Err(error) => {
        eprintln!("memory probe unavailable: {error}");
        false
    }
};
if stop_intake {
    match wal.sync()? {
        AppendOutcome::Durable => { /* Acknowledge accepted records. */ }
        outcome => return Err(std::io::Error::other(format!("final sync failed: {outcome:?}")).into()),
    }
}
# Ok(())
# }
# #[cfg(not(feature = "sentinel"))]
# fn main() {}
```

Memory pressure can stall a worker, cause allocations to fail, or lead to an
OOM kill. Treat a Sentinel memory event as a reason to throttle or pause
intake. Diagnose a write failure using the actual `io::Error` carried by
`PartialWrite` or `SyncFailed`. A recoverable frame-buffer allocation failure
during scan or replay returns `OutOfMemory` and preserves the log. An OOM kill
requires ordinary crash recovery.

## Validation

Run `cargo test --all-features` and `cargo clippy --all-targets --all-features -- -D warnings`. Use a local filesystem whose file and metadata sync operations meet the durability assumptions described in the contract. Filesystem power-loss validation and Rust/Go wire compatibility remain open for 1.0. See the [release guide](docs/releasing.md).

## License

Apache-2.0 OR MIT
