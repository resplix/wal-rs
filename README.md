
# wal-rs

**A segmented binary Write-Ahead Log for Rust infrastructure and high-throughput streaming systems.**

`wal-rs` is designed to provide durable append-only logging, deterministic record framing, and crash recovery for data-plane infrastructure.

It targets streaming workers, CDC pipelines, replication engines, and data movement systems requiring reliable progress tracking and resumability.

## Motivation

Streaming infrastructure must handle interruptions without losing track of successfully persisted work.

A worker may experience:

- Unexpected process termination.
- Partial writes.
- Storage synchronization failures.
- Network disconnections.
- Interrupted data transfers.
- Restart and recovery cycles.

A Write-Ahead Log provides a durable record of progress that can be replayed during recovery.

## Planned capabilities

### Binary record framing
- Fixed-width binary headers.
- Little-endian encoding.
- Sequence identifiers.
- Payload length validation.
- CRC32C checksums using the Castagnoli polynomial.
- Configurable maximum record size.

### Storage engine
- Append-only log files.
- Segmented storage.
- Buffered writes.
- Group commit.
- Explicit durability synchronization.
- Segment rotation.

### Crash recovery
- Sequential WAL scanning.
- Header validation.
- Payload length validation.
- CRC32C verification.
- Torn-tail detection.
- Recovery to the last valid record boundary.
- Tail truncation using `File::set_len()`.

### Integration
- `sentinel-io` degradation events.
- Streaming worker checkpointing.
- CDC offset tracking.
- Recovery and replay APIs.

## Binary frame format

Initial proposed 20-byte header:

| Field | Size |
|---|---:|
| Magic | 4 bytes |
| Sequence ID | 8 bytes |
| Payload length | 4 bytes |
| CRC32C | 4 bytes |

Payload follows the header.

All multi-byte fields use little-endian encoding.

CRC32C covers:

`sequence_id || payload_length || payload`

Magic identifier:

`0x52535058` (RSPX).

The frame specification will be versioned and validated through cross-language compatibility tests.

## Recovery model

```text
WAL Segment
    |
    v
Read Frame Header
    |
    v
Validate Magic and Length
    |
    v
Read Payload
    |
    v
Verify CRC32C
    |
    +---- Valid ----> Continue Scanning
    |
    +---- Invalid --> Stop at Last Valid Offset
                           |
                           v
                     Truncate Tail
                           |
                           v
                     Resume Recovery
```

CRC32C detects accidental corruption; it is not a cryptographic integrity mechanism. End-to-end integrity verification can use BLAKE3 separately.

## Design principles

- Sequential append-oriented storage.
- Explicit durability semantics.
- Bounded recovery allocations.
- Deterministic record framing.
- Crash consistency.
- Minimal dependencies.
- Testable failure boundaries.

## Intended consumers

- PostgreSQL CDC workers.
- MongoDB streaming workers.
- Data movement engines.
- Replication pipelines.
- Storage infrastructure.
- Distributed data-plane workers.

## Development status

Early development. Durability guarantees, group commit behavior, segment recovery, and crash consistency require systematic testing.

## License

Apache-2.0 OR MIT
