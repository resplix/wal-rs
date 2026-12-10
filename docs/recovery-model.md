# WAL recovery and wire format

The writer discovers consecutive files named `seg-0.wal`, `seg-1.wal`, and so on. Sequence IDs start at zero and increase across segments. The active segment is the file with the highest ID. Recovery scans with a reusable, bounded payload buffer. Replay validates frames again and reads up to the manifest's durable boundary.

## Frame encoding

All integers are unsigned and little-endian. Every frame has a 20-byte header followed immediately by the payload. The hard payload limit is 67,108,864 bytes.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Format magic |
| 4 | 8 | Sequence ID |
| 12 | 4 | Payload length |
| 16 | 4 | CRC32C (Castagnoli) |

Current frame magic is numeric `0x52535032` (bytes `32 50 53 52`). The checksum is calculated over the encoded sequence ID, encoded length, and raw payload in that order. Readers also support legacy magic `0x52535058` (bytes `58 50 53 52`), whose checksum covers the payload only. New and legacy frames can occupy the same segment, and new appends always use the current magic.

Reference frame for sequence `7` and payload `wal`, in hexadecimal.

```text
32 50 53 52 07 00 00 00 00 00 00 00 03 00 00 00 53 a7 87 45 77 61 6c
```

## Manifest encoding

The manifest is a 20-byte file named `MANIFEST`. Its layout remains compatible with existing logs.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Magic `0x52534D4E` |
| 4 | 4 | Version `1` |
| 8 | 8 | Exclusive durable byte offset across the log |
| 16 | 4 | CRC32C over the first 16 bytes |

Publication stages a complete manifest in the same directory and replaces the previous manifest after syncing the staging file. Recovery ignores temporary files. An absent manifest with existing segments, an invalid manifest, or a missing segment referenced by the watermark fails closed.

## Recovery decisions

| On-disk condition | Result |
| --- | --- |
| Valid sequence through a complete EOF, with the watermark on a frame boundary | Resume appending at EOF. |
| EOF below the durable watermark, even on a frame boundary | Refuse recovery. |
| A watermark that falls inside a frame | Refuse recovery. |
| A sequence discontinuity or directory numbering gap | Refuse recovery. |
| A malformed or incomplete frame in a sealed segment or below the watermark | Refuse recovery. |
| A malformed or incomplete frame in the active segment at or above the watermark | Truncate at the last valid frame boundary and sync the truncation. |
| A complete, valid frame beyond the watermark | Retain it as pending. It enters durable replay only after another successful sync. |

The CRC detects accidental damage. Replay cannot provide cryptographic tamper detection or compensation for a storage device that acknowledges an unsuccessful sync.
