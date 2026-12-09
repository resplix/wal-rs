# wal-rs Durability Contract

## The ordering rule

Every append that the caller wants to be durable follows this exact
sequence. **The order is not negotiable.** Violating it breaks the
recovery model in docs/recovery-model.md.

    1. append frame bytes to segment file (buffered)
    2. fdatasync(segment)                  → segment data durable
    3. update manifest.durable_end in memory
    4. write 20-byte manifest              → bookmark updated
    5. fdatasync(manifest)                 → bookmark durable
    6. return AppendOutcome::Durable to caller

## Why this order

- Step 2 must come before step 4. If the manifest says "durable up to
  offset X" but the segment bytes at X are not yet durable, recovery
  will treat real data as torn tail and **truncate live data**.
- Step 5 must succeed before we ack. If the manifest fsync fails, the
  bookmark is stale (points to an earlier offset). Recovery is then
  *conservative* (truncates more than necessary) but never *wrong*
  (never claims corrupt data is durable). Stale bookmark = safe.

## The failure taxonomy

| Failure point | Outcome to caller | State on disk | Recovery sees |
|---|---|---|---|
| Step 1 (write) fails | `PartialWrite { bytes }` | torn frame at tail | TornTail at last good offset |
| Step 2 (segment fsync) fails | `SyncFailed` | segment bytes maybe durable | **unknown** — treat as stale manifest |
| Step 4 (manifest write) fails | `SyncFailed` | segment durable, bookmark stale | TornTail at old watermark (safe) |
| Step 5 (manifest fsync) fails | `SyncFailed` | same as above | same as above |

**Key insight:** every failure mode degrades to "stale bookmark," which
recovery handles conservatively. There is no failure mode that makes
recovery *over-trust* the manifest. That's the safety property.

## What `AppendOutcome` must express

    pub enum AppendOutcome {
        /// Segment + manifest both fsynced. Caller may ack.
        Durable,
        /// Bytes handed to OS, not yet fsynced. Not durable.
        WrittenNotSynced,
        /// Partial frame written. Segment is poisoned until recovery.
        PartialWrite { bytes_written: usize },
        /// fsync failed — durability UNKNOWN. Caller must escalate.
        SyncFailed { source: io::Error },
    }

`Durable` is the only variant safe to ack. `SyncFailed` means "I don't
know" — never interpret it as "the write didn't happen."

## Poisoning

After `PartialWrite` or `SyncFailed`, the writer sets `poisoned = true`.
All subsequent `append()` calls return `WalError::Poisoned`. Only a
fresh `Writer::open()` (which runs recovery) clears the poison.

Why: a partial frame sits at the tail. Appending more frames after it
would make the tail structurally corrupt, and recovery would see a
valid frame *after* a torn one — which is exactly the mid-log
corruption case the model cannot distinguish from real corruption.
Poisoning forces recovery to run before more writes.