# wal-rs Recovery Model

**Status:** Design contract. Code must conform to this document.

## The central problem

A WAL is a sequence of frames appended to disk. On recovery, we scan
frames from offset 0 and validate each one via CRC32C. Eventually we
hit one of three outcomes:

1. **Clean** — every frame validates, we reach EOF exactly on a frame
   boundary.
2. **Torn tail** — we hit an incomplete frame or CRC mismatch at the
   *end* of the log. This is the expected outcome after a crash.
3. **Mid-log corruption** — we hit a CRC mismatch *before* the end,
   with valid-looking data after it. This is NOT expected. It means
   data that was written and (presumably) durable has been corrupted
   after the fact.

The naive scanner cannot distinguish **torn tail** from **mid-log
corruption** by looking at the frames alone. Both present as:

    valid, valid, CORRUPT, ...

The difference is what comes *after* the corruption and what the
writer's durable watermark says about where the corruption lies.

## The rule

> **A CRC mismatch is not an instruction. It is a question.
> The answer depends on context the scanner alone does not have.**

The context is the **durable watermark**: the highest offset that the
writer confirmed via `fdatasync` before the crash. This is stored in a
**manifest** file, fsynced *after* the segment data.

Given a corruption at offset `X` and a durable watermark `D`:

| Condition | Verdict | Action |
|---|---|---|
| `X < D` | **Mid-log corruption** | Fail closed. Refuse to recover. |
| `X >= D` | **Torn tail** | Truncate at last valid frame boundary. Resume. |
| No corruption, EOF on boundary | **Clean** | Resume append at EOF. |

The `X < D` case means: "the writer told us this region was durable,
and now it is corrupt." That is data loss. It must not be silently
papered over.

## Why we cannot resynchronize mid-stream

Frame boundaries depend on `payload_len`, which lives in the header.
If the header is corrupt, we cannot know where the next frame begins.
We cannot skip ahead and resume parsing. **WAL scanning is strictly
sequential.** This is why mid-log corruption is unrecoverable without
out-of-band evidence (the manifest) or a segment footer.

## The manifest

A small file, `MANIFEST`, colocated with segments. Contains:

    magic:    4 bytes   "RSMN"
    version:  4 bytes   u32 LE
    durable:  8 bytes   u64 LE  (highest durable offset across all segments)
    crc:      4 bytes   u32 LE  (CRC32C over the preceding 16 bytes)

Total: 20 bytes, fixed size, overwritten in place on every sync.

### Why "highest durable offset across all segments"?

Because segments are ordered. If segment 3 is at offset 1000 and
durable, then segments 1 and 2 are durable up to their full length.
The manifest only needs to track the *frontier* of durability.

The offset is **global**, not per-segment: it is
`sum(encoded_len of all durable frames)`. Recovery maps global offsets
to (segment_id, local_offset) by walking segments in order.

### Why fsync the manifest *after* the segment?

Order of operations on every append + sync:

1. Append frame bytes to segment file (buffered)
2. `fdatasync(segment)`
3. Update manifest in memory (durable = new offset)
4. Write manifest (overwrite 20 bytes)
5. `fdatasync(manifest)`

If the process dies between 2 and 5, the manifest is stale (points
to an earlier durable offset). On recovery, the scanner treats the
stale manifest as a *lower bound* — corruption above it is still
treated as torn tail, safe to truncate. This is the conservative
behavior: we may truncate a frame that was actually durable, but we
never *fail to detect* corruption of a frame the manifest says was
durable. Losing a frame that was just-written-but-not-yet-watermarked
is acceptable; missing a mid-log corruption is not.

### Manifest write atomicity

Writing 20 bytes in place is not atomic across power loss on all
filesystems. Strategies:

- **Small enough to fit in a sector**: 20 bytes fits in the 512-byte
  minimum sector, so a single-sector write is atomic on most hardware.
  Good enough for v0.1.
- **Alternative**: write manifest to `MANIFEST.tmp`, fsync, rename to
  `MANIFEST`, fsync directory. Slower but provably atomic. Defer to
  v0.2 if measurement shows the sector assumption is unsafe on target
  hardware.

For v0.1: single 20-byte write, fsync, trust sector atomicity, document
the assumption.

## Sequence ID continuity

Every frame carries a `sequence_id: u64`. The scanner tracks the
expected next sequence (previous + 1). A frame with an unexpected
sequence is treated as **mid-log corruption** regardless of the
manifest, because sequence gaps indicate a writer bug or external
tampering that the manifest cannot vouch for.

Exception: the first frame of a segment may legitimately continue the
sequence from the previous segment. The scanner initializes `expected`
from the last frame of the previous segment when moving between segments.

## Failure modes the recovery model does NOT cover

- **Hardware lies about fsync.** If the device returns Ok from
  `fdatasync` but did not actually persist, all bets are off. Mitigation
  is outside `wal-rs` (filesystem choice, device firmware, etc.).
- **Bit rot after fsync, before the next fsync.** If the segment file
  is corrupted between two syncs, and the manifest already recorded the
  earlier offset as durable, we detect mid-log corruption on the next
  open. That is correct behavior — but it means the durability we
  promised was violated by the storage layer, not by `wal-rs`.
- **Adversarial tampering.** CRC32C is not cryptographic. Use BLAKE3
  in `fault-harness` for end-to-end content verification if you need
  tamper detection.

## Test cases the model requires

1. **Clean recovery** — write N frames, sync, close, reopen, scan →
   Clean, resume at EOF.
2. **Torn tail (header)** — write N frames, truncate file mid-header of
   frame N+1, reopen → TornTail at offset of frame N+1's start,
   truncate, resume.
3. **Torn tail (payload)** — write N frames, truncate file mid-payload,
   reopen → TornTail at offset of frame N's start (last *complete*
   frame's end), truncate.
4. **Mid-log corruption** — write N frames, sync, close, corrupt one
   byte in frame N/2, reopen with manifest pointing past the corruption
   → MidLogCorruption, refuse to recover.
5. **Stale manifest** — write N frames, do NOT fsync, corrupt file
   beyond manifest's durable offset → TornTail (manifest is conservative),
   truncate, resume.
6. **Sequence gap** — write frames with a sequence gap, reopen →
   MidLogCorruption regardless of manifest.
7. **Manifest corrupt** — corrupt the manifest's CRC → fail closed,
   require operator intervention (cannot establish durable watermark).
8. **Garbage tail** — append random bytes after a clean segment, reopen
   → TornTail (garbage is beyond durable offset), truncate, resume.

## References

- ARIES (Mohan et al., 1992) — log sequence numbers, repeating history
- Specifying and Checking File System Crash-Consistency Models
  (Bornholt et al., ASPLOS 2016) — what fsync actually guarantees
- CrashMonkey (Martinez & Chidambaram, HotStorage 2017) — systematic
  crash-state testing