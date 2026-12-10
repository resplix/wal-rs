# WAL durability contract

The writer serializes appends under an exclusive directory lock. The lock remains held until the writer is dropped. Callers should access the WAL directory through the writer when modifying the log.

## Commit order

1. Append record bytes in sequence order.
2. Before rotating, sync the segment being sealed and publish the successor's directory entry.
3. On `sync()`, sync the active segment. All prior segments have already crossed the data barrier.
4. Write and sync a temporary manifest. Publish it in the WAL directory and durably commit the namespace update.
5. Update the in-memory watermark and return `AppendOutcome::Durable`.

The watermark is an exclusive byte offset across all segments. An append can make earlier data persistent during rotation while its whole batch still awaits acknowledgement. A process can die after publishing the manifest but before returning to the caller. On restart that batch can be replayable even if the caller never received the acknowledgement.

| Outcome | Meaning for the caller |
| --- | --- |
| `WrittenNotSynced` | The frame was written. Call `sync()` to confirm the pending prefix. |
| `Durable` | The confirmed prefix includes all records currently appended. |
| `PartialWrite` | The write stopped before the frame was complete. The outcome carries the original I/O error and the number of bytes written. The writer is poisoned. |
| `SyncFailed` | The operation reached an I/O failure and its on-disk outcome is uncertain. The writer is poisoned. |

After a write or sync failure, the in-memory watermark remains the last confirmed prefix. Close and reopen to recover before writing again. A successful reopen can find a later watermark if publication completed before the error. The API does not sync automatically when dropped.

## Filesystem barriers

On Unix the implementation syncs the staging file, publishes its name in the same directory, and syncs the directory. On Windows it syncs the staging file and uses same-volume `MoveFileExW` with `MOVEFILE_WRITE_THROUGH`. Installations require a filesystem with working file locks and durability barriers. Cross-compilation and ordinary process tests cannot establish power-loss guarantees on a particular filesystem, disk controller, or network volume.

A WAL acknowledgement covers the local log. An application's source acknowledgement, target commit, and checkpoint must be coupled by its own recovery and idempotency protocol.

- [Linux fsync and directory persistence](https://man7.org/linux/man-pages/man2/fsync.2.html)
- [Win32 MoveFileExW](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexw)
