# Backup relay

The relay moves an immutable backup into a restore area through independently bounded relay and destination spools. A background worker writes confirmed destination chunks in order while the relay receives additional chunks.

The receiver acknowledges a chunk after its destination WAL commit. The relay may then reclaim that chunk's source segment. The worker advances a separate restore checkpoint after its sink makes the chunk durable. The destination can then reclaim the corresponding segment.

A full destination spool backpressures the relay. The relay may buffer further chunks up to its own cap, then pauses reads from the source. Caps include encoded frame bytes. A best-effort free-space reserve is sampled before appends. Keep independent headroom for filesystem and WAL metadata, other processes writing to the same volume, and the restored data itself.

## Restore-file adapter

Provide dedicated spool directories and a private restore path. The adapter creates an empty file durably for a fresh restore and binds its canonical path to the spool state. Keep the file at that path across retries. The sink verifies the restored file's length and BLAKE3 digest before returning success. Activate the database only after successful verification using its own restore procedure.

```no_run
use std::path::Path;
use resplix_backup_relay::{Config, RestoreFile, relay_backup};

# fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut sink = RestoreFile::open(Path::new("/restore/job-42/base.tar"))?;
let backup = relay_backup(
    Path::new("/snapshots/frozen-backup.tar"),
    Path::new("/relay-state/job-42"),
    Path::new("/target-state/job-42"),
    Config::default(),
    &mut sink,
)?;
println!("verified {} restored bytes", backup.bytes);
# Ok(())
# }
```

The restore worker can submit the same offset again after a failed or interrupted checkpoint. A custom `RestoreSink` must support idempotent positional writes and verify the final backup identity. The archive must remain immutable, and the relay rereads its fingerprint on restart. Both spool paths must be accessible to one process, such as separate locally mounted volumes. Remote receiver protocols and database activation remain the caller's responsibility.

## Embedding a source or restore reader

Implement `BackupSource` to fingerprint an immutable stream and reopen it at a byte offset.
Use `relay_from_source` with a durable `RestoreSink`, or `relay_with_reader` to pull
from Rust. The existing `relay_backup` function adapts a regular file.

For a pull restore, prepare the job-owned destination at `durable_offset()`, then
call `confirm_resume`. For each `next_chunk`, read its declared length, persist the
bytes at its offset, and call `acknowledge`. The acknowledgement returns after the
WAL checkpoint persists. A crash before that checkpoint can replay the current
chunk. Once `next_chunk` returns `None`, fingerprint the complete durable destination
and submit it with `verify`. EOF describes the byte stream. Successful verification
describes the restored artifact. Database recovery and activation stay with the caller.
