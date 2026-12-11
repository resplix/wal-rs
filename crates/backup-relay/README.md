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
