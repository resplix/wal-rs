use std::{
    io::{self, Read},
    path::Path,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread,
};

use crate::{BackupIdentity, BackupSource, Config, RelayError, RestoreSink, relay_from_source};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreChunk {
    pub offset: u64,
    pub bytes: usize,
}

enum Event {
    Resume(u64),
    Chunk(RestoreChunk, Vec<u8>),
    Checkpoint(u64),
    End(BackupIdentity),
}

struct ReaderSink<'a> {
    key: &'a [u8],
    events: SyncSender<Event>,
    replies: Receiver<Reply>,
}

enum Reply {
    Confirm,
    Verified(BackupIdentity),
}

fn disconnected() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "restore reader disconnected")
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl ReaderSink<'_> {
    fn send(&self, event: Event) -> io::Result<()> {
        self.events.send(event).map_err(|_| disconnected())
    }

    fn confirm(&self) -> io::Result<()> {
        match self.replies.recv().map_err(|_| disconnected())? {
            Reply::Confirm => Ok(()),
            Reply::Verified(_) => Err(invalid("expected a restore acknowledgement")),
        }
    }
}

impl RestoreSink for ReaderSink<'_> {
    fn job_key(&self) -> &[u8] {
        self.key
    }

    fn begin(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn resume(&mut self, durable_bytes: u64) -> io::Result<()> {
        self.send(Event::Resume(durable_bytes))?;
        self.confirm()
    }

    fn write_durable(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.send(Event::Chunk(
            RestoreChunk {
                offset,
                bytes: bytes.len(),
            },
            bytes.to_vec(),
        ))?;
        self.confirm()
    }

    fn checkpointed(&mut self, durable_bytes: u64) -> io::Result<()> {
        self.send(Event::Checkpoint(durable_bytes))
    }

    fn finish(&mut self, backup: BackupIdentity) -> io::Result<()> {
        self.send(Event::End(backup))?;
        match self.replies.recv().map_err(|_| disconnected())? {
            Reply::Verified(identity) if identity == backup => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "restored bytes differ from the source backup",
            )),
        }
    }
}

struct Chunk {
    meta: RestoreChunk,
    bytes: Vec<u8>,
    read: usize,
}

/// One in-process restore stream. Reading a chunk does not advance durable progress.
pub struct RestoreReader {
    events: Receiver<Event>,
    replies: SyncSender<Reply>,
    durable_offset: u64,
    resumed: bool,
    chunk: Option<Chunk>,
    expected: Option<BackupIdentity>,
    verified: bool,
}

impl RestoreReader {
    /// The first byte after the last checkpointed chunk.
    pub fn durable_offset(&self) -> u64 {
        self.durable_offset
    }

    /// Confirm that the job-owned destination retains all checkpointed bytes.
    /// Truncate any unacknowledged tail or prepare to overwrite it before calling this.
    pub fn confirm_resume(&mut self) -> io::Result<()> {
        if self.resumed {
            return Err(invalid("restore has already been confirmed"));
        }
        self.send(Reply::Confirm)?;
        self.resumed = true;
        Ok(())
    }

    /// Open the next chunk. Read exactly its declared length and persist it before acknowledging.
    pub fn next_chunk(&mut self) -> io::Result<Option<RestoreChunk>> {
        if !self.resumed || self.chunk.is_some() {
            return Err(invalid(
                "confirm resume or acknowledge the current chunk first",
            ));
        }
        if self.expected.is_some() {
            return Ok(None);
        }
        match self.events.recv().map_err(|_| disconnected())? {
            Event::Chunk(meta, bytes) => {
                self.chunk = Some(Chunk {
                    meta,
                    bytes,
                    read: 0,
                });
                Ok(Some(meta))
            }
            Event::End(backup) => {
                self.expected = Some(backup);
                Ok(None)
            }
            _ => Err(invalid("unexpected restore event")),
        }
    }

    /// Declare the current chunk durable and wait for the WAL checkpoint to persist.
    pub fn acknowledge(&mut self) -> io::Result<u64> {
        let Some(chunk) = &self.chunk else {
            return Err(invalid("no chunk to acknowledge"));
        };
        if chunk.read != chunk.meta.bytes {
            return Err(invalid("read the full chunk before acknowledging it"));
        }
        self.send(Reply::Confirm)?;
        match self.events.recv().map_err(|_| disconnected())? {
            Event::Checkpoint(offset) => {
                self.chunk = None;
                self.durable_offset = offset;
                Ok(offset)
            }
            _ => Err(invalid("expected a durable checkpoint")),
        }
    }

    /// The expected identity once the byte stream reaches EOF.
    pub fn expected_identity(&self) -> Option<BackupIdentity> {
        self.expected
    }

    /// Submit a fingerprint computed from the durable destination, including any resumed prefix.
    pub fn verify(&mut self, identity: BackupIdentity) -> io::Result<()> {
        if self.verified || self.expected.is_none() {
            return Err(invalid("verify once after reading the entire restore"));
        }
        self.send(Reply::Verified(identity))?;
        if self.expected != Some(identity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "restored bytes differ from the source backup",
            ));
        }
        self.verified = true;
        Ok(())
    }

    fn send(&self, reply: Reply) -> io::Result<()> {
        self.replies.send(reply).map_err(|_| disconnected())
    }
}

impl Read for RestoreReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.expected.is_some() {
            return Ok(0);
        }
        let chunk = self
            .chunk
            .as_mut()
            .ok_or_else(|| invalid("open the next chunk before reading"))?;
        if chunk.read == chunk.bytes.len() {
            return Err(invalid(
                "acknowledge the current chunk before reading again",
            ));
        }
        Read::read(&mut &chunk.bytes[chunk.read..], output).inspect(|&read| chunk.read += read)
    }
}

/// Run a pull-style restore. Returning early cancels the transfer and leaves
/// the last acknowledged checkpoint available for the same source and job key.
pub fn relay_with_reader(
    source: &impl BackupSource,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
    job_key: &[u8],
    consume: impl FnOnce(&mut RestoreReader) -> io::Result<()>,
) -> Result<BackupIdentity, RelayError> {
    let (events, receive_events) = sync_channel(0);
    let (send_replies, replies) = sync_channel(0);
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let mut sink = ReaderSink {
                key: job_key,
                events,
                replies,
            };
            relay_from_source(source, relay_dir, destination_dir, config, &mut sink)
        });
        let consumed = match receive_events.recv() {
            Ok(Event::Resume(offset)) => {
                let mut reader = RestoreReader {
                    events: receive_events,
                    replies: send_replies,
                    durable_offset: offset,
                    resumed: false,
                    chunk: None,
                    expected: None,
                    verified: false,
                };
                consume(&mut reader).and_then(|()| {
                    if reader.verified {
                        Ok(())
                    } else {
                        Err(invalid("restore callback returned before verification"))
                    }
                })
            }
            _ => Err(disconnected()),
        };
        let relayed = worker.join().map_err(|_| RelayError::WorkerPanicked)?;
        match (consumed, relayed) {
            (Err(error), Err(RelayError::Io(remote)))
                if remote.kind() == io::ErrorKind::BrokenPipe =>
            {
                Err(error.into())
            }
            (_, Err(error)) => Err(error),
            (Err(error), Ok(_)) => Err(error.into()),
            (Ok(()), Ok(identity)) => Ok(identity),
        }
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::{BackupFile, fingerprint};

    #[test]
    fn reader_cancels_and_resumes_from_acknowledged_offset() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        let relay_dir = root.path().join("relay");
        let destination_dir = root.path().join("destination");
        let payload: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
        fs::write(&source, &payload).unwrap();
        let expected = fingerprint(&payload[..]).unwrap();
        let config = Config {
            chunk_bytes: 2048,
            relay_bytes: 4096,
            destination_bytes: 4096,
            minimum_free_bytes: 0,
        };

        let mut restored = Vec::new();
        let first = relay_with_reader(
            &BackupFile(&source),
            &relay_dir,
            &destination_dir,
            config,
            b"reader-job",
            |reader| {
                assert_eq!(reader.durable_offset(), 0);
                reader.confirm_resume()?;
                let meta = reader.next_chunk()?.unwrap();
                let mut buf = vec![0u8; meta.bytes];
                reader.read_exact(&mut buf)?;
                restored.extend_from_slice(&buf);
                let next_offset = reader.acknowledge()?;
                assert_eq!(next_offset, meta.bytes as u64);
                // Read a second chunk without acknowledging, simulating an interruption.
                let unacked = reader.next_chunk()?.unwrap();
                let mut discarded = vec![0u8; unacked.bytes];
                reader.read_exact(&mut discarded)?;
                Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "simulated crash",
                ))
            },
        );
        assert!(first.is_err());

        let resumed = relay_with_reader(
            &BackupFile(&source),
            &relay_dir,
            &destination_dir,
            config,
            b"reader-job",
            |reader| {
                assert_eq!(reader.durable_offset(), 2048);
                restored.truncate(reader.durable_offset() as usize);
                reader.confirm_resume()?;
                while let Some(meta) = reader.next_chunk()? {
                    let mut buf = vec![0u8; meta.bytes];
                    reader.read_exact(&mut buf)?;
                    restored.extend_from_slice(&buf);
                    reader.acknowledge()?;
                }
                let actual = fingerprint(&restored[..])?;
                reader.verify(actual)
            },
        )
        .unwrap();

        assert_eq!(resumed, expected);
        assert_eq!(restored, payload);
    }
}
