use std::error::Error;
use std::io;

use wal_rs::{AppendOutcome, Writer};

fn main() -> Result<(), Box<dyn Error>> {
    let directory = std::env::args_os()
        .nth(1)
        .ok_or("usage: cargo run --example basic_wal -- WAL_DIRECTORY")?;
    let mut wal = Writer::open(directory)?;
    for frame in wal.replay() {
        let frame = frame?;
        println!("replayed record {}: {:?}", frame.sequence_id, frame.payload);
    }

    match wal.append(b"checkpoint".to_vec())? {
        AppendOutcome::WrittenNotSynced => {}
        outcome => return Err(io::Error::other(format!("append failed: {outcome:?}")).into()),
    }
    match wal.sync()? {
        AppendOutcome::Durable => println!("checkpoint committed"),
        outcome => return Err(io::Error::other(format!("commit failed: {outcome:?}")).into()),
    }
    Ok(())
}
