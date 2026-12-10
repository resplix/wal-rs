#![cfg(all(feature = "sentinel", any(target_os = "linux", target_os = "macos")))]

use std::{
    env, io,
    process::Command,
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use wal_rs::{
    AppendOutcome, WalError, Writer,
    sentinel::{ShutdownSignal, ShutdownSignals},
};

#[test]
fn sigterm_stops_new_appends_and_allows_a_final_commit() -> Result<(), Box<dyn std::error::Error>> {
    const CHILD_WAL: &str = "WAL_RS_SHUTDOWN_TEST_DIR";

    if let Some(dir) = env::var_os(CHILD_WAL) {
        let mut writer = Writer::open(dir)?;
        writer.watch_shutdown(ShutdownSignals::install()?);
        assert!(matches!(
            writer.append(b"accepted".to_vec())?,
            AppendOutcome::WrittenNotSynced
        ));

        let pid = std::process::id().to_string();
        assert!(
            Command::new("kill")
                .args(["-s", "TERM", &pid])
                .status()?
                .success()
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        while writer.shutdown_requested().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(writer.shutdown_requested(), Some(ShutdownSignal::Terminate));
        assert!(matches!(
            writer.append(b"rejected".to_vec()),
            Err(WalError::ShutdownRequested {
                signal: ShutdownSignal::Terminate
            })
        ));
        assert_eq!(writer.next_sequence_id(), 1);
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        return Ok(());
    }

    let dir = TempDir::new()?;
    let output = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "sigterm_stops_new_appends_and_allows_a_final_commit",
            "--nocapture",
        ])
        .env(CHILD_WAL, dir.path())
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "shutdown child exited with {}\n{}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ))
        .into());
    }

    let writer = Writer::open(dir.path())?;
    let frames = writer.replay().collect::<Result<Vec<_>, _>>()?;
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].payload, b"accepted");
    Ok(())
}
