//! Small persistence/recovery walkthrough for the NEXUS-WAL library.
//!
//! Run with an optional log path:
//!   cargo run --release -- [path/to/store.wal]
//!
//! The demo seeds a new log once, closes it, and reopens it to verify recovery.
//! Existing logs are read without appending duplicate sample records.

use std::io;
use std::path::PathBuf;

use nexus_wal::WalEngine;

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("nexus_data.wal"));

    println!("[NEXUS-WAL] Opening {}", path.display());
    let mut wal = WalEngine::open(&path)?;

    if wal.is_empty() {
        wal.append_batch(&[
            ("user:1001", "balance: 5000"),
            ("user:1002", "balance: 1200"),
            ("config:network", "mainnet"),
        ])?;
        println!("[NEXUS-WAL] Seed records appended and synced.");
    } else {
        println!(
            "[NEXUS-WAL] Existing log contains {} records; leaving it unchanged.",
            wal.len()
        );
    }

    // Drop the first handle before reopening: this demonstrates a real
    // close/reopen recovery path without pretending to simulate power loss.
    drop(wal);

    let mut reopened = WalEngine::open(&path)?;
    let recovered = reopened.recover_records()?;
    println!("[NEXUS-WAL] Recovered {} records:", recovered.len());
    for record in &recovered {
        println!("  [{}] = {}", record.key, record.value);
    }

    Ok(())
}
