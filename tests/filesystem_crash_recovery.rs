use nexus_wal::WalEngine;
use std::fs::{self, OpenOptions};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn unique_wal_path(label: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-wal-{label}-{}-{nonce}.wal",
        std::process::id()
    ))
}

#[test]
#[ignore]
fn child_process_writer() {
    let Ok(path) = std::env::var("NEXUS_WAL_CHILD_PATH") else {
        return;
    };

    let mut wal = WalEngine::open(path).expect("open child WAL");
    wal.append("durable", "committed-before-exit")
        .expect("commit durable record");
    wal.append_buffered("volatile", "must-not-survive-process-exit")
        .expect("buffer volatile record");

    // Exit without unwinding or running destructors. Only the explicit WAL
    // durability barrier may make a record recoverable by the parent process.
    std::process::exit(0);
}

#[test]
fn process_exit_recovers_only_records_covered_by_a_durability_barrier() {
    let path = unique_wal_path("process-exit");
    let executable = std::env::current_exe().expect("current test executable");
    let status = Command::new(executable)
        .arg("--exact")
        .arg("child_process_writer")
        .arg("--ignored")
        .arg("--nocapture")
        .env("NEXUS_WAL_CHILD_PATH", &path)
        .status()
        .expect("spawn crash-writer child");

    assert!(status.success(), "child process failed: {status:?}");

    let mut reopened = WalEngine::open(&path).expect("reopen WAL after child exit");
    let records = reopened.recover_records().expect("recover child WAL");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, "durable");
    assert_eq!(records[0].value, "committed-before-exit");
    drop(reopened);
    fs::remove_file(path).expect("remove temporary WAL");
}

#[test]
fn real_file_backend_truncates_a_torn_tail_and_keeps_the_committed_prefix() {
    let path = unique_wal_path("torn-tail");
    let first_len;
    {
        let mut wal = WalEngine::open(&path).expect("create file-backed WAL");
        wal.append("committed", "must-survive")
            .expect("commit first record");
        first_len = fs::metadata(&path).expect("stat first commit").len();
        assert!(first_len > 0);

        wal.append("interrupted", &"x".repeat(512))
            .expect("write second record");
    }

    // Model a torn final record on the actual filesystem: retain the complete
    // first page and only a prefix of the second record's frame.
    let torn_len = first_len + 20;
    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open WAL for controlled tail truncation");
    file.set_len(torn_len)
        .expect("truncate inside second frame");
    drop(file);

    let mut reopened = WalEngine::open(&path).expect("recover real file backend");
    let records = reopened.recover_records().expect("read recovered prefix");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, "committed");
    assert_eq!(records[0].value, "must-survive");
    assert_eq!(
        fs::metadata(&path).expect("stat repaired WAL").len(),
        first_len,
        "recovery must truncate the incomplete second frame"
    );

    drop(reopened);
    fs::remove_file(path).expect("remove temporary WAL");
}
