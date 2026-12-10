use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "nexus-wal-cli-{}-{}.wal",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

fn run(path: &PathBuf, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nexus-wal"))
        .arg(path)
        .args(args)
        .output()
        .expect("run nexus-wal")
}

#[test]
fn cli_appends_reads_lists_and_truncates_durable_records() {
    let path = path();
    let first = run(&path, &["put", "account:1", "balance:100"]);
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let second = run(&path, &["put", "account:2", "balance:250"]);
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );

    let get = run(&path, &["get", "account:2"]);
    assert_eq!(String::from_utf8_lossy(&get.stdout).trim(), "balance:250");

    let list = run(&path, &["list"]);
    let listing = String::from_utf8_lossy(&list.stdout);
    assert!(listing.contains("account:1"));
    assert!(listing.contains("account:2"));

    let check = run(&path, &["check"]);
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    assert!(String::from_utf8_lossy(&check.stdout).contains("valid records=2"));

    let truncate = run(&path, &["truncate", "1"]);
    assert!(
        truncate.status.success(),
        "{}",
        String::from_utf8_lossy(&truncate.stderr)
    );
    let after = run(&path, &["list"]);
    let listing = String::from_utf8_lossy(&after.stdout);
    assert!(listing.contains("account:1"));
    assert!(!listing.contains("account:2"));

    let _ = std::fs::remove_file(path);
}

#[test]
fn cli_reports_missing_keys_and_invalid_record_counts() {
    let path = path();
    let missing = run(&path, &["get", "absent"]);
    assert_eq!(missing.status.code(), Some(1));

    let seeded = run(&path, &["put", "seed", "value"]);
    assert!(seeded.status.success());

    let invalid = run(&path, &["truncate", "-1"]);
    assert_eq!(invalid.status.code(), Some(2));

    let _ = std::fs::remove_file(path);
}

#[test]
fn list_escapes_control_characters_without_splitting_records() {
    let path = path();
    let key = "account\t2\n";
    let value = "line1\nline2\tend\\tail\u{0001}";
    let put = run(&path, &["put", key, value]);
    assert!(
        put.status.success(),
        "{}",
        String::from_utf8_lossy(&put.stderr)
    );

    let list = run(&path, &["list"]);
    assert!(list.status.success());
    assert_eq!(
        String::from_utf8_lossy(&list.stdout),
        "1\taccount\\t2\\n\tline1\\nline2\\tend\\\\tail\\u{1}\n"
    );

    let get = run(&path, &["get", key]);
    assert_eq!(String::from_utf8_lossy(&get.stdout), format!("{value}\n"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn read_only_commands_do_not_create_missing_logs() {
    let path = path();
    let missing = run(&path, &["list"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(!path.exists());
}
