//! NEXUS-WAL command-line interface for appending and inspecting a durable log.
//!
//! Commands:
//!   nexus-wal <path> put <key> <value>
//!   nexus-wal <path> get <key>
//!   nexus-wal <path> list
//!   nexus-wal <path> check
//!   nexus-wal <path> truncate <record-count>

use nexus_wal::WalEngine;
use std::env;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, message)) => {
            eprintln!("nexus-wal: {message}");
            ExitCode::from(code)
        }
    }
}

fn run() -> Result<(), (u8, String)> {
    let mut args = env::args_os().skip(1);
    let path = args.next().map(PathBuf::from).ok_or_else(|| (2, usage()))?;
    let command = args
        .next()
        .and_then(|value| value.into_string().ok())
        .ok_or_else(|| (2, usage()))?;
    let rest = args
        .map(|value| {
            value
                .into_string()
                .map_err(|_| (2, "arguments must be valid UTF-8".into()))
        })
        .collect::<Result<Vec<_>, _>>()?;

    if !matches!(
        command.as_str(),
        "put" | "put-batch" | "get" | "list" | "check" | "truncate"
    ) {
        return Err((2, usage()));
    }
    if command == "put-batch" && (rest.is_empty() || rest.len() % 2 != 0) {
        return Err((2, usage()));
    }
    if !matches!(command.as_str(), "put" | "put-batch") && !path.is_file() {
        return Err((1, format!("WAL does not exist: {}", path.display())));
    }
    let mut wal = WalEngine::open(&path).map_err(fail)?;
    match command.as_str() {
        "put" if rest.len() == 2 => {
            wal.append(&rest[0], &rest[1]).map_err(fail)?;
            println!("appended records={}", wal.len());
        }
        "put-batch" => {
            let entries: Vec<(&str, &str)> = rest
                .chunks_exact(2)
                .map(|pair| (pair[0].as_str(), pair[1].as_str()))
                .collect();
            wal.append_batch(&entries).map_err(fail)?;
            println!(
                "appended batch={} records={} durable_bytes={}",
                entries.len(),
                wal.len(),
                wal.durable_len()
            );
        }
        "get" if rest.len() == 1 => {
            let records = wal.recover_records().map_err(fail)?;
            match records.iter().rev().find(|record| record.key == rest[0]) {
                Some(record) => println!("{}", record.value),
                None => return Err((1, format!("key not found: {}", rest[0]))),
            }
        }
        "list" if rest.is_empty() => {
            for (index, record) in wal.recover_records().map_err(fail)?.iter().enumerate() {
                println!(
                    "{}\t{}\t{}",
                    index + 1,
                    escape_tsv_field(&record.key),
                    escape_tsv_field(&record.value)
                );
            }
        }
        "check" if rest.is_empty() => {
            let records = wal.recover_records().map_err(fail)?;
            println!(
                "valid records={} durable_bytes={}",
                records.len(),
                wal.durable_len()
            );
        }
        "truncate" if rest.len() == 1 => {
            let count = rest[0]
                .parse::<u64>()
                .map_err(|_| (2, "record count must be a non-negative integer".into()))?;
            wal.truncate_to(count).map_err(fail)?;
            println!("retained records={}", wal.len());
        }
        _ => return Err((2, usage())),
    }
    Ok(())
}

/// Escape control characters so each list record remains one TSV row.
fn escape_tsv_field(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\t' => escaped.push_str("\\t"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            character if character.is_control() => {
                write!(&mut escaped, "\\u{{{:x}}}", character as u32)
                    .expect("writing to String cannot fail");
            }
            character => escaped.push(character),
        }
    }
    escaped
}

fn fail(error: impl std::fmt::Display) -> (u8, String) {
    (1, error.to_string())
}

fn usage() -> String {
    "usage: nexus-wal <path> <put KEY VALUE|put-batch KEY VALUE [KEY VALUE ...]|get KEY|list|check|truncate COUNT>".into()
}
