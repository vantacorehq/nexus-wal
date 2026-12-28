# NEXUS-WAL

> **Run:** `cargo run --release -- data.wal put user:42 '{"balance":100}'`
> **Benchmark:** `cargo run --release --example filesystem_bench`
> **Workload:** 1,000 records × 256-byte values, 3 warmups, 21 measured samples. Reports p50/p95 latency and throughput; every sample is reopened and recovery-verified against the exact input records and checksum.
> **Performance figures:** machine/filesystem-specific output; no unverified fixed throughput number is published.

> **Run:** `cargo run --release -- data.wal put user:42 '{"balance":100}'`
> **Benchmark:** `cargo run --release --example filesystem_bench`
> **Performance figures:** the benchmark prints p50/p95 latency and throughput for 1,000 records with 256-byte values (3 warmups, 21 measured samples). Exact results depend on the host, filesystem, and storage device; no verified numeric run artifact is currently published in this README.

<p align="center">
  <img src="docs/architecture.svg" alt="Durable write path" width="100%">
</p>
A dependency-free Rust write-ahead log with checksummed records, group commit, and deterministic recovery.

NEXUS-WAL stores length-prefixed records with CRC-32 checksums. Buffered appends can be committed behind an explicit durability barrier, and recovery reconstructs the valid log prefix after an interrupted write.

## Design

```text
append -> encode -> buffer / page-align -> sync_data
                                          |
                                      reopen
                                          v
                                  validate frames
                                     /      \
                           incomplete tail  corruption
                                |               |
                           truncate tail    return error
```

An incomplete final frame is truncated during recovery. A complete frame with an invalid checksum or invalid UTF-8 is reported as corruption and left untouched.

## Features

- Length-prefixed records with CRC-32 and UTF-8 validation.
- Group commit to amortize `Storage::sync_data` across buffered records.
- 4 KiB logical page alignment for predictable recovery boundaries.
- A `Storage` abstraction for deterministic fault injection.
- Bounds-checked decoding for arbitrary input bytes.
- Single-writer handle semantics enforced through mutable access.
- No runtime dependencies.

CRC-32 detects accidental corruption; it is not an authentication mechanism. The file backend uses buffered I/O. Logical page alignment is not an `O_DIRECT` or DMA-alignment guarantee.

## Rust API

```rust
use nexus_wal::WalEngine;

fn main() -> Result<(), std::io::Error> {
    let mut wal = WalEngine::open("data.wal")?;

    wal.append("user:42", r#"{ "balance":100 }"#)?;
    wal.append_batch(&[
        ("evt:1", "created"),
        ("evt:2", "updated"),
    ])?;

    let records = wal.recover_records()?;
    println!("recovered {} records", records.len());
    Ok(())
}
```

## Command-line interface

The binary can append and inspect a WAL directly:

```bash
cargo run --release -- data.wal put user:42 '{"balance":100}'
cargo run --release -- data.wal get user:42
cargo run --release -- data.wal list
cargo run --release -- data.wal check
cargo run --release -- data.wal truncate 100
```

`get` returns the latest record for a key. `list` emits tab-separated rows and escapes backslashes, tabs, newlines, carriage returns, and other control characters so one record always occupies one output line. `check` runs recovery and reports the validated record count and durable byte length. `truncate` keeps the first N records and rewrites the journal; back up important logs before using it.

## Group commit

```rust
wal.append_buffered("k1", "v1")?;
wal.append_buffered("k2", "v2")?;
wal.flush()?;
```

A group commit is not a multi-record transaction. If a write is torn, recovery retains complete leading records and truncates the incomplete tail. `len()` counts accepted records, including buffered records; `durable_len()` reports the byte offset covered by a successful barrier.

## Fault injection

```rust
use nexus_wal::{FaultConfig, FaultyStorage, WalEngine};

let config = FaultConfig {
    tear_after_writes: Some(5),
    bit_flip_prob: 0.01,
    drop_sync: false,
};
let storage = FaultyStorage::new(config);
let mut wal = WalEngine::with_storage(storage)?;
# Ok::<(), std::io::Error>(())
```

`FaultyStorage` maintains separate volatile and durable images. It can tear writes, alter bytes, and simulate a storage layer that reports a successful sync without advancing its durable image.

## Operational contract

- The current recovery path reads the WAL into memory; it is intended as a compact engine component, not an unbounded multi-terabyte log service.
- Use one writer process per file. Cross-process locking is not implemented.
- After a write, sync, or in-place truncation error, the handle becomes poisoned. Inspect `is_poisoned()`; reconcile the storage image with `recover_records()` before writing again.
- Recovery discards uncertain in-memory pending data and treats storage as authoritative.
- A successful barrier is only as durable as the underlying storage implementation and filesystem semantics.

Version 2.0 contains breaking API changes: `encode_record` and `append_buffered` return `io::Result`.

## Reproducible filesystem benchmark

Run the deterministic file-backed group-commit benchmark with:

```bash
cargo run --release --example filesystem_bench
```

It uses a fixed 1,000-record batch, 256-byte values, three warmups, and 21 measured samples. Each sample includes file creation/open, one group append, the durability barrier, and close. It reports p50/p95 latency and throughput together with the Rust toolchain and host CPU/kernel metadata where available.

The manually triggered **Reproducible filesystem benchmarks** workflow additionally records runner CPU topology, governor when exposed, and process affinity, then uploads the environment and raw results as a 90-day artifact. Results are specific to the recorded machine and filesystem; they are not universal throughput guarantees.

## Verification

```bash
cargo test
cargo clippy -- -D warnings
cargo fuzz run decode
cargo fuzz run roundtrip
```

Install cargo-fuzz separately before running the fuzz target.

## License

MIT. See [LICENSE](LICENSE).
