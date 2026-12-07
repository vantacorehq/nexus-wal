<p align="center">
  <img src="banner.svg" alt="NEXUS-WAL — durable append-only log engine" width="100%">
</p>

# NEXUS-WAL

**A zero-dependency Rust write-ahead log with explicit durability barriers and deterministic recovery tests.**

NEXUS-WAL stores length-prefixed records with CRC-32 checksums, groups buffered appends behind a durability barrier, and recovers a valid log prefix after an interrupted write.

## Record lifecycle

```text
append ──► encode ──► buffer / page-align ──► sync_data
   │                                         │
   └─────────────────────────────────────────┘
                       │
                 crash / reopen
                       ▼
              scan and validate frames
                       │
          ┌────────────┴────────────┐
          ▼                         ▼
   incomplete final tail     complete corruption
      truncate tail             return error
          │                         │
          ▼                         ▼
   replay valid prefix         preserve bytes
```

## Core properties

- Length-prefixed records with CRC-32 and UTF-8 validation.
- Recovery truncates an incomplete final record; a complete record with invalid checksum or UTF-8 returns `InvalidData` and remains untouched.
- Group commit amortizes `Storage::sync_data` across buffered records.
- 4 KiB logical page alignment defines predictable recovery boundaries. The file backend uses buffered I/O; this is not `O_DIRECT` or a DMA-alignment guarantee.
- A `Storage` abstraction supports deterministic fault injection.
- Decoder bounds checks prevent panics on arbitrary input bytes.
- Mutating operations require `&mut self`; a handle has one active writer.
- Zero runtime dependencies.

A successful storage barrier is only as durable as the underlying storage implementation and filesystem semantics. CRC-32 detects accidental corruption; it is not an authentication mechanism.

## Quick start

```rust
use nexus_wal::WalEngine;

let mut wal = WalEngine::open("data.wal")?;
wal.append("user:42", r#"{"balance":100}"#)?;
wal.append_batch(&[
    ("evt:1", "created"),
    ("evt:2", "updated"),
])?;

let records = wal.recover_records()?;
# Ok::<(), std::io::Error>(())
```

## Group commit

```rust
wal.append_buffered("k1", "v1")?;
wal.append_buffered("k2", "v2")?;
wal.flush()?; // one sync_data barrier for the pending group
```

Group commit is not a multi-record transaction. If a write is torn, recovery retains complete records at the front and truncates the incomplete tail. `len()` counts accepted records, including buffered records; `durable_len()` reports the byte offset covered by a successful barrier.

## Deterministic fault model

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

`FaultyStorage` keeps volatile and durable images separately. It can tear writes, alter bytes, or simulate a storage layer that reports a successful sync without advancing its durable image. That last behavior deliberately violates the storage contract and exists to test the consequences of a lying durability barrier.

## Recovery and operational constraints

- On open, recovery scans the existing log and truncates only an incomplete final frame.
- After a write, sync, or in-place truncation error, the handle becomes poisoned. Use `is_poisoned()` to inspect it and `recover_records()` to reconcile the storage image before writing again.
- Recovery discards uncertain in-memory pending data, treats storage as authoritative, and retries the durability barrier.
- The current recovery path reads the WAL into memory. This is a compact engine component, not an unbounded multi-terabyte log service.
- Use one writer process per file. The file backend does not implement cross-process locking.
- On Unix, new WAL files use owner-only `0600` permissions and their parent directory is synced before the file is exposed. A portable directory-sync equivalent is not exposed by the standard library on every platform.

Version 2.0 is a breaking API release: `encode_record` and `append_buffered` return `io::Result`; callers must handle encoding and allocation failures.

## Validation

```bash
cargo test
cargo clippy -- -D warnings
cargo install cargo-fuzz
cargo fuzz run decode
```

## License

MIT. See [LICENSE](LICENSE).
