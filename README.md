<p align="center">
  <img src="banner.svg" alt="banner" width="100%">
</p>

# NEXUS-WAL

**ZERO-DEPENDENCY WRITE-AHEAD LOG ENGINE.**

A pure-Rust append-only log engine with checksummed records, explicit durability barriers, page-aligned writes, and deterministic fault injection.

## What is NEXUS-WAL?

Every robust database, distributed system and message broker relies on a Write-Ahead Log (WAL) to guarantee data durability. Before data is applied to the main storage engine it is appended to a WAL. If the system crashes the WAL is replayed to restore a consistent state.

NEXUS-WAL is a small pure-Rust append-only log with:

* length-prefixed records + CRC32
* recovery that truncates incomplete tails and rejects complete corrupt records
* **group commit** (many records → one `sync_data`)
* **4 KiB logical page alignment** for predictable recovery boundaries (the file backend uses buffered I/O, not `O_DIRECT` or hardware DMA alignment)
* abstract `Storage` trait + deterministic **fault injection**

## Guarantees

| Property              | Guarantee                                                                 |
|-----------------------|---------------------------------------------------------------------------|
| Durability            | Successful `append` / `flush` calls `Storage::sync_data`; actual persistence depends on the storage implementation and filesystem |
| Recovery              | Incomplete tail is truncated; complete CRC or UTF-8 corruption returns InvalidData and is preserved |
| Panic-freedom         | `decode_records` never panics on arbitrary bytes                         |
| Writer model          | Mutating methods require `&mut self`, so a handle has one active writer at a time |
| Failed storage I/O      | The handle becomes poisoned; writes are rejected until `recover_records` reconciles storage |
| Dependencies          | Zero runtime crates                                                      |
| Append cost           | O(1) amortized buffering; `flush` writes and syncs the pending page-aligned group |

## Version 2.0 migration

Version 2.0 is a breaking API release: `encode_record` and `append_buffered` now return `io::Result`, so callers must handle encoding and allocation failures. Recovery rejects invalid UTF-8 instead of silently replacing bytes, flushes pending records before scanning, and restores page alignment before accepting new appends.

## Quick start

```rust
use nexus_wal::WalEngine;

let mut wal = WalEngine::open("data.wal")?; // recovers and truncates an incomplete tail first
wal.append("user:42", r#"{"balance":100}"#)?;
wal.append_batch(&[
    ("evt:1", "created"),
    ("evt:2", "updated"),
])?;

let records = wal.recover_records()?;
```

## Fault injection (deterministic crash testing)

```rust
use nexus_wal::{WalEngine, FaultyStorage, FaultConfig};

let cfg = FaultConfig {
    tear_after_writes: Some(5),   // tear the 6th write mid-frame
    bit_flip_prob: 0.01,          // occasional bit-flips
    drop_sync: false,             // true simulates a lost durability barrier
};
let storage = FaultyStorage::new(cfg);
let mut wal = WalEngine::with_storage(storage)?;

// … write some records …
// FaultyStorage keeps volatile and durable images separately. After a
// simulated crash, only data covered by sync_data() remains. An incomplete final frame is
// truncated during WalEngine::with_storage() recovery.
```

## Group commit & page alignment

```rust
// Buffer many records, then one fsync for the whole group.
wal.append_buffered("k1", "v1")?;
wal.append_buffered("k2", "v2")?;
wal.flush()?;   // pads to 4 KiB boundary + single sync_data
```

Group commit amortizes the durability barrier; it is **not** a multi-record
transaction. If a write is torn, recovery preserves complete records at the
front of the batch and truncates the incomplete tail.

`len()` counts accepted records, including those still in the pending buffer;
`durable_len()` reports the page-aligned byte offset covered by a successful
durability barrier.

## Fuzzing the decoder

```bash
cargo install cargo-fuzz
cargo fuzz run decode
```

The fuzzer feeds arbitrary bytes into `decode_records`. The decoder checks bounds, checksums, and UTF-8 before returning records; malformed tails are reported with a stop reason.

On open, the engine scans the existing file and truncates only an incomplete final record. A complete record with a checksum mismatch or invalid UTF-8 returns InvalidData and is left untouched for diagnosis or repair. The next write offset is restored to a 4 KiB boundary before accepting new appends. The current recovery path reads the WAL into memory, so this implementation is intended as a compact engine component rather than an unbounded multi-terabyte log service.
After a write, sync, or in-place truncation error, the handle enters a poisoned state. `is_poisoned()` exposes it; call `recover_records()` before attempting another write. Recovery treats the storage image as authoritative, discards any uncertain in-memory pending buffer, truncates only an incomplete final frame, rejects complete corruption without modifying it, and retries the durability barrier. Use one writer process per WAL file: the file backend does not provide cross-process locking.
The recovery reader handles short reads rather than assuming one read fills the
entire WAL buffer.

`FaultyStorage` is a deterministic test double. `drop_sync` deliberately violates the storage durability
contract: `sync_data` reports success without advancing its durable image.
Calling `simulate_crash` then discards those volatile writes. This is a fault
model for testing how a storage layer that lies about persistence can break
application-level durability; it is not normal `FileStorage` behavior.

CRC32 detects accidental corruption; it is not an authentication mechanism and does not protect against an attacker who can rewrite records and checksums. `FileStorage` relies on the platform filesystem's `sync_data` semantics. On Unix, creating a new WAL also syncs its parent directory so the directory entry is covered by a durability barrier; the standard library does not expose a portable equivalent on every non-Unix platform.

## Build & test

```bash
cargo test
cargo clippy -- -D warnings
```

## License

MIT
