//! # nexus-wal
//!
//! Zero-dependency, page-aligned Write-Ahead Log (WAL) prototype in pure Rust.

use std::fs::{File, OpenOptions};
#[cfg(not(any(unix, windows)))]
use std::io::Read;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut index = 0usize;
    while index < table.len() {
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
};

/// IEEE CRC-32, using a compile-time lookup table to avoid eight bit-steps
/// per input byte on the WAL hot path.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        let index = ((crc ^ u32::from(byte)) & 0xff) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[index];
    }
    !crc
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    End,
    Truncated,
    CrcMismatch,
    InvalidUtf8,
    AllocationFailed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeResult {
    pub records: Vec<Record>,
    pub stop: StopReason,
    pub stop_offset: usize,
}

pub fn encode_record(key: &str, value: &str) -> io::Result<Vec<u8>> {
    let mut encoded = Vec::new();
    encode_record_into(&mut encoded, key, value)?;
    Ok(encoded)
}

/// Append a complete record without allocating an intermediate Vec.
/// Capacity is reserved before mutating output, so allocation failure leaves
/// the caller's existing byte stream unchanged.
fn encode_record_into(output: &mut Vec<u8>, key: &str, value: &str) -> io::Result<()> {
    let key_bytes = key.as_bytes();
    let value_bytes = value.as_bytes();
    let key_len = u32::try_from(key_bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "key exceeds u32 length"))?;
    let value_len = u32::try_from(value_bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "value exceeds u32 length"))?;
    let record_len = 12usize
        .checked_add(key_bytes.len())
        .and_then(|n| n.checked_add(value_bytes.len()))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "record length overflow"))?;
    output
        .try_reserve(record_len)
        .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;

    let start = output.len();
    output.extend_from_slice(&key_len.to_le_bytes());
    output.extend_from_slice(&value_len.to_le_bytes());
    output.extend_from_slice(key_bytes);
    output.extend_from_slice(value_bytes);
    let checksum = crc32(&output[start..]);
    output.extend_from_slice(&checksum.to_le_bytes());
    Ok(())
}

fn read_u32(buf: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    let bytes = buf.get(offset..end)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn zero_padding_end(buffer: &[u8], offset: usize) -> Option<usize> {
    // Padding is only valid after at least one complete record. Treating a
    // zero-filled first page as padding would silently accept a damaged WAL
    // header/first record as an empty log.
    if offset == 0 || offset % PAGE_SIZE == 0 {
        return None;
    }
    let page_end = (offset / PAGE_SIZE)
        .checked_add(1)?
        .checked_mul(PAGE_SIZE)?;
    let end = page_end.min(buffer.len());
    buffer[offset..end]
        .iter()
        .all(|&byte| byte == 0)
        .then_some(end)
}

pub fn decode_records(buffer: &[u8]) -> DecodeResult {
    let mut records = Vec::new();
    let mut offset = 0usize;
    while offset < buffer.len() {
        if buffer.len().saturating_sub(offset) < 12 {
            // Inspect only this page's remainder: a short zero-padding tail
            // may precede another valid record on the next page.
            if let Some(end) = zero_padding_end(buffer, offset) {
                if end == buffer.len() {
                    return DecodeResult {
                        records,
                        stop: StopReason::End,
                        stop_offset: offset,
                    };
                }
                offset = end;
                continue;
            }
            return DecodeResult {
                records,
                stop: StopReason::Truncated,
                stop_offset: offset,
            };
        }
        let key_len = match read_u32(buffer, offset) {
            Some(n) => n as usize,
            None => {
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        let val_len = match read_u32(buffer, offset + 4) {
            Some(n) => n as usize,
            None => {
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        let payload_size = match 8usize
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
        {
            Some(n) => n,
            None => {
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        let record_size = match payload_size.checked_add(4) {
            Some(n) => n,
            None => {
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        let record_end = match offset.checked_add(record_size) {
            Some(n) if n <= buffer.len() => n,
            _ => {
                if let Some(end) = zero_padding_end(buffer, offset) {
                    if end == buffer.len() {
                        return DecodeResult {
                            records,
                            stop: StopReason::End,
                            stop_offset: offset,
                        };
                    }
                    offset = end;
                    continue;
                }
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        let payload = &buffer[offset..offset + payload_size];
        let stored_crc = match read_u32(buffer, offset + payload_size) {
            Some(value) => value,
            None => {
                return DecodeResult {
                    records,
                    stop: StopReason::Truncated,
                    stop_offset: offset,
                };
            }
        };
        if stored_crc != crc32(payload) {
            // Zero-filled page gaps are padding, not malformed records. Only
            // inspect the remainder of this page on a failed candidate; valid
            // records avoid rescanning the entire remaining WAL on every loop.
            if let Some(end) = zero_padding_end(buffer, offset) {
                if end == buffer.len() {
                    return DecodeResult {
                        records,
                        stop: StopReason::End,
                        stop_offset: offset,
                    };
                }
                offset = end;
                continue;
            }
            return DecodeResult {
                records,
                stop: StopReason::CrcMismatch,
                stop_offset: offset,
            };
        }
        let key_bytes = &payload[8..8 + key_len];
        let value_bytes = &payload[8 + key_len..];
        let key_text = match std::str::from_utf8(key_bytes) {
            Ok(value) => value,
            Err(_) => {
                return DecodeResult {
                    records,
                    stop: StopReason::InvalidUtf8,
                    stop_offset: offset,
                }
            }
        };
        let value_text = match std::str::from_utf8(value_bytes) {
            Ok(value) => value,
            Err(_) => {
                return DecodeResult {
                    records,
                    stop: StopReason::InvalidUtf8,
                    stop_offset: offset,
                }
            }
        };
        let mut key = String::new();
        if key.try_reserve(key_text.len()).is_err() {
            return DecodeResult {
                records,
                stop: StopReason::AllocationFailed,
                stop_offset: offset,
            };
        }
        key.push_str(key_text);
        let mut value = String::new();
        if value.try_reserve(value_text.len()).is_err() {
            return DecodeResult {
                records,
                stop: StopReason::AllocationFailed,
                stop_offset: offset,
            };
        }
        value.push_str(value_text);
        if records.try_reserve(1).is_err() {
            return DecodeResult {
                records,
                stop: StopReason::AllocationFailed,
                stop_offset: offset,
            };
        }
        records.push(Record { key, value });
        offset = record_end;
    }
    DecodeResult {
        records,
        stop: StopReason::End,
        stop_offset: offset,
    }
}

pub trait Storage: Send {
    fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()>;
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn sync_data(&mut self) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}

pub struct FileStorage {
    file: File,
}

impl FileStorage {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let path = path.as_ref();
        let (file, created) = match create_new_file(path) {
            Ok(file) => (file, true),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let file = OpenOptions::new().read(true).write(true).open(path)?;
                (file, false)
            }
            Err(error) => return Err(error),
        };
        if created || file.metadata()?.len() == 0 {
            // Retry the directory barrier for a zero-length file left behind
            // by an earlier open whose directory sync failed.
            sync_parent_directory(path)?;
        }
        Ok(Self { file })
    }
}

#[cfg(unix)]
fn sync_parent_directory(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()
}

#[cfg(not(unix))]
fn sync_parent_directory(_path: &Path) -> io::Result<()> {
    // The standard library does not expose portable directory-handle
    // durability on every supported platform.
    Ok(())
}

#[cfg(unix)]
fn create_new_file(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn create_new_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}

impl Storage for FileStorage {
    fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(data)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_at(buf, offset)
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            self.file.seek_read(buf, offset)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let mut file = self.file.try_clone()?;
            file.seek(SeekFrom::Start(offset))?;
            file.read(buf)
        }
    }
    fn sync_data(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
}

#[derive(Debug, Clone, Default)]
pub struct FaultConfig {
    pub tear_after_writes: Option<u64>,
    pub bit_flip_prob: f64,
    pub drop_sync: bool,
}

pub struct FaultyStorage {
    data: Vec<u8>,
    durable_data: Vec<u8>,
    cfg: FaultConfig,
    write_count: u64,
}

impl FaultyStorage {
    pub fn new(mut cfg: FaultConfig) -> Self {
        cfg.bit_flip_prob = if cfg.bit_flip_prob.is_finite() {
            cfg.bit_flip_prob.clamp(0.0, 1.0)
        } else {
            0.0
        };
        Self {
            data: Vec::new(),
            durable_data: Vec::new(),
            cfg,
            write_count: 0,
        }
    }

    /// Simulate process or machine loss: discard writes not covered by a
    /// successful durability barrier.
    pub fn simulate_crash(&mut self) -> io::Result<()> {
        let mut recovered = Vec::new();
        recovered
            .try_reserve_exact(self.durable_data.len())
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
        recovered.extend_from_slice(&self.durable_data);
        self.data = recovered;
        Ok(())
    }
}

impl Storage for FaultyStorage {
    fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.write_count = self.write_count.saturating_add(1);
        let mut buf = Vec::new();
        buf.try_reserve_exact(data.len())
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
        buf.extend_from_slice(data);
        if self.cfg.bit_flip_prob > 0.0 && !buf.is_empty() {
            let seed = self.write_count.wrapping_mul(0x9E37_79B9);
            if (seed % 1000) as f64 / 1000.0 < self.cfg.bit_flip_prob {
                let idx = (seed as usize) % buf.len();
                buf[idx] ^= 1 << ((seed >> 8) % 8);
            }
        }
        if let Some(limit) = self.cfg.tear_after_writes {
            if self.write_count > limit {
                buf.truncate(buf.len() / 2);
            }
        }
        let start = usize::try_from(offset).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds address space")
        })?;
        let end = start
            .checked_add(buf.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write range overflow"))?;
        if end > self.data.len() {
            self.data
                .try_reserve(end - self.data.len())
                .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
            self.data.resize(end, 0);
        }
        self.data[start..end].copy_from_slice(&buf);
        Ok(())
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let Ok(start) = usize::try_from(offset) else {
            return Ok(0);
        };
        if start >= self.data.len() {
            return Ok(0);
        }
        let n = (self.data.len() - start).min(buf.len());
        buf[..n].copy_from_slice(&self.data[start..start + n]);
        Ok(n)
    }
    fn sync_data(&mut self) -> io::Result<()> {
        if !self.cfg.drop_sync {
            let mut durable = Vec::new();
            durable
                .try_reserve_exact(self.data.len())
                .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
            durable.extend_from_slice(&self.data);
            self.durable_data = durable;
        }
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.data.len() as u64)
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "length exceeds address space")
        })?;
        if len < self.data.len() {
            self.data.truncate(len);
        } else if len > self.data.len() {
            self.data
                .try_reserve(len - self.data.len())
                .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
            self.data.resize(len, 0);
        }
        Ok(())
    }
}

const PAGE_SIZE: usize = 4096;

pub struct WalEngine<S: Storage = FileStorage> {
    storage: S,
    pending: Vec<u8>,
    records: u64,
    durable_offset: u64,
    poisoned: bool,
}

impl WalEngine<FileStorage> {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let storage = FileStorage::open(path)?;
        let mut engine = Self {
            storage,
            pending: Vec::new(),
            records: 0,
            durable_offset: 0,
            poisoned: false,
        };
        engine.recover_records()?;
        Ok(engine)
    }
}

impl<S: Storage> WalEngine<S> {
    pub fn with_storage(storage: S) -> io::Result<Self> {
        let mut engine = Self {
            storage,
            pending: Vec::new(),
            records: 0,
            durable_offset: 0,
            poisoned: false,
        };
        engine.recover_records()?;
        Ok(engine)
    }

    /// Return the underlying storage, for controlled fault-injection tests
    /// and custom lifecycle management.
    pub fn into_storage(self) -> S {
        self.storage
    }

    /// Number of known records, including records still in the in-memory pending group.
    /// Treat this value as stale while `is_poisoned()` is true.
    pub fn len(&self) -> u64 {
        self.records
    }

    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    pub fn durable_len(&self) -> u64 {
        self.durable_offset
    }

    /// True after an I/O failure until `recover_records` succeeds.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    fn ensure_healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(io::Error::other(
                "WAL requires recovery after a storage error",
            ))
        } else {
            Ok(())
        }
    }

    /// Append to the in-memory group buffer. This record is not durable until `flush` succeeds.
    pub fn append_buffered(&mut self, key: &str, value: &str) -> io::Result<()> {
        self.ensure_healthy()?;
        let rec = encode_record(key, value)?;
        let next_records = self
            .records
            .checked_add(1)
            .ok_or_else(|| io::Error::other("WAL record counter exhausted"))?;
        self.pending
            .try_reserve(rec.len())
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
        self.pending.extend_from_slice(&rec);
        self.records = next_records;
        Ok(())
    }

    pub fn append(&mut self, key: &str, value: &str) -> io::Result<()> {
        self.append_buffered(key, value)?;
        self.flush()
    }

    /// Append a group of records and commit them with one durability barrier.
    ///
    /// This is a group-commit operation, not an atomic transaction: after a
    /// torn storage write, recovery may retain a complete prefix of the batch.
    pub fn append_batch(&mut self, entries: &[(&str, &str)]) -> io::Result<()> {
        self.ensure_healthy()?;

        let count = u64::try_from(entries.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "batch record count overflow")
        })?;
        let next_records = self
            .records
            .checked_add(count)
            .ok_or_else(|| io::Error::other("WAL record counter exhausted"))?;

        // Size and validate the complete batch before touching pending bytes.
        // One reservation replaces the temporary batch Vec plus its later copy.
        let additional = entries.iter().try_fold(0usize, |total, &(key, value)| {
            u32::try_from(key.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "key exceeds u32 length")
            })?;
            u32::try_from(value.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "value exceeds u32 length")
            })?;
            total
                .checked_add(12)
                .and_then(|size| size.checked_add(key.len()))
                .and_then(|size| size.checked_add(value.len()))
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "batch length overflow")
                })
        })?;
        self.pending
            .try_reserve(additional)
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;

        // Roll back the in-memory group if any record cannot be encoded.
        // Publish the record count only after the complete batch is appended.
        let original_len = self.pending.len();
        for &(key, value) in entries {
            if let Err(error) = encode_record_into(&mut self.pending, key, value) {
                self.pending.truncate(original_len);
                return Err(error);
            }
        }
        self.records = next_records;
        self.flush()
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.ensure_healthy()?;
        if self.pending.is_empty() {
            return Ok(());
        }
        let unaligned = self.pending.len() % PAGE_SIZE;
        if unaligned != 0 {
            let pad = PAGE_SIZE - unaligned;
            self.pending
                .try_reserve(pad)
                .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
            self.pending.resize(self.pending.len() + pad, 0);
        }
        let written = u64::try_from(self.pending.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL write too large"))?;
        let next_offset = self
            .durable_offset
            .checked_add(written)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL offset overflow"))?;
        let offset = self.durable_offset;
        if let Err(error) = self.storage.write_at(offset, &self.pending) {
            self.poisoned = true;
            return Err(error);
        }
        if let Err(error) = self.storage.sync_data() {
            self.poisoned = true;
            return Err(error);
        }
        self.durable_offset = next_offset;
        self.pending.clear();
        Ok(())
    }

    /// Flush pending records when healthy, then recover the storage image and repair a torn tail.
    /// After an I/O failure, uncertain pending bytes are discarded and storage is authoritative.
    pub fn recover_records(&mut self) -> io::Result<Vec<Record>> {
        if self.poisoned {
            // Pending bytes may already have been partially written. The storage image
            // is authoritative after an I/O failure; never replay the pending buffer.
            self.pending.clear();
        } else if !self.pending.is_empty() {
            self.flush()?;
        }
        let force_sync = self.poisoned;
        let recovered = (|| {
            let len = self.storage.len()?;
            let capacity = usize::try_from(len).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL exceeds address space")
            })?;
            let mut buf = Vec::new();
            buf.try_reserve_exact(capacity)
                .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
            buf.resize(capacity, 0);

            let mut read = 0usize;
            while read < capacity {
                let offset = u64::try_from(read).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "WAL read offset overflow")
                })?;
                let n = self.storage.read_at(offset, &mut buf[read..])?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "storage ended before its reported WAL length",
                    ));
                }
                if n > capacity - read {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "storage returned an invalid read length",
                    ));
                }
                read += n;
            }
            buf.truncate(read);

            let decoded = decode_records(&buf);
            if decoded.stop == StopReason::AllocationFailed {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "unable to allocate WAL recovery records",
                ));
            }
            let valid_end = match decoded.stop {
                StopReason::End => read,
                StopReason::Truncated => decoded.stop_offset,
                StopReason::CrcMismatch => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("WAL checksum mismatch at offset {}", decoded.stop_offset),
                    ));
                }
                StopReason::InvalidUtf8 => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "WAL record contains invalid UTF-8 at offset {}",
                            decoded.stop_offset
                        ),
                    ));
                }
                StopReason::AllocationFailed => {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "unable to allocate WAL recovery records",
                    ));
                }
            };
            let aligned_end = if valid_end == 0 {
                0
            } else {
                valid_end
                    .checked_add(PAGE_SIZE - 1)
                    .map(|value| value / PAGE_SIZE * PAGE_SIZE)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "WAL page offset overflow")
                    })?
            };
            let valid_offset = u64::try_from(valid_end).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL valid offset overflow")
            })?;
            let aligned_offset = u64::try_from(aligned_end).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL aligned offset overflow")
            })?;
            let needs_repair = valid_offset != len || aligned_offset != len;
            if needs_repair {
                self.storage.truncate(valid_offset)?;
                if aligned_offset > valid_offset {
                    self.storage.truncate(aligned_offset)?;
                }
            }
            if needs_repair || force_sync {
                self.storage.sync_data()?;
            }
            let record_count = u64::try_from(decoded.records.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL record count overflow")
            })?;
            Ok((decoded.records, aligned_offset, record_count))
        })();

        match recovered {
            Ok((records, durable_offset, record_count)) => {
                self.durable_offset = durable_offset;
                self.records = record_count;
                self.pending.clear();
                self.poisoned = false;
                Ok(records)
            }
            Err(error) => {
                self.poisoned = true;
                Err(error)
            }
        }
    }
    /// Keep only the first `n` records. Rewrites the file in place. If storage I/O fails,
    /// the handle is poisoned and `recover_records` must succeed before further writes.
    pub fn truncate_to(&mut self, n: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        let records = self.recover_records()?;
        let keep = usize::try_from(n).unwrap_or(usize::MAX);
        if keep >= records.len() {
            return Ok(());
        }
        let encode_prefix = |items: &[Record]| -> io::Result<Vec<u8>> {
            let mut data = Vec::new();
            for record in items {
                let encoded = encode_record(&record.key, &record.value)?;
                data.try_reserve(encoded.len())
                    .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
                data.extend_from_slice(&encoded);
            }
            let unaligned = data.len() % PAGE_SIZE;
            if unaligned != 0 {
                let pad = PAGE_SIZE - unaligned;
                data.try_reserve(pad)
                    .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
                data.resize(data.len() + pad, 0);
            }
            Ok(data)
        };
        // Keep a canonical copy of the current durable image so a failed
        // in-place rewrite can be rolled back before the handle is poisoned.
        let old_data = encode_prefix(&records)?;
        let new_data = encode_prefix(&records[..keep])?;
        let new_durable_offset = u64::try_from(new_data.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL length overflow"))?;
        let replacement = (|| {
            self.storage.truncate(0)?;
            if !new_data.is_empty() {
                self.storage.write_at(0, &new_data)?;
            }
            self.storage.sync_data()
        })();
        if let Err(error) = replacement {
            // The rewrite may have truncated or partially overwritten storage.
            // Restore the previous committed image and sync it before allowing
            // the handle to continue. If restoration itself fails, require
            // explicit recovery from the uncertain storage state.
            let rollback = (|| {
                self.storage.truncate(0)?;
                if !old_data.is_empty() {
                    self.storage.write_at(0, &old_data)?;
                }
                self.storage.sync_data()
            })();
            self.poisoned = rollback.is_err();
            return Err(error);
        }
        self.durable_offset = new_durable_offset;
        self.records = n;
        self.pending.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ShortReadStorage {
        inner: FaultyStorage,
        max_read: usize,
    }

    impl Storage for ShortReadStorage {
        fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
            self.inner.write_at(offset, data)
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            let limit = buf.len().min(self.max_read.max(1));
            self.inner.read_at(offset, &mut buf[..limit])
        }

        fn sync_data(&mut self) -> io::Result<()> {
            self.inner.sync_data()
        }

        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }

        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.inner.truncate(len)
        }
    }

    struct FailingReadStorage {
        inner: FaultyStorage,
        fail_next_read: std::sync::atomic::AtomicBool,
    }

    impl Storage for FailingReadStorage {
        fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
            self.inner.write_at(offset, data)
        }

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            if self
                .fail_next_read
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(io::Error::other("injected read failure"));
            }
            self.inner.read_at(offset, buf)
        }

        fn sync_data(&mut self) -> io::Result<()> {
            self.inner.sync_data()
        }

        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }

        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.inner.truncate(len)
        }
    }

    struct FailingStorage {
        inner: FaultyStorage,
        fail_next_write: bool,
        fail_next_sync: bool,
    }

    impl Storage for FailingStorage {
        fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
            if self.fail_next_write {
                self.fail_next_write = false;
                let partial = &data[..data.len() / 2];
                self.inner.write_at(offset, partial)?;
                return Err(io::Error::other("injected partial write"));
            }
            self.inner.write_at(offset, data)
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read_at(offset, buf)
        }
        fn sync_data(&mut self) -> io::Result<()> {
            if self.fail_next_sync {
                self.fail_next_sync = false;
                return Err(io::Error::other("injected sync failure"));
            }
            self.inner.sync_data()
        }
        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }
        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.inner.truncate(len)
        }
    }
    #[test]
    fn crc32_matches_standard_check_vector() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn crc32_is_independent_of_input_chunk_boundaries() {
        let input = b"nexus-wal checksum hot path";
        let whole = crc32(input);
        let mut split = Vec::new();
        split.extend_from_slice(&input[..7]);
        split.extend_from_slice(&input[7..19]);
        split.extend_from_slice(&input[19..]);
        assert_eq!(crc32(&split), whole);
    }

    #[test]
    fn transient_recovery_read_failure_poisoned_handle_can_recover() {
        let storage = FailingReadStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_read: std::sync::atomic::AtomicBool::new(false),
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("stable", "value").unwrap();

        wal.storage
            .fail_next_read
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            wal.recover_records().unwrap_err().kind(),
            io::ErrorKind::Other
        );
        assert!(wal.is_poisoned());

        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "stable");
        assert_eq!(records[0].value, "value");
        assert!(!wal.is_poisoned());
    }

    #[test]
    fn recovery_handles_storage_that_returns_short_reads() {
        let mut seed = FaultyStorage::new(FaultConfig::default());
        let first = encode_record("first", "payload").unwrap();
        let second = encode_record("second", "payload").unwrap();
        seed.write_at(0, &first).unwrap();
        seed.write_at(first.len() as u64, &second).unwrap();
        seed.sync_data().unwrap();
        let storage = ShortReadStorage {
            inner: seed,
            max_read: 3,
        };

        let mut wal = WalEngine::with_storage(storage).unwrap();
        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].key, "first");
        assert_eq!(records[1].key, "second");
    }

    #[test]
    fn encode_decode_roundtrip() {
        let bytes = encode_record("user:1001", "balance: 5000").unwrap();
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].key, "user:1001");
    }

    #[test]
    fn crc_mismatch_is_rejected() {
        let mut bytes = encode_record("k", "v").unwrap();
        *bytes.last_mut().unwrap() ^= 0xff;
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::CrcMismatch);
        assert!(decoded.records.is_empty());
    }

    #[test]
    fn truncated_tail() {
        let mut bytes = encode_record("a", "1").unwrap();
        bytes.extend_from_slice(&encode_record("b", "2").unwrap());
        bytes.pop();
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::Truncated);
        assert_eq!(decoded.records.len(), 1);
    }

    #[test]
    fn decoder_skips_short_page_tail_before_next_page_record() {
        let value = "x".repeat(PAGE_SIZE - 12 - 5 - 5);
        let first = encode_record("first", &value).unwrap();
        assert_eq!(PAGE_SIZE - first.len(), 5);
        let mut bytes = first;
        bytes.resize(PAGE_SIZE, 0);
        bytes.extend_from_slice(&encode_record("second", "value").unwrap());
        bytes.resize(PAGE_SIZE * 2, 0);

        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(
            decoded
                .records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
    }

    #[test]
    fn decoder_skips_zero_filled_page_gaps_between_records() {
        let mut bytes = encode_record("first", "value").unwrap();
        bytes.resize(PAGE_SIZE, 0);
        bytes.extend_from_slice(&encode_record("second", "value").unwrap());
        bytes.resize(PAGE_SIZE * 2, 0);

        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(
            decoded
                .records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
    }

    #[test]
    fn empty_and_padding() {
        assert_eq!(decode_records(&[]).stop, StopReason::End);
        let mut bytes = encode_record("x", "y").unwrap();
        bytes.resize(4096, 0);
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(decoded.records.len(), 1);
    }

    #[test]
    fn zero_filled_first_page_is_corruption_not_empty_log() {
        let bytes = vec![0; PAGE_SIZE];
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::CrcMismatch);
        assert_eq!(decoded.stop_offset, 0);
        assert!(decoded.records.is_empty());
    }

    #[test]
    fn zero_filled_prefix_cannot_hide_a_later_valid_record() {
        let mut bytes = vec![0; PAGE_SIZE];
        bytes.extend_from_slice(&encode_record("later", "value").unwrap());
        bytes.resize(PAGE_SIZE * 2, 0);

        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::CrcMismatch);
        assert_eq!(decoded.stop_offset, 0);
        assert!(decoded.records.is_empty());
    }

    #[test]
    fn full_zero_page_at_a_page_boundary_is_not_padding() {
        let value = "x".repeat(PAGE_SIZE - 13);
        let mut bytes = encode_record("k", &value).unwrap();
        assert_eq!(bytes.len(), PAGE_SIZE);
        bytes.resize(PAGE_SIZE * 2, 0);
        bytes.extend_from_slice(&encode_record("later", "value").unwrap());

        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::CrcMismatch);
        assert_eq!(decoded.stop_offset, PAGE_SIZE);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].key, "k");
    }

    #[test]
    fn invalid_utf8_with_valid_crc_is_rejected() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.push(0xff);
        let checksum = crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::InvalidUtf8);
        assert_eq!(decoded.stop_offset, 0);
    }

    #[test]
    fn engine_roundtrip() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("a", "1").unwrap();
        wal.append("b", "2").unwrap();
        let recs = wal.recover_records().unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].key, "a");
        assert_eq!(recs[1].key, "b");
    }

    #[test]
    fn recovery_flushes_pending_records_before_scanning() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_buffered("buffered", "value").unwrap();
        assert_eq!(wal.durable_len(), 0);
        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "buffered");
        assert_eq!(wal.durable_len() % PAGE_SIZE as u64, 0);
    }

    #[test]
    fn partial_append_failure_discards_uncertain_tail_and_allows_reuse_after_recovery() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: true,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();

        let error = wal
            .append("uncertain", &"payload".repeat(1024))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(wal.is_poisoned());
        assert!(wal.append("blocked", "must-not-write").is_err());

        let recovered = wal.recover_records().unwrap();
        assert!(
            recovered.is_empty(),
            "a torn first frame must not be replayed"
        );
        assert!(!wal.is_poisoned());
        assert_eq!(wal.len(), 0);
        assert_eq!(wal.durable_len(), 0);

        wal.append("after-recovery", "healthy").unwrap();
        let recovered = wal.recover_records().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key, "after-recovery");
        assert_eq!(recovered[0].value, "healthy");
    }

    #[test]
    fn failed_truncate_rewrite_restores_previous_committed_records() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: false,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_batch(&[("a", "1"), ("b", "2")]).unwrap();
        wal.storage.fail_next_write = true;

        assert!(wal.truncate_to(1).is_err());
        assert!(
            !wal.is_poisoned(),
            "successful rollback must keep the handle usable"
        );
        let records = wal.recover_records().unwrap();
        assert_eq!(
            records.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(wal.len(), 2);
    }

    #[test]
    fn truncate_sync_failure_rolls_back_the_previous_committed_image() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: false,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_batch(&[("a", "1"), ("b", "2"), ("c", "3")])
            .unwrap();
        wal.storage.fail_next_sync = true;

        assert!(wal.truncate_to(1).is_err());
        assert!(
            !wal.is_poisoned(),
            "successful rollback sync must preserve a usable handle"
        );
        let records = wal.recover_records().unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        assert_eq!(wal.len(), 3);
    }

    #[test]
    fn truncate_to_keeps_exact_record_prefix() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_batch(&[("a", "1"), ("b", "2"), ("c", "3")])
            .unwrap();
        wal.truncate_to(2).unwrap();
        let records = wal.recover_records().unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(wal.len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn newly_created_wal_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let path = std::env::temp_dir().join(format!(
            "nexus-wal-private-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let storage = FileStorage::open(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        drop(storage);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn file_storage_roundtrip_survives_reopen() {
        let path = std::env::temp_dir().join(format!("nexus-wal-{}.log", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let mut wal = WalEngine::open(&path).unwrap();
            wal.append("persisted", "record").unwrap();
        }
        let mut reopened = WalEngine::open(&path).unwrap();
        let records = reopened.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "persisted");
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn logical_len_includes_buffered_records_before_the_durability_barrier() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_buffered("pending", "value").unwrap();

        assert_eq!(wal.len(), 1);
        assert_eq!(wal.durable_len(), 0);

        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "pending");
        assert_eq!(wal.len(), 1);
        assert_eq!(wal.durable_len(), PAGE_SIZE as u64);
    }

    #[test]
    fn torn_group_commit_recovers_only_the_complete_record_prefix() {
        let config = FaultConfig {
            tear_after_writes: Some(0),
            bit_flip_prob: 0.0,
            drop_sync: false,
        };
        let storage = FaultyStorage::new(config);
        let mut wal = WalEngine::with_storage(storage).unwrap();
        let large = "x".repeat(3_000);
        wal.append_batch(&[("first", &large), ("second", &large)])
            .unwrap();

        let mut storage = wal.into_storage();
        storage.simulate_crash().unwrap();
        let mut recovered = WalEngine::with_storage(storage).unwrap();
        let records = recovered.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "first");
        assert_eq!(records[0].value, large);
        assert_eq!(recovered.len(), 1);
    }

    #[test]
    fn every_byte_truncation_preserves_only_the_complete_record_prefix() {
        let first = encode_record("committed", "durable-value").unwrap();
        let second = encode_record("pending", &"payload".repeat(128)).unwrap();
        let mut stream = first.clone();
        stream.extend_from_slice(&second);

        for cut in (first.len() + 1)..stream.len() {
            let decoded = decode_records(&stream[..cut]);
            assert_eq!(
                decoded.records,
                vec![Record {
                    key: "committed".to_owned(),
                    value: "durable-value".to_owned(),
                }],
                "unexpected committed prefix at byte offset {cut}"
            );
            assert_eq!(
                decoded.stop,
                StopReason::Truncated,
                "truncation at byte offset {cut} was not detected"
            );
            assert_eq!(decoded.stop_offset, first.len());
        }

        let complete = decode_records(&stream);
        assert_eq!(complete.stop, StopReason::End);
        assert_eq!(complete.records.len(), 2);
    }

    #[test]
    fn engine_reopens_every_torn_tail_as_the_same_committed_prefix() {
        let first = encode_record("committed", "durable-value").unwrap();
        let second = encode_record("pending", &"payload".repeat(128)).unwrap();
        let mut stream = first.clone();
        stream.extend_from_slice(&second);

        for cut in first.len()..stream.len() {
            let mut storage = FaultyStorage::new(FaultConfig::default());
            storage.data.extend_from_slice(&stream[..cut]);
            storage.durable_data = storage.data.clone();

            let mut reopened = WalEngine::with_storage(storage)
                .unwrap_or_else(|error| panic!("reopen failed at byte {cut}: {error}"));
            assert_eq!(reopened.len(), 1, "record count at byte {cut}");
            assert_eq!(reopened.durable_len(), PAGE_SIZE as u64);
            let records = reopened.recover_records().unwrap();
            assert_eq!(records.len(), 1, "recovered count at byte {cut}");
            assert_eq!(records[0].key, "committed");
            assert_eq!(records[0].value, "durable-value");
        }
    }

    #[test]
    fn decoder_is_total_over_a_deterministic_arbitrary_byte_corpus() {
        let mut state = 0xa076_1d64_78bd_642fu64;
        for case in 0..4_096usize {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let length = (state as usize) % 513;
            let mut bytes = Vec::with_capacity(length);
            for index in 0..length {
                state = state
                    .wrapping_mul(0x2545_f491_4f6c_dd1d)
                    .wrapping_add(index as u64);
                bytes.push((state >> 32) as u8);
            }

            let decoded = decode_records(&bytes);
            assert!(
                decoded.stop_offset <= bytes.len(),
                "decoder returned an out-of-range offset for corpus case {case}"
            );
            assert!(
                decoded.records.len() <= bytes.len() / 12,
                "decoder produced more records than the input can contain for case {case}"
            );
        }
    }

    #[test]
    fn decoder_handles_large_record_streams() {
        let mut bytes = Vec::new();
        for index in 0..20_000u32 {
            bytes.extend_from_slice(&encode_record(&format!("key-{index}"), "value").unwrap());
        }

        let decoded = decode_records(&bytes);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(decoded.records.len(), 20_000);
        assert_eq!(decoded.records[19_999].key, "key-19999");
    }

    #[test]
    fn group_commit_alignment() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_batch(&[("a", "1"), ("b", "2")]).unwrap();
        assert_eq!(wal.durable_len() % PAGE_SIZE as u64, 0);
        let recs = wal.recover_records().unwrap();
        assert_eq!(recs.len(), 2);
    }

    #[test]
    fn synced_records_survive_simulated_crash() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("durable", "value").unwrap();

        let mut storage = wal.into_storage();
        storage.simulate_crash().unwrap();

        let mut reopened = WalEngine::with_storage(storage).unwrap();
        assert_eq!(reopened.len(), 1);
        let records = reopened.recover_records().unwrap();
        assert_eq!(
            records,
            vec![Record {
                key: "durable".to_owned(),
                value: "value".to_owned(),
            }]
        );
    }

    #[test]
    fn recovery_realigns_a_legacy_unpadded_tail_before_appending() {
        let mut storage = FaultyStorage::new(FaultConfig::default());
        let first = encode_record("before", "value").unwrap();
        storage.write_at(0, &first).unwrap();
        storage.sync_data().unwrap();
        let mut wal = WalEngine::with_storage(storage).unwrap();
        assert_eq!(wal.durable_len(), PAGE_SIZE as u64);
        wal.append("after", "value").unwrap();
        let storage = wal.into_storage();
        let mut reopened = WalEngine::with_storage(storage).unwrap();
        let records = reopened.recover_records().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].key, "before");
        assert_eq!(records[1].key, "after");
    }

    #[test]
    fn recovery_realigns_after_a_torn_page_before_next_append() {
        let storage = FaultyStorage::new(FaultConfig {
            tear_after_writes: Some(1),
            ..FaultConfig::default()
        });
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("first", "ok").unwrap();
        wal.append("torn", &"x".repeat(3_000)).unwrap();
        let mut storage = wal.into_storage();
        storage.simulate_crash().unwrap();
        storage.cfg.tear_after_writes = None;
        let mut recovered = WalEngine::with_storage(storage).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered.durable_len() % PAGE_SIZE as u64, 0);
        recovered.append("after", "ok").unwrap();
        let storage = recovered.into_storage();
        let mut reopened = WalEngine::with_storage(storage).unwrap();
        let records = reopened.recover_records().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].key, "first");
        assert_eq!(records[1].key, "after");
    }

    #[test]
    fn dropped_sync_is_lost_after_simulated_crash() {
        let storage = FaultyStorage::new(FaultConfig {
            drop_sync: true,
            ..FaultConfig::default()
        });
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("volatile", "value").unwrap();

        let mut storage = wal.into_storage();
        storage.simulate_crash().unwrap();

        let reopened = WalEngine::with_storage(storage).unwrap();
        assert!(reopened.is_empty());
        assert_eq!(reopened.durable_len(), 0);
    }

    #[test]
    fn recovery_rejects_crc_corruption_without_truncating() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut engine = WalEngine::with_storage(storage).unwrap();
        engine.append("key", "value").unwrap();
        let original_len = engine.storage.data.len();
        engine.storage.data[8] ^= 1;

        let error = engine.recover_records().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(engine.is_poisoned());
        assert_eq!(engine.storage.data.len(), original_len);
    }

    #[test]
    fn recovery_rejects_invalid_utf8_without_truncating() {
        let storage = FaultyStorage::new(FaultConfig::default());
        let mut engine = WalEngine::with_storage(storage).unwrap();
        engine.append("k", "v").unwrap();
        let original_len = engine.storage.data.len();

        engine.storage.data[8] = 0xff;
        let checksum = crc32(&engine.storage.data[..10]);
        engine.storage.data[10..14].copy_from_slice(&checksum.to_le_bytes());

        let error = engine.recover_records().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(engine.is_poisoned());
        assert_eq!(engine.storage.data.len(), original_len);
    }

    #[test]
    fn reopen_truncates_a_torn_tail_before_exposing_records() {
        let storage = FaultyStorage::new(FaultConfig {
            tear_after_writes: Some(0),
            ..FaultConfig::default()
        });
        let mut wal = WalEngine::with_storage(storage).unwrap();
        let large_value = "x".repeat(3_000);
        wal.append("torn", &large_value).unwrap();

        let mut storage = wal.into_storage();
        storage.simulate_crash().unwrap();

        let reopened = WalEngine::with_storage(storage).unwrap();
        assert!(reopened.is_empty());
        assert_eq!(reopened.durable_len(), 0);
    }

    #[test]
    fn partial_write_poison_requires_recovery_before_new_appends() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: false,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append("durable", "first").unwrap();
        wal.storage.fail_next_write = true;
        assert!(wal.append("torn", &"x".repeat(3_000)).is_err());
        assert!(wal.is_poisoned());
        assert!(wal.append("blocked", "until recovery").is_err());

        let records = wal.recover_records().unwrap();
        assert!(!wal.is_poisoned());
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, "durable");
        wal.append("after", "recovery").unwrap();
        assert_eq!(wal.recover_records().unwrap().len(), 2);
    }

    #[test]
    fn sync_failure_is_retried_by_recovery_before_writes_resume() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: false,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.storage.fail_next_sync = true;
        assert!(wal.append("record", "value").is_err());
        assert!(wal.is_poisoned());
        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 1);
        assert!(!wal.is_poisoned());
        wal.append("next", "value").unwrap();
        assert_eq!(wal.len(), 2);
    }

    #[test]
    fn truncate_write_failure_rolls_back_without_poisoning() {
        let storage = FailingStorage {
            inner: FaultyStorage::new(FaultConfig::default()),
            fail_next_write: false,
            fail_next_sync: false,
        };
        let mut wal = WalEngine::with_storage(storage).unwrap();
        wal.append_batch(&[("a", "1"), ("b", "2"), ("c", "3")])
            .unwrap();
        wal.storage.fail_next_write = true;
        assert!(wal.truncate_to(1).is_err());
        assert!(!wal.is_poisoned());
        let records = wal.recover_records().unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(
            records
                .iter()
                .map(|record| record.key.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        wal.append("d", "4").unwrap();
        assert_eq!(wal.len(), 4);
    }

    #[test]
    fn direct_record_encoder_appends_without_changing_existing_prefix() {
        let mut stream = b"existing-prefix".to_vec();
        let prefix_len = stream.len();
        encode_record_into(&mut stream, "key", "value").unwrap();

        assert_eq!(&stream[..prefix_len], b"existing-prefix");
        let decoded = decode_records(&stream[prefix_len..]);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(
            decoded.records,
            vec![Record {
                key: "key".to_owned(),
                value: "value".to_owned(),
            }]
        );
    }

    #[test]
    fn deterministic_utf8_record_corpus_roundtrips_through_stream_decoder() {
        let alphabet = ['a', 'Z', '0', '_', '-', 'Ж', '界', '🦀', '\n', '\t'];
        let mut state = 0x243f_6a88_85a3_08d3u64;
        let mut stream = Vec::new();
        let mut expected = Vec::new();

        for index in 0..512u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let key_len = (state as usize) % 48;
            state = state.rotate_left(19) ^ index.wrapping_mul(0x9e37_79b9);
            let value_len = (state as usize) % 384;

            let mut key = String::new();
            let mut value = String::new();
            for position in 0..key_len {
                key.push(alphabet[(state.wrapping_add(position as u64) as usize) % alphabet.len()]);
                state = state.rotate_left(5).wrapping_add(0x517c_c1b7);
            }
            for position in 0..value_len {
                value.push(
                    alphabet[(state.wrapping_add(position as u64) as usize) % alphabet.len()],
                );
                state = state.rotate_left(7).wrapping_add(0x6eed_0e9d);
            }

            stream.extend_from_slice(&encode_record(&key, &value).unwrap());
            expected.push(Record { key, value });
        }

        let decoded = decode_records(&stream);
        assert_eq!(decoded.stop, StopReason::End);
        assert_eq!(decoded.records, expected);
        assert_eq!(decoded.records.len(), 512);
    }
}
