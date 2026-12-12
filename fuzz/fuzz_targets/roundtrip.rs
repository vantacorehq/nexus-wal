#![no_main]

use libfuzzer_sys::fuzz_target;
use nexus_wal::{decode_records, encode_record, StopReason};

fuzz_target!(|input: &[u8]| {
    // Bound per-input allocations while still exercising large length fields.
    let data = &input[..input.len().min(64 * 1024)];
    let split = data
        .first()
        .copied()
        .map_or(0, |selector| usize::from(selector) % (data.len() + 1));

    let key = String::from_utf8_lossy(&data[..split]);
    let value = String::from_utf8_lossy(&data[split..]);
    let encoded = encode_record(&key, &value).expect("bounded strings must encode");
    let decoded = decode_records(&encoded);

    assert_eq!(decoded.stop, StopReason::End);
    assert_eq!(decoded.stop_offset, encoded.len());
    assert_eq!(decoded.records.len(), 1);
    assert_eq!(decoded.records[0].key, key);
    assert_eq!(decoded.records[0].value, value);
});
