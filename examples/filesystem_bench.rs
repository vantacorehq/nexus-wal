use nexus_wal::{Record, WalEngine};
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const RECORDS: usize = 1_000;
const VALUE_BYTES: usize = 256;
const SAMPLES: usize = 1_001;
const WARMUPS: usize = 3;

fn temporary_path(sample: usize) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before UNIX epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-wal-bench-{}-{sample}-{nonce}.wal",
        std::process::id()
    ))
}

fn percentile(sorted: &[Duration], percentile: f64) -> Duration {
    let index = ((sorted.len() - 1) as f64 * percentile).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn checksum(records: &[Record]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for record in records {
        for byte in record.key.bytes().chain(record.value.bytes()).chain([0xff]) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    hash
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let keys: Vec<String> = (0..RECORDS).map(|i| format!("record-{i:06}")).collect();
    let values: Vec<String> = (0..RECORDS)
        .map(|i| format!("{:08x}-{}", i, "v".repeat(VALUE_BYTES - 9)))
        .collect();
    let entries: Vec<(&str, &str)> = keys
        .iter()
        .zip(&values)
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let expected: Vec<Record> = keys
        .iter()
        .zip(&values)
        .map(|(key, value)| Record {
            key: key.clone(),
            value: value.clone(),
        })
        .collect();
    let expected_checksum = checksum(&expected);

    let rustc = Command::new("rustc").arg("-Vv").output()?;
    println!("benchmark=nexus-wal-filesystem-group-commit");
    println!("records_per_sample={RECORDS}");
    println!("value_bytes={VALUE_BYTES}");
    println!("warmups={WARMUPS}");
    println!("samples={SAMPLES}");
    println!("architecture={}", std::env::consts::ARCH);
    println!("operating_system={}", std::env::consts::OS);
    println!(
        "available_parallelism={:?}",
        std::thread::available_parallelism()
    );
    println!("rustc=\n{}", String::from_utf8_lossy(&rustc.stdout));
    #[cfg(target_os = "linux")]
    {
        let cpuinfo = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
        let model = cpuinfo
            .lines()
            .find(|line| line.starts_with("model name"))
            .unwrap_or("model name: unavailable");
        let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
            .unwrap_or_else(|_| "unavailable".to_owned());
        println!("cpu={model}");
        println!("kernel={}", kernel.trim());
    }

    let mut samples = Vec::with_capacity(SAMPLES);
    let mut durable_bytes = 0u64;
    for sample in 0..(WARMUPS + SAMPLES) {
        let path = temporary_path(sample);
        let started = Instant::now();
        let mut wal = WalEngine::open(&path)?;
        wal.append_batch(&entries)?;
        durable_bytes = wal.durable_len();
        drop(wal);
        let elapsed = started.elapsed();

        // Validate the durable file outside the timed write path. A benchmark
        // sample is accepted only if reopening recovers every exact input row.
        let mut reopened = WalEngine::open(&path)?;
        let recovered = reopened.recover_records()?;
        if recovered != expected {
            let _ = fs::remove_file(&path);
            return Err(format!(
                "recovery verification failed for sample {sample}: expected {} records, got {}",
                expected.len(),
                recovered.len()
            )
            .into());
        }
        if checksum(&recovered) != expected_checksum {
            let _ = fs::remove_file(&path);
            return Err(format!("recovery checksum mismatch for sample {sample}").into());
        }
        drop(reopened);
        fs::remove_file(path)?;

        if sample >= WARMUPS {
            samples.push(elapsed);
        }
    }

    samples.sort_unstable();
    let median = percentile(&samples, 0.50);
    let p95 = percentile(&samples, 0.95);
    let p99 = percentile(&samples, 0.99);
    let p999 = percentile(&samples, 0.999);
    let seconds = median.as_secs_f64();
    println!("durable_bytes_per_sample={durable_bytes}");
    println!("latency_p50_us={}", median.as_micros());
    println!("latency_p95_us={}", p95.as_micros());
    println!("latency_p99_us={}", p99.as_micros());
    println!("latency_p999_us={}", p999.as_micros());
    println!("records_per_second_p50={:.2}", RECORDS as f64 / seconds);
    println!(
        "durable_bytes_per_second_p50={:.2}",
        durable_bytes as f64 / seconds
    );
    println!("recovery_verified_records={RECORDS}");
    println!("recovery_checksum={expected_checksum:016x}");
    println!(
        "method=one_file_per_sample; open+group_append+sync+close timed; reopen+recovery verified"
    );
    Ok(())
}
