use commons_kv::{KvOperation, KvStore};
use serde_json::json;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const KEYS: usize = 1_000;
const ROUNDS: usize = 21;
const LOOKUPS: usize = 100_000;

fn path(round: usize) -> PathBuf {
    std::env::temp_dir().join(format!("commons-bench-{}-{round}.wal", std::process::id()))
}

fn percentile(samples: &mut [Duration], p: usize) -> Duration {
    samples.sort_unstable();
    samples[((samples.len() - 1) * p).div_ceil(100)]
}

fn report(name: &str, operations: usize, mut samples: Vec<Duration>) {
    let p50 = percentile(&mut samples, 50);
    let p99 = percentile(&mut samples, 99);
    println!(
        "{name}: throughput_p50={:.0} ops/s latency_p50={:.3} us/op latency_p99={:.3} us/op",
        operations as f64 / p50.as_secs_f64(),
        p50.as_secs_f64() * 1e6 / operations as f64,
        p99.as_secs_f64() * 1e6 / operations as f64,
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let operations = (0..KEYS)
        .map(|index| KvOperation::put(format!("users/{index:05}"), json!({"id": index})))
        .collect::<Vec<_>>();
    let mut transaction_samples = Vec::with_capacity(ROUNDS);
    let mut replay_samples = Vec::with_capacity(ROUNDS);

    for round in 0..ROUNDS {
        let path = path(round);
        let mut store = KvStore::open(&path)?;
        let started = Instant::now();
        store.transaction(operations.clone())?;
        transaction_samples.push(started.elapsed());
        assert_eq!(store.len(), KEYS);
        drop(store);

        let started = Instant::now();
        let recovered = KvStore::open(&path)?;
        replay_samples.push(started.elapsed());
        assert_eq!(recovered.len(), KEYS);
        assert_eq!(recovered.scan_prefix("users/").len(), KEYS);
        drop(recovered);
        std::fs::remove_file(path)?;
    }

    let path = path(ROUNDS + 1);
    {
        let mut store = KvStore::open(&path)?;
        store.transaction(operations)?;
    }
    let store = KvStore::open(&path)?;
    let lookup_keys = (0..LOOKUPS)
        .map(|index| format!("users/{:05}", index % KEYS))
        .collect::<Vec<_>>();
    let mut lookup_samples = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let started = Instant::now();
        for key in &lookup_keys {
            black_box(store.get(key));
        }
        lookup_samples.push(started.elapsed());
    }
    std::fs::remove_file(path)?;

    println!("commons-kv benchmark: rounds={ROUNDS} keys={KEYS} lookups_per_round={LOOKUPS}");
    report("atomic-transaction", KEYS, transaction_samples);
    report("wal-replay", KEYS, replay_samples);
    report("indexed-lookup", LOOKUPS, lookup_samples);
    Ok(())
}
