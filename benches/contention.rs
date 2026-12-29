//! High-contention throughput and latency benchmarks.
//!
//! Measures ops/sec and latency percentiles (p50 / p99 / p99.9) under
//! different read/write ratios and thread counts.
//!
//! Run with:
//!   cargo bench --bench contention

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use epoch_map::EpochMap;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const CAPACITY: usize = 1 << 14; // 16384: keep inline map storage off small runner stacks
const KEY_SPACE: u64 = 1 << 14; // Broad key space: low collision pressure
const HOT_KEY_SPACE: u64 = 64; // Hot set: deliberately high collision pressure

type Map = EpochMap<u64, u64, CAPACITY>;

fn prefill(map: &Map, n: u64) {
    map.enter(0);
    for i in 0..n {
        let _ = map.insert(i, i);
    }
    map.exit(0);
}

/// Run a fixed number of operations per thread and collect latencies.
fn run_workload(
    threads: usize,
    read_pct: u8,
    ops_per_thread: u64,
    key_space: u64,
) -> (u64, Vec<Duration>, Duration) {
    let map = Arc::new(Map::new());
    // Keep the same 50% initial hit rate for both broad and hot-key sets.
    prefill(&map, key_space / 2);

    // Precompute keys and operation kinds before timing. Random-number
    // generation must not be mistaken for hash-map throughput.
    let workloads: Vec<Vec<(u64, u8)>> = (0..threads)
        .map(|tid| {
            let mut rng = StdRng::seed_from_u64(0x4550_4f43_4800_0000 ^ tid as u64);
            (0..ops_per_thread)
                .map(|_| {
                    let key = rng.gen_range(0..key_space);
                    let operation = if rng.gen_range(0..100) < read_pct {
                        0
                    } else if rng.gen_bool(0.5) {
                        1
                    } else {
                        2
                    };
                    (key, operation)
                })
                .collect()
        })
        .collect();

    // Construct workers before starting the timer so thread creation does
    // not dominate the map-throughput measurement.
    let total_ops = Arc::new(AtomicU64::new(0));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let finish_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for (tid, workload) in workloads.into_iter().enumerate() {
        let map = Arc::clone(&map);
        let total_ops = Arc::clone(&total_ops);
        let start_barrier = Arc::clone(&start_barrier);
        let finish_barrier = Arc::clone(&finish_barrier);
        handles.push(thread::spawn(move || {
            let mut latencies = Vec::with_capacity(workload.len());
            map.enter(tid);
            start_barrier.wait();

            for (key, operation) in workload {
                let start = Instant::now();
                match operation {
                    0 => {
                        let _ = black_box(map.get(&key));
                    }
                    1 => {
                        let _ = map.insert(key, key);
                    }
                    _ => {
                        let _ = map.remove(&key);
                    }
                }
                latencies.push(start.elapsed());
            }

            map.exit(tid);
            total_ops.fetch_add(ops_per_thread, Ordering::Relaxed);
            finish_barrier.wait();
            latencies
        }));
    }

    // Start before releasing workers so the first operations cannot run
    // outside the measured interval due to scheduler timing.
    let started = Instant::now();
    start_barrier.wait();
    finish_barrier.wait();
    let elapsed = started.elapsed();

    let mut all_latencies = Vec::new();
    for h in handles {
        all_latencies.extend(h.join().unwrap());
    }

    // Opportunistic reclaim is maintenance, not part of the measured workload.
    map.enter(0);
    map.exit(0);
    let _ = map.try_advance_and_reclaim();

    (total_ops.load(Ordering::Relaxed), all_latencies, elapsed)
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn bench_contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("contention");
    group.sample_size(20);

    // (threads, read_pct, key_space). Each thread count/read ratio is
    // measured against both a broad key space and a deliberately hot 64-key set.
    let configs = [
        (4, 95u8, KEY_SPACE),
        (4, 50, KEY_SPACE),
        (8, 95, KEY_SPACE),
        (8, 50, KEY_SPACE),
        (16, 95, KEY_SPACE),
        (16, 50, KEY_SPACE),
        (4, 95, HOT_KEY_SPACE),
        (4, 50, HOT_KEY_SPACE),
        (8, 95, HOT_KEY_SPACE),
        (8, 50, HOT_KEY_SPACE),
        (16, 95, HOT_KEY_SPACE),
        (16, 50, HOT_KEY_SPACE),
    ];

    for &(threads, read_pct, key_space) in &configs {
        let ops_per_thread = 50_000u64;
        let id = BenchmarkId::new(format!("t{}_r{}_keys{}", threads, read_pct, key_space), "");

        group.throughput(Throughput::Elements(threads as u64 * ops_per_thread));
        group.bench_function(id, |b| {
            // Measure elapsed workload time only. Sorting latency samples and
            // printing diagnostics must not contaminate Criterion's throughput.
            b.iter_custom(|iters| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iters {
                    let (ops, mut lats, workload_elapsed) =
                        run_workload(threads, read_pct, ops_per_thread, key_space);
                    elapsed += workload_elapsed;

                    lats.sort_unstable();
                    let p50 = percentile(&lats, 0.50);
                    let p99 = percentile(&lats, 0.99);
                    let p999 = percentile(&lats, 0.999);
                    eprintln!(
                        "  threads={} read%={}  ops={}  p50={:?}  p99={:?}  p99.9={:?}",
                        threads, read_pct, ops, p50, p99, p999
                    );
                    black_box((ops, p50, p99, p999));
                }
                elapsed
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_contention);
criterion_main!(benches);
