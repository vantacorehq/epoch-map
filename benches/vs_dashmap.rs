//! Apples-to-apples concurrent workload comparison with DashMap.
//!
//! Worker threads are created before each timed sample and released through
//! barriers. Thread creation and map construction are excluded from the
//! measured interval; both implementations execute the same operation counts.

use criterion::{criterion_group, criterion_main, Criterion};
use dashmap::DashMap;
use epoch_map::EpochMap;
use std::hint::black_box;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

const CAP: usize = 1 << 12; // 4096: keep all inline maps within small runner stacks
const OPS: usize = 4_000; // Keep the distinct-key workload within fixed capacity
const THREADS: usize = 4;

fn measure_parallel<F>(threads: usize, workload: F) -> Duration
where
    F: Fn(usize) + Sync,
{
    let start = Barrier::new(threads + 1);

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let start = &start;
            let workload = &workload;
            handles.push(scope.spawn(move || {
                start.wait();
                workload(tid);
            }));
        }

        let began = Instant::now();
        start.wait();
        for handle in handles {
            handle.join().expect("benchmark worker panicked");
        }
        began.elapsed()
    })
}

fn bench_hot_key(c: &mut Criterion) {
    let mut group = c.benchmark_group("hot_key_contention");

    let epoch_read = EpochMap::<u64, u64, CAP>::new();
    epoch_read.insert(0, 0);
    let dash_read = DashMap::<u64, u64>::with_capacity(CAP);
    dash_read.insert(0, 0);

    group.bench_function("epoch-map-read", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |_| {
                    for _ in 0..OPS / THREADS {
                        black_box(epoch_read.get(&0));
                    }
                });
            }
            elapsed
        });
    });

    group.bench_function("dashmap-read", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |_| {
                    for _ in 0..OPS / THREADS {
                        black_box(dash_read.get(&0));
                    }
                });
            }
            elapsed
        });
    });

    let epoch_write = EpochMap::<u64, u64, CAP>::new();
    epoch_write.insert(0, 0);
    let dash_write = DashMap::<u64, u64>::with_capacity(CAP);
    dash_write.insert(0, 0);

    group.bench_function("epoch-map-hot-write", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |tid| {
                    for _ in 0..OPS / THREADS {
                        black_box(epoch_write.insert(0, tid as u64));
                        black_box(epoch_write.get(&0));
                    }
                });
            }
            elapsed
        });
    });

    group.bench_function("dashmap-hot-write", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |tid| {
                    for _ in 0..OPS / THREADS {
                        dash_write.insert(0, tid as u64);
                        black_box(dash_write.get(&0));
                    }
                });
            }
            elapsed
        });
    });

    group.finish();
}

fn bench_concurrent(c: &mut Criterion) {
    let mut group = c.benchmark_group("u64_u64_concurrent");

    let epoch = EpochMap::<u64, u64, CAP>::new();
    let dash = DashMap::<u64, u64>::with_capacity(CAP);

    group.bench_function("epoch-map", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |tid| {
                    epoch.enter(tid);
                    for i in 0..OPS / THREADS {
                        let key = tid as u64 * 1_000_000 + i as u64;
                        black_box(epoch.insert(key, key));
                        black_box(epoch.get(&key));
                    }
                    epoch.exit(tid);
                });
            }
            elapsed
        });
    });

    group.bench_function("dashmap", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                elapsed += measure_parallel(THREADS, |tid| {
                    for i in 0..OPS / THREADS {
                        let key = tid as u64 * 1_000_000 + i as u64;
                        black_box(dash.insert(key, key));
                        black_box(dash.get(&key));
                    }
                });
            }
            elapsed
        });
    });

    group.finish();
}

criterion_group!(benches, bench_concurrent, bench_hot_key);
criterion_main!(benches);
