use criterion::{criterion_group, criterion_main, Criterion};
use dashmap::DashMap;
use epoch_map::EpochMap;
use std::hint::black_box;
use std::sync::Arc;
use std::thread;

const CAP: usize = 1 << 12; // 4096: keep all inline maps within small runner stacks // 131072 slots
const OPS: usize = 4_000; // Keep the distinct-key workload within fixed capacity // load factor ~0.38, the table never fills
const THREADS: usize = 4;

fn bench_hot_key(c: &mut Criterion) {
    let mut group = c.benchmark_group("hot_key_contention");
    let epoch_read = Arc::new(EpochMap::<u64, u64, CAP>::new());
    epoch_read.insert(0, 0);
    let dash_read = Arc::new(DashMap::<u64, u64>::with_capacity(CAP));
    dash_read.insert(0, 0);

    group.bench_function("epoch-map-read", |b| {
        b.iter(|| {
            let mut handles = Vec::with_capacity(THREADS);
            for _ in 0..THREADS {
                let map = Arc::clone(&epoch_read);
                handles.push(thread::spawn(move || {
                    for _ in 0..OPS / THREADS {
                        black_box(map.get(&0));
                    }
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });
    });

    group.bench_function("dashmap-read", |b| {
        b.iter(|| {
            let mut handles = Vec::with_capacity(THREADS);
            for _ in 0..THREADS {
                let map = Arc::clone(&dash_read);
                handles.push(thread::spawn(move || {
                    for _ in 0..OPS / THREADS {
                        black_box(map.get(&0));
                    }
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });
    });

    let epoch_write = Arc::new(EpochMap::<u64, u64, CAP>::new());
    epoch_write.insert(0, 0);
    let dash_write = Arc::new(DashMap::<u64, u64>::with_capacity(CAP));
    dash_write.insert(0, 0);

    group.bench_function("epoch-map-hot-write", |b| {
        b.iter(|| {
            let mut handles = Vec::with_capacity(THREADS);
            for tid in 0..THREADS {
                let map = Arc::clone(&epoch_write);
                handles.push(thread::spawn(move || {
                    for _ in 0..OPS / THREADS {
                        map.insert(0, tid as u64);
                        black_box(map.get(&0));
                    }
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });
    });

    group.bench_function("dashmap-hot-write", |b| {
        b.iter(|| {
            let mut handles = Vec::with_capacity(THREADS);
            for tid in 0..THREADS {
                let map = Arc::clone(&dash_write);
                handles.push(thread::spawn(move || {
                    for _ in 0..OPS / THREADS {
                        map.insert(0, tid as u64);
                        black_box(map.get(&0));
                    }
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });
    });

    group.finish();
}

fn bench_concurrent(c: &mut Criterion) {
    let mut group = c.benchmark_group("u64_u64_concurrent");

    group.bench_function("epoch-map", |b| {
        b.iter(|| {
            let map = Arc::new(EpochMap::<u64, u64, CAP>::new());
            let mut handles = vec![];
            for tid in 0..THREADS {
                let m = map.clone();
                handles.push(thread::spawn(move || {
                    m.enter(tid);
                    for i in 0..OPS / THREADS {
                        let k = (tid as u64 * 1_000_000) + i as u64;
                        m.insert(k, k);
                        black_box(m.get(&k));
                    }
                    m.exit(tid);
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
    });

    group.bench_function("dashmap", |b| {
        b.iter(|| {
            let map = Arc::new(DashMap::<u64, u64>::with_capacity(CAP));
            let mut handles = vec![];
            for tid in 0..THREADS {
                let m = map.clone();
                handles.push(thread::spawn(move || {
                    for i in 0..OPS / THREADS {
                        let k = (tid as u64 * 1_000_000) + i as u64;
                        m.insert(k, k);
                        black_box(m.get(&k));
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
    });

    group.finish();
}

criterion_group!(benches, bench_concurrent, bench_hot_key);
criterion_main!(benches);
