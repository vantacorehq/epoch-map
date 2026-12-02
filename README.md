<p align="center">
  <img src="banner.svg" alt="banner" width="100%">
</p>

# epoch-map

**Fixed-capacity concurrent hash map** with atomic slot ownership and quiescent-epoch reclamation.

High-performance, zero-dependency, `no_std` + `alloc` map for workloads where capacity is known up front (caches, session tables, in-process indexes, arenas).

## Design properties

- **100% safe Rust** — no `unsafe`, every slot is three atomics.
- **Zero runtime dependencies**.
- Table allocated **once**; hot path does no allocation.
- Atomic slot ownership for per-key mutation; no OS mutex or heap allocation on the hot path.
- Epoch-based reclamation keeps linear-probe chains correct.
- Atomic live/retired counters + load-factor helper.
- Capacity is any power-of-two; `MAX_THREADS = 128`.
- Designed for the storage layer that sits under payments and ledgers.

## Guarantees

| Property                    | Guarantee                                                                 |
|-----------------------------|---------------------------------------------------------------------------|
| Thread-safety               | Per-slot atomic ownership; conflicting operations may spin on `BUSY`. Not lock-free. |
| Memory safety               | 100 % safe Rust (`#![forbid(unsafe_code)]`). No data races.              |
| Linearizability             | Per-key mutations are serialized by an atomic slot-ownership state; reads may overlap a mutation and observe either adjacent value.    |
| Reclamation                 | Quiescent-epoch. Tombstones freed only when every thread is quiescent.   |
| Worst-case complexity       | O(N) probe (practically O(1) under moderate load factor).                |
| Allocation on hot path      | None after construction.                                                  |
| `no_std`                    | Fully supported (`default-features = false`).                            |

## API (high level)

```rust
use epoch_map::EpochMap;

let map = EpochMap::<u64, u64, 4096>::new();

map.enter(0);
map.insert(1, 100);
assert_eq!(map.get(&1), Some(100));
assert!(map.contains_key(&1));
assert_eq!(map.get_or_insert(2, 200), 200);
assert_eq!(map.get_or_insert_with(3, || 300), 300);
assert_eq!(map.update(&1, |v| v + 1), Some(101));
assert_eq!(map.remove_if(&2, |&v| v == 200), Some(200));
assert_eq!(map.len(), 2);
assert!(map.load_factor() < 1.0);
map.exit(0);

// Reclaim tombstones when all threads are quiescent
let freed = map.try_advance_and_reclaim();
```

`insert` panics on full table; `try_insert` returns `Err(MapFull)`.

## Semantics & safety

- Slot lifecycle: `EMPTY → BUSY → OCCUPIED → TOMBSTONE → EMPTY`.
- A key is written into a slot exactly once. `remove` only changes state to tombstone; re-insert of the same key revives that slot.
- Tombstones of *other* keys are not reused until `try_advance_and_reclaim` runs under full quiescence. Keep load factor well below 1.0.
- Reclamation walks backwards and only frees a tombstone when the next slot is `EMPTY`, preserving probe sequences.
- Every public lookup and mutation enters an internal operation gate; reclamation waits for in-flight operations. `enter`/`exit` are optional and let callers pin a multi-operation batch against reclamation.

## Memory ordering

All atomics use the weakest ordering that still provides the required happens-before edges. Every load/store/CAS is annotated in the source with a short justification (Acquire / Release / AcqRel / SeqCst / Relaxed).

## Build & test

```bash
cargo test --release --lib
cargo test --no-default-features          # pure no_std
cargo miri test --lib                     # Stacked Borrows + provenance
cargo bench --bench contention            # high-contention throughput + p99/p99.9
```


## Benchmarks

Performance depends on key distribution, load factor, CPU architecture, and contention. Use the included Criterion benchmarks to measure the target machine; no universal throughput figure is claimed.

## License

MIT
