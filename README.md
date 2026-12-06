<p align="center">
  <img src="banner.svg" alt="banner" width="100%">
</p>

# epoch-map

**Fixed-capacity concurrent hash map** with atomic slot ownership and quiescent-state reclamation.

Zero-dependency, `no_std` + `alloc` map for workloads where capacity is known up front (caches, session tables, in-process indexes, arenas).

## Design properties

- **100% safe Rust** — no `unsafe`; each slot uses four atomic words for state, reader pins, key and value.
- **Zero runtime dependencies**.
- Table allocated **once**; hot path does no allocation.
- Atomic slot ownership for per-key mutation; no OS mutex or heap allocation on the hot path.
- Reuses tombstones after probing the remainder of a key's chain, avoiding duplicate keys without requiring a global reclaim pass.
- Quiescent-state reclamation clears tombstones that can safely become empty.
- Atomic live/retired counters + load-factor helper.
- Capacity is any power-of-two; `MAX_THREADS = 128`.
- Designed for the storage layer that sits under payments and ledgers.

## Guarantees

| Property                    | Guarantee                                                                 |
|-----------------------------|---------------------------------------------------------------------------|
| Thread-safety               | Per-slot atomic ownership; conflicting operations may spin on `BUSY`. Not lock-free. |
| Memory safety               | 100 % safe Rust (`#![forbid(unsafe_code)]`). No data races.              |
| Linearizability             | Readers pin a slot through a shared-reader counter; writers publish BUSY and wait for existing readers to drain. Multiple readers can inspect the same slot concurrently without mixing keys and values across reuse. Insertions also use 64 sharded probe gates keyed by the initial bucket, preventing duplicate same-key publication while allowing unrelated buckets to proceed independently.    |
| Reclamation                 | Global quiescent-state gate; reclamation returns immediately if any operation or registered batch is active.   |
| Worst-case complexity       | O(N) probe (practically O(1) under moderate load factor).                |
| Allocation on hot path      | None after construction.                                                  |
| `no_std`                    | Fully supported (`default-features = false`).                            |

## API (high level)

```rust
use epoch_map::EpochMap;

let map = EpochMap::<u64, u64, 4096>::new();

let pin = map.pin(0);
map.insert(1, 100);
assert_eq!(map.get(&1), Some(100));
assert!(map.contains_key(&1));
assert_eq!(map.get_or_insert(2, 200), 200);
assert_eq!(map.get_or_insert_with(3, || 300), 300);
assert_eq!(map.update(&1, |v| v + 1), Some(101));
assert_eq!(map.remove_if(&2, |&v| v == 200), Some(200));
assert_eq!(map.len(), 2);
assert!(map.load_factor() < 1.0);
drop(pin); // releases the batch registration, even on early return or panic

// Reclaim tombstones when all threads are quiescent
let freed = map.try_advance_and_reclaim();
```

`insert` and `get_or_insert` panic on a full table; `try_insert`, `try_get_or_insert`, and `try_get_or_insert_with` return `Err(MapFull)`. `Word` is sealed to built-in integer and boolean types.

## Semantics & safety

- Slot lifecycle: `EMPTY → BUSY → OCCUPIED → TOMBSTONE → EMPTY`.
- A slot's key is written only while the slot is owned in `BUSY`. `remove` preserves the key and changes the state to tombstone; re-inserting the same key revives that slot. A different key may reuse the first tombstone in its probe sequence only after the rest of that sequence has been searched, ruling out an existing copy of the key. This also works when the table has no empty slots.
- The reclaimer separately clears tombstones whose next slot is `EMPTY`, but only while all operations and registered batches are quiescent. Keep load factor well below 1.0.
- Reclamation walks backwards and only frees a tombstone when the next slot is `EMPTY`, preserving probe sequences.
- Every public lookup and mutation enters an internal operation gate. The reclaimer closes the gate and checks the active-operation count once; if any operation or registered batch is active, it reopens the gate and returns `0` rather than waiting for user code. During the bounded scan, new operations briefly spin. `pin(tid)` returns an RAII guard for a multi-operation batch; dropping it marks the slot quiescent even during unwinding. Each overlapping batch must use a distinct `tid` below `MAX_THREADS`; attempting to register an already-active id panics rather than silently clearing another guard. Manual `enter`/`exit` remains available for callers that manage registration themselves.

## Memory ordering

The reader-count/slot-state handshake uses `SeqCst` to establish one total order across both atomics. Slot publication uses Acquire/Release; values and approximate counters use Relaxed only where slot ownership or the documented approximation permits it. Critical ordering edges are explained beside the operations.

## Build & test

```bash
cargo test --release --lib
cargo test --no-default-features          # pure no_std
cargo miri test --lib                     # Stacked Borrows + provenance
cargo bench --bench contention            # high-contention throughput + p99/p99.9
```


## Benchmarks

The contention benchmark covers 4/8/16 threads and 95/50% read ratios against both a broad 16K-key space and a 64-key hot set. The DashMap comparison measures both diffuse insert/get traffic and a single hot key under concurrent reads and writes. This separates throughput under diffuse traffic from same-slot contention. Performance still depends on load factor and CPU architecture; no universal throughput figure is claimed.

## License

MIT
