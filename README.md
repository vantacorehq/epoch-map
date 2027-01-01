# epoch-map

  [![CI](https://github.com/vantacorehq/epoch-map/actions/workflows/ci.yml/badge.svg)](https://github.com/vantacorehq/epoch-map/actions/workflows/ci.yml)
  ![Rust 2021](https://img.shields.io/badge/Rust-2021-DEA584?logo=rust&logoColor=white)
  ![License: MIT](https://img.shields.io/badge/License-MIT-8A7BDA)
<p align="center">
  <img src="docs/architecture.svg" alt="Concurrent map lifecycle" width="100%">
</p>
A fixed-capacity concurrent hash map for Rust systems that need bounded storage and explicit reclamation.

`epoch-map` is a `no_std` + `alloc` map with no runtime dependencies. The table is allocated once; hot-path operations do not allocate. Slots and independently contended control atomics are isolated on 64-byte cache lines to reduce false sharing, trading a larger fixed memory footprint for less cache-line contention. The implementation uses safe Rust and forbids unsafe code.

## Design

Each slot coordinates its state, reader pins, key, and value through atomic words. Mutations claim slots, publish state transitions, and coordinate with active readers. Insertions use 64 sharded probe gates keyed by the initial bucket to prevent duplicate publication for the same key while allowing unrelated buckets to proceed independently.

```text
EMPTY -> BUSY -> OCCUPIED -> TOMBSTONE
  ^                              |
  +------- quiescent reclaim ----+
```

A tombstone is not immediately treated as empty. The rest of the key's probe sequence must be searched before reuse, preserving uniqueness even when the table has no empty slots.

## API

```rust
use epoch_map::EpochMap;

let map = EpochMap::<u64, u64, 4096>::new();
let pin = map.pin(0);

map.insert(1, 100);
assert_eq!(map.get(&1), Some(100));
assert!(map.contains_key(&1));
assert_eq!(map.get_or_insert(2, 200), 200);
assert_eq!(map.update(&1, |value| value + 1), Some(101));
assert_eq!(map.remove_if(&2, |&value| value == 200), Some(200));
assert_eq!(map.len(), 1);

drop(pin);
let reclaimed = map.try_advance_and_reclaim();
```

Use `try_insert`, `try_get_or_insert`, and `try_get_or_insert_with` when capacity exhaustion must be returned as `Err(MapFull)`. Convenience methods panic when the table is full. `Word` is sealed to built-in integer and boolean types.

## Model checking

The integration test `tests/loom_slot.rs` explores interleavings of the reader-pin / BUSY-writer handshake with Loom. It checks that a writer waits for pinned readers before mutating a slot value and that a reader rechecks slot state after acquiring its pin.

This is a bounded model of the synchronization protocol, not a formal proof of every production method or every possible execution. Production tests, stress tests, and memory-order review remain required.

## Concurrency and memory model

- Per-slot atomic ownership; conflicting operations may spin on `BUSY`. The implementation is not lock-free.
- Reader pins prevent slot reuse while a read is in progress.
- Slot-state and reader-count handshakes use `SeqCst`; publication uses Acquire/Release.
- Approximate counters use Relaxed ordering only where their documented semantics permit it.
- Reclamation closes the operation gate and proceeds only when operations and registered batches are quiescent. If activity remains, it returns immediately with zero reclaimed slots.
- `pin(tid)` is an RAII batch registration. Overlapping batches must use distinct ids below `MAX_THREADS`; duplicate active ids panic.
- Manual `enter` / `exit` registration is available when the caller manages the lifecycle directly.


## Bounded operations

The bounded API reports contention instead of spinning internally:

```rust
use epoch_map::{EpochMap, InsertResult, LookupResult, RemoveResult};

let map = EpochMap::<u64, u64, 1024>::new();
assert_eq!(map.try_insert_bounded(7, 91), InsertResult::Inserted);

match map.try_get_bounded(&7) {
    LookupResult::Found(value) => assert_eq!(value, 91),
    LookupResult::NotFound => unreachable!("key was inserted"),
    LookupResult::Busy => {
        // Apply an application-defined retry or overload policy.
    }
}

assert_eq!(map.try_insert_bounded(7, 92), InsertResult::Replaced(91));
assert_eq!(map.try_remove_bounded(&7), RemoveResult::Removed(92));
```

Each operation visits at most N slots and returns `Busy` when a slot, insertion
shard, reader registration, or reclamation transition is contended. `Full`
means the insertion completed its probe sequence without finding a reusable
slot. This bounds algorithmic attempts, not wall-clock latency; atomic operations
and scheduler preemption remain outside the map's control. Existing convenience
APIs retain their original blocking/spinning behavior.

## Whole-table reset

`try_clear()` provides a non-blocking reset for cache flushes and generation changes. It returns `Err(MapBusy)` while a map operation or explicit epoch batch is active. Once quiescent, it clears slot state and counters without reallocating the table.

## Capacity and complexity

- Capacity is a power of two; `MAX_THREADS = 128`.
- Expected probing is practical O(1) at moderate load factors; worst-case probing is O(N).
- No allocation occurs after construction.
- Keep the load factor comfortably below 1.0; reclamation is deliberately conservative.

## Verification

```bash
cargo test --release --lib
cargo test --no-default-features
cargo miri test --lib
cargo bench --bench contention
```

The contention benchmark covers 4, 8, and 16 threads, read/write mixes, a broad 16K-key space, and a 64-key hot set. DashMap comparisons include diffuse traffic and a single hot key. Results depend on CPU, compiler, and load factor; no universal throughput claim is made.

## License

See [LICENSE](LICENSE).


## Reproducible contention benchmarks

Run the deterministic workload locally with:

```bash
cargo bench --bench contention -- --noplot
```

Each worker uses a fixed, worker-specific PRNG seed; key selection and operation mix are generated before timing. The benchmark covers broad and hot key spaces, multiple thread counts, read/write mixes, throughput, and p50/p99/p99.9 operation latency. Criterion's machine-dependent measurements are not treated as portable performance claims.

The manually triggered **Reproducible contention benchmarks** workflow records the runner CPU model, topology, governor when exposed, process affinity, kernel, and Rust toolchain, then uploads the raw Criterion output as a 90-day artifact. Compare runs only when the recorded environments are materially equivalent.


Benchmark commands: `cargo bench --bench contention` and `cargo bench --bench vs_dashmap`. Reported throughput and p50/p99 latency are runner-specific; CI measurements are not universal performance claims.
