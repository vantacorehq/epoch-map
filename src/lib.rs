//! # epoch-map
//!
//! Fixed-capacity concurrent hash map with atomic slot ownership and quiescent-state reclamation.
//!
//! Designed for high-throughput, low-latency concurrent workloads where capacity is known
//! in advance (caches, arenas, session tables, in-process indexes).
//!
//! ## Highlights
//!
//! - **100% safe Rust**, `no_std` + `alloc` (optional `std` feature for convenience).
//! - Zero runtime dependencies.
//! - Table allocated **once** in `new()`; no further allocations on the hot path.
//! - Shared per-slot reader pins, exclusive BUSY writers, and sharded insertion gates.
//! - Keys & values are machine words (implement [`Word`]).
//! - Open addressing + linear probing, power-of-two capacity.
//! - Quiescent-state reclamation of tombstones keeps probe chains correct.
//!
//! ## Quick start
//!
//! ```rust
//! use epoch_map::EpochMap;
//!
//! let map = EpochMap::<u64, u64, 1024>::new();
//! map.enter(0);
//! assert_eq!(map.insert(1, 100), None);
//! assert_eq!(map.get(&1), Some(100));
//! assert_eq!(map.get_or_insert_with(2, || 200), 200);
//! assert_eq!(map.remove(&1), Some(100));
//! map.exit(0);
//! let _ = map.try_advance_and_reclaim(); // free tombstones when quiescent
//! ```
//!
//! ## Thread protocol
//!
//! Call [`enter`](EpochMap::enter) / [`exit`](EpochMap::exit) around batches of operations
//! when you also call [`try_advance_and_reclaim`](EpochMap::try_advance_and_reclaim).
//! Each thread needs a distinct `tid < MAX_THREADS`.
//!
//! ## Safety model
//!
//! - Slot states form a monotonic lifecycle: EMPTY → BUSY → OCCUPIED → TOMBSTONE → EMPTY.
//! - A slot key is written only while its state is BUSY; remove preserves the key and changes state to TOMBSTONE.
//! - Reclamation of a tombstone is allowed only when the next slot is EMPTY and every
//!   thread is quiescent (no active `enter`). This preserves linear probing chains.
//! - Operations may spin while a conflicting slot is BUSY; this is not a lock-free progress guarantee.
//!
//! ## Reclamation protocol
//!
//! Every map operation participates in an internal operation gate, so
//! reclamation cannot race with lookups or mutations even without explicit
//! thread registration. The enter/exit API remains available to pin a
//! multi-operation batch against reclamation.
//!
//! ## Memory ordering
//!
//! All atomics use the weakest ordering that still provides the required happens-before
//! edges. See inline comments on every atomic operation for the justification.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::boxed::Box;
use core::fmt;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

const EMPTY: u64 = 0;
const BUSY: u64 = 1;
const OCCUPIED: u64 = 2;
const TOMBSTONE: u64 = 3;

/// Maximum number of concurrent thread ids for the epoch protocol.
pub const MAX_THREADS: usize = 128;
const INSERT_SHARDS: usize = 64;

mod sealed {
    pub trait Sealed {}
}

/// Built-in machine-word types that round-trip through `u64` losslessly.
/// This trait is sealed so external implementations cannot violate map invariants.
#[allow(private_bounds)]
pub trait Word: sealed::Sealed + Copy + Eq + Send + Sync {
    fn to_word(self) -> u64;
    fn from_word(w: u64) -> Self;
}

macro_rules! impl_word {
    ($($t:ty),*) => {$(
        impl sealed::Sealed for $t {}
        impl Word for $t {
            #[inline] fn to_word(self) -> u64 { self as u64 }
            #[inline] fn from_word(w: u64) -> Self { w as $t }
        }
    )*};
}
impl_word!(u8, u16, u32, u64, usize, i8, i16, i32, i64, isize);

impl sealed::Sealed for bool {}
impl Word for bool {
    #[inline]
    fn to_word(self) -> u64 {
        self as u64
    }
    #[inline]
    fn from_word(w: u64) -> Self {
        w != 0
    }
}

/// Returned when the table has no free slot for a new key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapFull;

/// Returned when a whole-table operation cannot acquire a quiescent map.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapBusy;

impl fmt::Display for MapBusy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EpochMap has active operations or pinned batches")
    }
}

impl fmt::Display for MapFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EpochMap is full")
    }
}

/// Cache-line isolation for independently contended atomics.
#[repr(align(64))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> core::ops::Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[repr(align(64))]
struct Slot {
    state: AtomicU64,
    readers: AtomicUsize,
    key: AtomicU64,
    value: AtomicU64,
}

impl Slot {
    #[inline]
    fn new() -> Self {
        Slot {
            state: AtomicU64::new(EMPTY),
            readers: AtomicUsize::new(0),
            key: AtomicU64::new(0),
            value: AtomicU64::new(0),
        }
    }
}

/// Fixed-capacity concurrent hash map.
///
/// `N` must be a power of two. Load factor should stay comfortably below 1.0
/// because tombstones also occupy slots until reclaimed.
struct OperationGuard<'a> {
    active: &'a AtomicUsize,
}

impl Drop for OperationGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ReadGuard<'a>(&'a AtomicUsize);

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct InsertGuard<'a>(&'a AtomicBool);

impl Drop for InsertGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct BusyGuard<'a> {
    slot: &'a Slot,
    restore: u64,
}

impl<'a> BusyGuard<'a> {
    #[inline]
    fn new(slot: &'a Slot, restore: u64) -> Self {
        // BUSY and reader-count operations are SeqCst: this orders the two
        // atomics into one handshake. New readers must observe BUSY; readers
        // that passed the recheck must drain before the writer touches data.
        while slot.readers.load(Ordering::SeqCst) != 0 {
            core::hint::spin_loop();
        }
        Self { slot, restore }
    }
}

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.slot.state.store(self.restore, Ordering::SeqCst);
    }
}

pub struct EpochMap<K, V, const N: usize> {
    slots: Box<[Slot]>,
    epoch_global: CachePadded<AtomicU64>,
    epoch_locals: [CachePadded<AtomicU64>; MAX_THREADS],
    reclaiming: CachePadded<AtomicBool>,
    insert_locks: [CachePadded<AtomicBool>; INSERT_SHARDS],
    active_ops: CachePadded<AtomicUsize>,
    retired_count: CachePadded<AtomicUsize>,
    live_count: CachePadded<AtomicUsize>,
    _marker: PhantomData<fn() -> (K, V)>,
}

/// RAII registration for a multi-operation batch.
///
/// Dropping the guard marks its thread slot quiescent, including during
/// unwinding. A thread ID must not be used by two live guards at once.
#[must_use = "dropping the guard marks this thread quiescent"]
pub struct EpochGuard<'a, K: Word, V: Word, const N: usize> {
    map: &'a EpochMap<K, V, N>,
    tid: usize,
}

impl<K: Word, V: Word, const N: usize> Drop for EpochGuard<'_, K, V, N> {
    fn drop(&mut self) {
        self.map.exit(self.tid);
    }
}

#[inline]
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

impl<K: Word, V: Word, const N: usize> Default for EpochMap<K, V, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Word, V: Word, const N: usize> EpochMap<K, V, N> {
    /// Creates an empty map. Panics if `N` is not a power of two.
    pub fn new() -> Self {
        assert!(
            N.is_power_of_two() && N > 0,
            "capacity must be a power of two"
        );
        let slots: Box<[Slot]> = (0..N).map(|_| Slot::new()).collect();
        Self {
            slots,
            epoch_global: CachePadded::new(AtomicU64::new(1)),
            epoch_locals: core::array::from_fn(|_| CachePadded::new(AtomicU64::new(0))),
            reclaiming: CachePadded::new(AtomicBool::new(false)),
            insert_locks: core::array::from_fn(|_| CachePadded::new(AtomicBool::new(false))),
            active_ops: CachePadded::new(AtomicUsize::new(0)),
            retired_count: CachePadded::new(AtomicUsize::new(0)),
            live_count: CachePadded::new(AtomicUsize::new(0)),
            _marker: PhantomData,
        }
    }

    pub const fn capacity(&self) -> usize {
        N
    }

    /// Enter an operation critical section that excludes tombstone reclamation.
    #[inline]
    fn begin_operation(&self) -> OperationGuard<'_> {
        loop {
            while self.reclaiming.load(Ordering::SeqCst) {
                core::hint::spin_loop();
            }
            self.active_ops.fetch_add(1, Ordering::SeqCst);
            if !self.reclaiming.load(Ordering::SeqCst) {
                return OperationGuard {
                    active: &self.active_ops,
                };
            }
            self.active_ops.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[inline]
    fn start(key: u64) -> usize {
        (mix(key) as usize) & (N - 1)
    }

    // Serialize probe-and-publish for keys with the same initial bucket.
    // This prevents duplicate keys when a concurrent remove creates a
    // tombstone after another inserter has already passed that slot.
    #[inline]
    fn begin_insert(&self, key: u64) -> InsertGuard<'_> {
        let lock = &self.insert_locks[Self::start(key) % INSERT_SHARDS];
        while lock
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            core::hint::spin_loop();
        }
        InsertGuard(lock)
    }

    /// Publish that this thread is active in the current epoch.
    ///
    /// Must be paired with [`exit`]. Distinct `tid`s are required.
    ///
    /// # Panics
    /// Panics if `tid` is out of range or already registered by a live batch.
    pub fn enter(&self, tid: usize) {
        assert!(tid < MAX_THREADS, "thread id must be below MAX_THREADS");
        loop {
            // SeqCst on reclaiming: full barrier so we never enter while a
            // reclaimer is between the quiescence check and the state stores.
            while self.reclaiming.load(Ordering::SeqCst) {
                core::hint::spin_loop();
            }
            // The SeqCst epoch load and registration CAS establish a total
            // order with the reclaimer's observation of all local epochs.
            let g = self.epoch_global.load(Ordering::SeqCst);
            // Zero is the quiescent sentinel. Keep registration nonzero even
            // if the global epoch eventually wraps around.
            let marker = g.max(1);
            if self.epoch_locals[tid]
                .compare_exchange(0, marker, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                panic!("thread id is already registered by a live batch");
            }
            if !self.reclaiming.load(Ordering::SeqCst) {
                return;
            }
            // Lost the race with a reclaimer; clear and retry. The CAS above
            // also prevents a second guard from being silently overwritten.
            self.epoch_locals[tid].store(0, Ordering::SeqCst);
        }
    }

    /// Mark this thread quiescent.
    pub fn exit(&self, tid: usize) {
        assert!(tid < MAX_THREADS, "thread id must be below MAX_THREADS");
        // SeqCst: the store must be visible to any subsequent reclaimer
        // that loads all local epochs under SeqCst.
        self.epoch_locals[tid].store(0, Ordering::SeqCst);
    }

    /// Register a multi-operation batch and automatically unregister on drop.
    ///
    /// Prefer this guard over manual enter / exit when a batch can return early
    /// or unwind. The same tid must not be used by overlapping guards; doing so
    /// panics.
    pub fn pin(&self, tid: usize) -> EpochGuard<'_, K, V, N> {
        self.enter(tid);
        EpochGuard { map: self, tid }
    }

    pub fn epoch(&self) -> u64 {
        // Acquire is enough for a plain observation; no release side needed.
        self.epoch_global.load(Ordering::Acquire)
    }

    /// Advance the global epoch and reclaim tombstones that are no longer
    /// reachable by any probe sequence, but only when every thread is
    /// quiescent. Returns the number of slots freed.
    pub fn try_advance_and_reclaim(&self) -> usize {
        // SeqCst on the reclaiming flag: exclusive ownership of the reclaim
        // critical section and a total order with operation/epoch admission.
        if self
            .reclaiming
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return 0;
        }

        // Do not wait for user code while holding the global gate. If an operation
        // was already in flight, release the gate and let the caller retry later.
        if self.active_ops.load(Ordering::SeqCst) != 0 {
            self.reclaiming.store(false, Ordering::SeqCst);
            return 0;
        }

        // Explicit enter/exit guards can protect a multi-operation batch.
        if self
            .epoch_locals
            .iter()
            .any(|l| l.load(Ordering::SeqCst) != 0)
        {
            self.reclaiming.store(false, Ordering::SeqCst);
            return 0;
        }

        let mut freed = 0usize;
        let no_live_slots = self.slots.iter().all(|slot| {
            let state = slot.state.load(Ordering::Acquire);
            state != OCCUPIED && state != BUSY
        });
        if no_live_slots {
            for slot in &self.slots {
                if slot
                    .state
                    .compare_exchange(TOMBSTONE, EMPTY, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    freed += 1;
                }
            }
        }
        loop {
            let mut changed = false;
            for i in (0..N).rev() {
                let slot = &self.slots[i];
                // Acquire on state: see the Release that published TOMBSTONE
                // (or EMPTY) from a concurrent remove / previous reclaim.
                if slot.state.load(Ordering::Acquire) == TOMBSTONE
                    && self.slots[(i + 1) & (N - 1)].state.load(Ordering::Acquire) == EMPTY
                {
                    // Release: subsequent probes must observe EMPTY.
                    slot.state.store(EMPTY, Ordering::SeqCst);
                    freed += 1;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        if freed > 0 {
            // Relaxed: pure counter, no synchronisation required.
            self.retired_count.fetch_sub(freed, Ordering::Relaxed);
        }
        // AcqRel: publish the new epoch so future enter() calls observe it.
        self.epoch_global.fetch_add(1, Ordering::AcqRel);
        self.reclaiming.store(false, Ordering::Release);
        freed
    }

    /// Clear every slot when the map is fully quiescent.
    ///
    /// This is a non-blocking whole-table operation: it returns an error
    /// if another operation or an explicit pin / enter batch is active.
    /// On success, all keys, values, tombstones and counters are reset, and
    /// the same allocation is ready for reuse. No memory is allocated.
    pub fn try_clear(&self) -> Result<(), MapBusy> {
        if self
            .reclaiming
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(MapBusy);
        }

        let busy = self.active_ops.load(Ordering::SeqCst) != 0
            || self
                .epoch_locals
                .iter()
                .any(|local| local.load(Ordering::SeqCst) != 0);
        if busy {
            self.reclaiming.store(false, Ordering::SeqCst);
            return Err(MapBusy);
        }

        for slot in &self.slots {
            slot.key.store(0, Ordering::Relaxed);
            slot.value.store(0, Ordering::Relaxed);
            slot.readers.store(0, Ordering::Relaxed);
            slot.state.store(EMPTY, Ordering::SeqCst);
        }
        self.live_count.store(0, Ordering::Relaxed);
        self.retired_count.store(0, Ordering::Relaxed);
        self.epoch_global.fetch_add(1, Ordering::AcqRel);
        self.reclaiming.store(false, Ordering::Release);
        Ok(())
    }

    fn occupy_tombstone(&self, idx: usize, key: u64, value: u64) -> bool {
        let slot = &self.slots[idx];
        if slot
            .state
            .compare_exchange(TOMBSTONE, BUSY, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        slot.key.store(key, Ordering::Relaxed);
        slot.value.store(value, Ordering::Relaxed);
        slot.state.store(OCCUPIED, Ordering::SeqCst);
        self.retired_count.fetch_sub(1, Ordering::Relaxed);
        self.live_count.fetch_add(1, Ordering::Relaxed);
        true
    }

    pub fn insert(&self, key: K, value: V) -> Option<V> {
        self.try_insert(key, value).expect("EpochMap is full")
    }

    pub fn try_insert(&self, key: K, value: V) -> Result<Option<V>, MapFull> {
        let _operation = self.begin_operation();
        let kw = key.to_word();
        let _insert = self.begin_insert(kw);
        let vw = value.to_word();
        let start = Self::start(kw);

        'retry: loop {
            let mut first_tombstone = None;
            for probe in 0..N {
                let idx = (start + probe) & (N - 1);
                let slot = &self.slots[idx];
                loop {
                    match slot.state.load(Ordering::Acquire) {
                        EMPTY => {
                            if let Some(tombstone) = first_tombstone {
                                if self.occupy_tombstone(tombstone, kw, vw) {
                                    return Ok(None);
                                }
                                continue 'retry;
                            }
                            if slot
                                .state
                                .compare_exchange(EMPTY, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                                .is_ok()
                            {
                                slot.key.store(kw, Ordering::Relaxed);
                                slot.value.store(vw, Ordering::Relaxed);
                                slot.state.store(OCCUPIED, Ordering::SeqCst);
                                self.live_count.fetch_add(1, Ordering::Relaxed);
                                return Ok(None);
                            }
                        }
                        BUSY => core::hint::spin_loop(),
                        OCCUPIED => {
                            if slot.key.load(Ordering::Relaxed) == kw {
                                if slot
                                    .state
                                    .compare_exchange(
                                        OCCUPIED,
                                        BUSY,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    )
                                    .is_ok()
                                {
                                    let guard = BusyGuard::new(slot, OCCUPIED);
                                    if slot.key.load(Ordering::Relaxed) != kw {
                                        drop(guard);
                                        continue 'retry;
                                    }
                                    let old = slot.value.load(Ordering::Relaxed);
                                    slot.value.store(vw, Ordering::Relaxed);
                                    drop(guard);
                                    return Ok(Some(V::from_word(old)));
                                }
                                continue;
                            }
                            break;
                        }
                        TOMBSTONE => {
                            if slot.key.load(Ordering::Relaxed) == kw {
                                if slot
                                    .state
                                    .compare_exchange(
                                        TOMBSTONE,
                                        BUSY,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    )
                                    .is_ok()
                                {
                                    let mut guard = BusyGuard::new(slot, TOMBSTONE);
                                    if slot.key.load(Ordering::Relaxed) != kw {
                                        drop(guard);
                                        continue 'retry;
                                    }
                                    slot.value.store(vw, Ordering::Relaxed);
                                    guard.restore = OCCUPIED;
                                    drop(guard);
                                    self.retired_count.fetch_sub(1, Ordering::Relaxed);
                                    self.live_count.fetch_add(1, Ordering::Relaxed);
                                    return Ok(None);
                                }
                                continue;
                            }
                            first_tombstone.get_or_insert(idx);
                            break;
                        }
                        _ => unreachable!("invalid slot state"),
                    }
                }
            }
            if let Some(tombstone) = first_tombstone {
                if self.occupy_tombstone(tombstone, kw, vw) {
                    return Ok(None);
                }
                continue 'retry;
            }
            return Err(MapFull);
        }
    }

    #[inline]
    fn get_inner(&self, kw: u64) -> Option<V> {
        let start = Self::start(kw);
        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            loop {
                match slot.state.load(Ordering::Acquire) {
                    EMPTY => return None,
                    BUSY => core::hint::spin_loop(),
                    OCCUPIED => {
                        if slot.key.load(Ordering::Relaxed) != kw {
                            break;
                        }
                        slot.readers.fetch_add(1, Ordering::SeqCst);
                        let guard = ReadGuard(&slot.readers);
                        if slot.state.load(Ordering::SeqCst) != OCCUPIED {
                            drop(guard);
                            continue;
                        }
                        let slot_key = slot.key.load(Ordering::Relaxed);
                        let value = slot.value.load(Ordering::Relaxed);
                        drop(guard);
                        if slot_key == kw {
                            return Some(V::from_word(value));
                        }
                        break;
                    }
                    _ => {
                        if slot.key.load(Ordering::Relaxed) == kw {
                            return None;
                        }
                        break;
                    }
                }
            }
        }
        None
    }

    /// Looks up one key while holding the operation gate.
    #[inline]
    pub fn get(&self, key: &K) -> Option<V> {
        let _operation = self.begin_operation();
        self.get_inner(key.to_word())
    }

    /// Looks up a batch under one operation-gate admission.
    ///
    /// This amortizes global reclamation-gate traffic across the batch.
    /// Output must have the same length as keys; each output element is
    /// overwritten with the corresponding lookup result. No allocation occurs.
    ///
    /// The batch is protected from reclamation as a whole, but lookups are
    /// individually concurrent and do not form an atomic snapshot.
    ///
    /// # Panics
    /// Panics if output.len() != keys.len().
    pub fn get_many_into(&self, keys: &[K], output: &mut [Option<V>]) {
        assert_eq!(keys.len(), output.len(), "keys/output length mismatch");
        let _operation = self.begin_operation();
        for (key, result) in keys.iter().zip(output.iter_mut()) {
            *result = self.get_inner(key.to_word());
        }
    }

    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Return the existing value or insert the supplied value without replacing a
    /// value concurrently inserted by another thread. Panics if the table is full.
    pub fn get_or_insert(&self, key: K, value: V) -> V {
        self.try_get_or_insert(key, value)
            .expect("EpochMap is full")
    }

    /// Fallible form of [`get_or_insert`](Self::get_or_insert).
    pub fn try_get_or_insert(&self, key: K, value: V) -> Result<V, MapFull> {
        if let Some(existing) = self.get(&key) {
            return Ok(existing);
        }
        self.try_insert_if_absent(key, value)
    }

    /// Calls `f` only if the key is initially absent. A concurrent insertion may
    /// win after the initial lookup, in which case the computed value is discarded.
    /// Panics if the table is full.
    pub fn get_or_insert_with<F>(&self, key: K, f: F) -> V
    where
        F: FnOnce() -> V,
    {
        self.try_get_or_insert_with(key, f)
            .expect("EpochMap is full")
    }

    /// Fallible form of [`get_or_insert_with`](Self::get_or_insert_with).
    pub fn try_get_or_insert_with<F>(&self, key: K, f: F) -> Result<V, MapFull>
    where
        F: FnOnce() -> V,
    {
        if let Some(existing) = self.get(&key) {
            return Ok(existing);
        }
        self.try_insert_if_absent(key, f())
    }

    fn try_insert_if_absent(&self, key: K, value: V) -> Result<V, MapFull> {
        let _operation = self.begin_operation();
        let kw = key.to_word();
        let _insert = self.begin_insert(kw);
        let vw = value.to_word();
        let start = Self::start(kw);

        'retry: loop {
            let mut first_tombstone = None;
            for probe in 0..N {
                let idx = (start + probe) & (N - 1);
                let slot = &self.slots[idx];
                loop {
                    match slot.state.load(Ordering::Acquire) {
                        EMPTY => {
                            if let Some(tombstone) = first_tombstone {
                                if self.occupy_tombstone(tombstone, kw, vw) {
                                    return Ok(value);
                                }
                                continue 'retry;
                            }
                            if slot
                                .state
                                .compare_exchange(EMPTY, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                                .is_ok()
                            {
                                slot.key.store(kw, Ordering::Relaxed);
                                slot.value.store(vw, Ordering::Relaxed);
                                slot.state.store(OCCUPIED, Ordering::SeqCst);
                                self.live_count.fetch_add(1, Ordering::Relaxed);
                                return Ok(value);
                            }
                        }
                        BUSY => core::hint::spin_loop(),
                        OCCUPIED => {
                            if slot.key.load(Ordering::Relaxed) == kw {
                                slot.readers.fetch_add(1, Ordering::SeqCst);
                                let guard = ReadGuard(&slot.readers);
                                // Match the SeqCst reader-count/state handshake used by writers.
                                if slot.state.load(Ordering::SeqCst) != OCCUPIED {
                                    drop(guard);
                                    continue;
                                }
                                let slot_key = slot.key.load(Ordering::Relaxed);
                                let existing = slot.value.load(Ordering::Relaxed);
                                drop(guard);
                                if slot_key == kw {
                                    return Ok(V::from_word(existing));
                                }
                                continue 'retry;
                            }
                            break;
                        }
                        TOMBSTONE => {
                            if slot.key.load(Ordering::Relaxed) == kw {
                                if slot
                                    .state
                                    .compare_exchange(
                                        TOMBSTONE,
                                        BUSY,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    )
                                    .is_ok()
                                {
                                    let mut guard = BusyGuard::new(slot, TOMBSTONE);
                                    if slot.key.load(Ordering::Relaxed) != kw {
                                        drop(guard);
                                        continue 'retry;
                                    }
                                    slot.value.store(vw, Ordering::Relaxed);
                                    guard.restore = OCCUPIED;
                                    drop(guard);
                                    self.retired_count.fetch_sub(1, Ordering::Relaxed);
                                    self.live_count.fetch_add(1, Ordering::Relaxed);
                                    return Ok(value);
                                }
                                continue;
                            }
                            first_tombstone.get_or_insert(idx);
                            break;
                        }
                        _ => unreachable!("invalid slot state"),
                    }
                }
            }
            if let Some(tombstone) = first_tombstone {
                if self.occupy_tombstone(tombstone, kw, vw) {
                    return Ok(value);
                }
                continue 'retry;
            }
            return Err(MapFull);
        }
    }

    /// Update a value while exclusively owning its slot.
    ///
    /// The closure runs while the slot is BUSY and must not re-enter this map.
    /// If it panics, the slot
    /// is restored to OCCUPIED and the original value remains in place.
    pub fn update<F>(&self, key: &K, f: F) -> Option<V>
    where
        F: FnOnce(V) -> V,
    {
        let _operation = self.begin_operation();
        let kw = key.to_word();
        let start = Self::start(kw);
        let mut update = Some(f);

        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            loop {
                match slot.state.load(Ordering::Acquire) {
                    EMPTY => return None,
                    BUSY => core::hint::spin_loop(),
                    OCCUPIED => {
                        if slot.key.load(Ordering::Relaxed) != kw {
                            break;
                        }
                        if slot
                            .state
                            .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                            .is_err()
                        {
                            continue;
                        }
                        let guard = BusyGuard::new(slot, OCCUPIED);
                        if slot.key.load(Ordering::Relaxed) != kw {
                            drop(guard);
                            continue;
                        }
                        let old = V::from_word(slot.value.load(Ordering::Relaxed));
                        let new = update.take().expect("update closure used once")(old);
                        slot.value.store(new.to_word(), Ordering::Relaxed);
                        drop(guard);
                        return Some(new);
                    }
                    _ => {
                        if slot.key.load(Ordering::Relaxed) == kw {
                            return None;
                        }
                        break;
                    }
                }
            }
        }
        None
    }

    fn remove_inner(&self, key: &K) -> Option<V> {
        let kw = key.to_word();
        let start = Self::start(kw);

        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            loop {
                match slot.state.load(Ordering::Acquire) {
                    EMPTY => return None,
                    BUSY => core::hint::spin_loop(),
                    OCCUPIED => {
                        if slot.key.load(Ordering::Relaxed) != kw {
                            break;
                        }
                        if slot
                            .state
                            .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                            .is_err()
                        {
                            continue;
                        }
                        let guard = BusyGuard::new(slot, TOMBSTONE);
                        if slot.key.load(Ordering::Relaxed) != kw {
                            drop(guard);
                            continue;
                        }
                        let value = V::from_word(slot.value.load(Ordering::Relaxed));
                        self.retired_count.fetch_add(1, Ordering::Relaxed);
                        self.live_count.fetch_sub(1, Ordering::Relaxed);
                        drop(guard);
                        return Some(value);
                    }
                    _ => {
                        if slot.key.load(Ordering::Relaxed) == kw {
                            return None;
                        }
                        break;
                    }
                }
            }
        }
        None
    }

    /// Remove one key while holding the operation gate.
    #[inline]
    pub fn remove(&self, key: &K) -> Option<V> {
        let _operation = self.begin_operation();
        self.remove_inner(key)
    }

    /// Remove a batch under one operation-gate admission.
    ///
    /// This amortizes global reclamation-gate traffic across the batch.
    /// Output must have the same length as keys; each output element is
    /// overwritten with the value removed for the corresponding key.
    /// Duplicate keys remove the value only at their first occurrence.
    /// No allocation occurs.
    ///
    /// # Panics
    /// Panics if output.len() != keys.len().
    pub fn remove_many_into(&self, keys: &[K], output: &mut [Option<V>]) {
        assert_eq!(keys.len(), output.len(), "keys/output length mismatch");
        let _operation = self.begin_operation();
        for (key, result) in keys.iter().zip(output.iter_mut()) {
            *result = self.remove_inner(key);
        }
    }

    /// Remove a value only when the predicate accepts it.
    ///
    /// The predicate runs while the slot is BUSY and must not re-enter this map.
    /// A panic restores the slot without removing it.
    pub fn remove_if<F>(&self, key: &K, pred: F) -> Option<V>
    where
        F: FnOnce(&V) -> bool,
    {
        let _operation = self.begin_operation();
        let kw = key.to_word();
        let start = Self::start(kw);
        let mut predicate = Some(pred);

        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            loop {
                match slot.state.load(Ordering::Acquire) {
                    EMPTY => return None,
                    BUSY => core::hint::spin_loop(),
                    OCCUPIED => {
                        if slot.key.load(Ordering::Relaxed) != kw {
                            break;
                        }
                        if slot
                            .state
                            .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                            .is_err()
                        {
                            continue;
                        }
                        let mut guard = BusyGuard::new(slot, OCCUPIED);
                        if slot.key.load(Ordering::Relaxed) != kw {
                            drop(guard);
                            continue;
                        }
                        let value = V::from_word(slot.value.load(Ordering::Relaxed));
                        if predicate.take().expect("predicate used once")(&value) {
                            self.retired_count.fetch_add(1, Ordering::Relaxed);
                            self.live_count.fetch_sub(1, Ordering::Relaxed);
                            guard.restore = TOMBSTONE;
                            drop(guard);
                            return Some(value);
                        }
                        drop(guard);
                        return None;
                    }
                    _ => {
                        if slot.key.load(Ordering::Relaxed) == kw {
                            return None;
                        }
                        break;
                    }
                }
            }
        }
        None
    }

    /// Approximate during concurrent mutations; exact after all operations quiesce.
    pub fn len(&self) -> usize {
        self.live_count.load(Ordering::Relaxed)
    }

    pub fn len_approx(&self) -> usize {
        self.slots
            .iter()
            .filter(|s| s.state.load(Ordering::Relaxed) == OCCUPIED)
            .count()
    }

    pub fn retired(&self) -> usize {
        self.retired_count.load(Ordering::Relaxed)
    }

    pub fn retired_approx(&self) -> usize {
        self.retired()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Approximate during concurrent mutations; includes both live slots and tombstones.
    pub fn load_factor(&self) -> f64 {
        let used = self.len() + self.retired();
        used as f64 / N as f64
    }
}

mod bounded;
pub use bounded::{InsertResult, LookupResult, RemoveResult};

#[cfg(test)]
mod tests;
