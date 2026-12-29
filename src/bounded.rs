//! Bounded-attempt lookup and insertion APIs.
//!
//! These methods do not spin on a contended slot, insertion shard, or
//! reclamation gate. They report contention so callers can apply their own
//! retry, fallback, or overload policy.

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::{EpochMap, Word, BUSY, EMPTY, OCCUPIED, TOMBSTONE};

/// Outcome of a bounded lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupResult<V> {
    /// The key was present and its value was read.
    Found(V),
    /// The probe sequence proves the key is absent.
    NotFound,
    /// The operation encountered reclamation or slot contention.
    Busy,
}

/// Outcome of a bounded insertion or replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertResult<V> {
    /// A new key was inserted.
    Inserted,
    /// An existing key was replaced; carries its previous value.
    Replaced(V),
    /// No reusable slot exists in the key's probe sequence.
    Full,
    /// A slot, insertion shard, or reclamation transition was contended.
    Busy,
}

/// Outcome of a bounded removal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveResult<V> {
    /// The key was removed and its previous value is returned.
    Removed(V),
    /// The probe sequence proves the key is absent.
    NotFound,
    /// A slot or reclamation transition was contended.
    Busy,
}

struct Operation<'a>(&'a AtomicUsize);

impl Drop for Operation<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct InsertLock<'a>(&'a AtomicBool);

impl Drop for InsertLock<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl<K: Word, V: Word, const N: usize> EpochMap<K, V, N> {
    /// Performs a bounded-attempt lookup without spinning.
    ///
    /// The method performs at most N slot probes. It returns Busy if reclamation
    /// is active, a slot is being modified, or a matching slot changes state
    /// during reader registration. The caller may retry according to its own
    /// latency budget.
    ///
    /// This bounds algorithmic attempts, not wall-clock execution time: atomic
    /// operations and scheduler preemption are not hard real-time.
    #[inline]
    pub fn try_get_bounded(&self, key: &K) -> LookupResult<V> {
        if self.reclaiming.load(Ordering::SeqCst) {
            return LookupResult::Busy;
        }

        self.active_ops.fetch_add(1, Ordering::SeqCst);
        let _operation = Operation(&self.active_ops);
        if self.reclaiming.load(Ordering::SeqCst) {
            return LookupResult::Busy;
        }

        let kw = key.to_word();
        let start = Self::start(kw);

        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            match slot.state.load(Ordering::Acquire) {
                EMPTY => return LookupResult::NotFound,
                BUSY => return LookupResult::Busy,
                OCCUPIED => {
                    if slot.key.load(Ordering::Relaxed) != kw {
                        continue;
                    }

                    slot.readers.fetch_add(1, Ordering::SeqCst);
                    if slot.state.load(Ordering::SeqCst) != OCCUPIED {
                        slot.readers.fetch_sub(1, Ordering::SeqCst);
                        return LookupResult::Busy;
                    }

                    let found_key = slot.key.load(Ordering::Relaxed);
                    let value = slot.value.load(Ordering::Relaxed);
                    slot.readers.fetch_sub(1, Ordering::SeqCst);

                    if found_key == kw {
                        return LookupResult::Found(V::from_word(value));
                    }
                }
                TOMBSTONE => {
                    if slot.key.load(Ordering::Relaxed) == kw {
                        return LookupResult::NotFound;
                    }
                }
                _ => return LookupResult::Busy,
            }
        }

        LookupResult::NotFound
    }

    /// Attempts one bounded insertion/replacement without spinning.
    ///
    /// Acquires its insertion shard once and visits each probe at most once.
    /// Contention is returned as Busy for caller-controlled retry. This is an
    /// algorithmic bound, not a hard real-time wall-clock guarantee.
    pub fn try_insert_bounded(&self, key: K, value: V) -> InsertResult<V> {
        if self.reclaiming.load(Ordering::SeqCst) {
            return InsertResult::Busy;
        }

        self.active_ops.fetch_add(1, Ordering::SeqCst);
        let _operation = Operation(&self.active_ops);
        if self.reclaiming.load(Ordering::SeqCst) {
            return InsertResult::Busy;
        }

        let kw = key.to_word();
        let vw = value.to_word();
        let start = Self::start(kw);
        let shard = &self.insert_locks[start % crate::INSERT_SHARDS];

        if shard
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return InsertResult::Busy;
        }

        let _insert = InsertLock(shard);
        let mut first_tombstone = None;

        for probe in 0..N {
            let index = (start + probe) & (N - 1);
            let slot = &self.slots[index];

            match slot.state.load(Ordering::Acquire) {
                EMPTY => {
                    let target = first_tombstone.unwrap_or(index);
                    let target_slot = &self.slots[target];
                    let expected = if first_tombstone.is_some() {
                        TOMBSTONE
                    } else {
                        EMPTY
                    };

                    if target_slot
                        .state
                        .compare_exchange(expected, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                    {
                        return InsertResult::Busy;
                    }

                    if expected == TOMBSTONE && target_slot.key.load(Ordering::Relaxed) != kw {
                        target_slot.state.store(TOMBSTONE, Ordering::SeqCst);
                        return InsertResult::Busy;
                    }

                    target_slot.key.store(kw, Ordering::Relaxed);
                    target_slot.value.store(vw, Ordering::Relaxed);
                    target_slot.state.store(OCCUPIED, Ordering::SeqCst);

                    if expected == TOMBSTONE {
                        self.retired_count.fetch_sub(1, Ordering::Relaxed);
                    }
                    self.live_count.fetch_add(1, Ordering::Relaxed);
                    return InsertResult::Inserted;
                }
                BUSY => return InsertResult::Busy,
                OCCUPIED => {
                    if slot.key.load(Ordering::Relaxed) != kw {
                        continue;
                    }

                    if slot
                        .state
                        .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                    {
                        return InsertResult::Busy;
                    }

                    // The slot may have been removed and reused by an inserter
                    // with a different probe origin between the key load and CAS.
                    if slot.key.load(Ordering::Relaxed) != kw {
                        slot.state.store(OCCUPIED, Ordering::SeqCst);
                        continue;
                    }

                    if slot.readers.load(Ordering::SeqCst) != 0 {
                        slot.state.store(OCCUPIED, Ordering::SeqCst);
                        return InsertResult::Busy;
                    }

                    let old = slot.value.load(Ordering::Relaxed);
                    slot.value.store(vw, Ordering::Relaxed);
                    slot.state.store(OCCUPIED, Ordering::SeqCst);
                    return InsertResult::Replaced(V::from_word(old));
                }
                TOMBSTONE => {
                    if slot.key.load(Ordering::Relaxed) == kw {
                        if slot
                            .state
                            .compare_exchange(TOMBSTONE, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                            .is_err()
                        {
                            return InsertResult::Busy;
                        }

                        // A different probe chain may have reused this tombstone
                        // after the initial key read. Never publish under its key.
                        if slot.key.load(Ordering::Relaxed) != kw {
                            slot.state.store(TOMBSTONE, Ordering::SeqCst);
                            first_tombstone.get_or_insert(index);
                            continue;
                        }

                        slot.value.store(vw, Ordering::Relaxed);
                        slot.state.store(OCCUPIED, Ordering::SeqCst);
                        self.retired_count.fetch_sub(1, Ordering::Relaxed);
                        self.live_count.fetch_add(1, Ordering::Relaxed);
                        return InsertResult::Inserted;
                    }

                    if first_tombstone.is_none() {
                        first_tombstone = Some(index);
                    }
                }
                _ => return InsertResult::Busy,
            }
        }

        if let Some(index) = first_tombstone {
            let slot = &self.slots[index];
            if slot
                .state
                .compare_exchange(TOMBSTONE, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return InsertResult::Busy;
            }

            if slot.key.load(Ordering::Relaxed) != kw {
                slot.state.store(TOMBSTONE, Ordering::SeqCst);
                return InsertResult::Busy;
            }

            slot.key.store(kw, Ordering::Relaxed);
            slot.value.store(vw, Ordering::Relaxed);
            slot.state.store(OCCUPIED, Ordering::SeqCst);
            self.retired_count.fetch_sub(1, Ordering::Relaxed);
            self.live_count.fetch_add(1, Ordering::Relaxed);
            return InsertResult::Inserted;
        }

        InsertResult::Full
    }
}

impl<K: Word, V: Word, const N: usize> EpochMap<K, V, N> {
    /// Attempts to remove one key without spinning.
    ///
    /// The method performs at most N slot probes. If a matching slot has
    /// readers pinned, it restores the occupied state and returns Busy without
    /// changing the stored value. This bounds algorithmic attempts, not
    /// wall-clock execution time.
    pub fn try_remove_bounded(&self, key: &K) -> RemoveResult<V> {
        if self.reclaiming.load(Ordering::SeqCst) {
            return RemoveResult::Busy;
        }

        self.active_ops.fetch_add(1, Ordering::SeqCst);
        let _operation = Operation(&self.active_ops);
        if self.reclaiming.load(Ordering::SeqCst) {
            return RemoveResult::Busy;
        }

        let kw = key.to_word();
        let start = Self::start(kw);

        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            match slot.state.load(Ordering::Acquire) {
                EMPTY => return RemoveResult::NotFound,
                BUSY => return RemoveResult::Busy,
                OCCUPIED => {
                    if slot.key.load(Ordering::Relaxed) != kw {
                        continue;
                    }

                    if slot
                        .state
                        .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_err()
                    {
                        return RemoveResult::Busy;
                    }

                    // Revalidate ownership after acquiring the writer state:
                    // another probe chain may have reused the slot in between.
                    if slot.key.load(Ordering::Relaxed) != kw {
                        slot.state.store(OCCUPIED, Ordering::SeqCst);
                        continue;
                    }

                    if slot.readers.load(Ordering::SeqCst) != 0 {
                        slot.state.store(OCCUPIED, Ordering::SeqCst);
                        return RemoveResult::Busy;
                    }

                    let value = V::from_word(slot.value.load(Ordering::Relaxed));
                    self.retired_count.fetch_add(1, Ordering::Relaxed);
                    self.live_count.fetch_sub(1, Ordering::Relaxed);
                    slot.state.store(TOMBSTONE, Ordering::SeqCst);
                    return RemoveResult::Removed(value);
                }
                TOMBSTONE => {
                    if slot.key.load(Ordering::Relaxed) == kw {
                        return RemoveResult::NotFound;
                    }
                }
                _ => return RemoveResult::Busy,
            }
        }

        RemoveResult::NotFound
    }
}
