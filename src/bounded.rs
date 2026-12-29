//! Bounded-attempt lookup API.
//!
//! Unlike the convenience lookup, this path never spins on a contended slot or
//! the reclamation gate. It performs at most N probe attempts and reports
//! contention explicitly so callers can apply their own retry/backoff policy.

use core::sync::atomic::{AtomicUsize, Ordering};
use crate::{EpochMap, Word, EMPTY, BUSY, OCCUPIED, TOMBSTONE};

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

struct Operation<'a>(&'a AtomicUsize);
impl Drop for Operation<'_> {
    #[inline]
    fn drop(&mut self) { self.0.fetch_sub(1, Ordering::SeqCst); }
}

impl<K: Word, V: Word, const N: usize> EpochMap<K, V, N> {
    /// Performs a bounded-attempt lookup without spinning.
    ///
    /// The method performs at most N slot probes. It returns LookupResult::Busy
    /// if reclamation is active, a slot is being modified, or a matching slot
    /// changes state during reader registration. The caller may retry according
    /// to its own latency budget.
    ///
    /// This bounds algorithmic attempts, not wall-clock execution time: atomic
    /// operations and scheduler preemption are not hard real-time.
    #[inline]
    pub fn try_get_bounded(&self, key: &K) -> LookupResult<V> {
        if self.reclaiming.load(Ordering::SeqCst) { return LookupResult::Busy; }
        self.active_ops.fetch_add(1, Ordering::SeqCst);
        let _operation = Operation(&self.active_ops);
        if self.reclaiming.load(Ordering::SeqCst) { return LookupResult::Busy; }
        let kw = key.to_word();
        let start = Self::start(kw);
        for probe in 0..N {
            let slot = &self.slots[(start + probe) & (N - 1)];
            match slot.state.load(Ordering::Acquire) {
                EMPTY => return LookupResult::NotFound,
                BUSY => return LookupResult::Busy,
                OCCUPIED => {
                    if slot.key.load(Ordering::Relaxed) != kw { continue; }
                    slot.readers.fetch_add(1, Ordering::SeqCst);
                    if slot.state.load(Ordering::SeqCst) != OCCUPIED {
                        slot.readers.fetch_sub(1, Ordering::SeqCst);
                        return LookupResult::Busy;
                    }
                    let found_key = slot.key.load(Ordering::Relaxed);
                    let value = slot.value.load(Ordering::Relaxed);
                    slot.readers.fetch_sub(1, Ordering::SeqCst);
                    if found_key == kw { return LookupResult::Found(V::from_word(value)); }
                }
                TOMBSTONE => {
                    if slot.key.load(Ordering::Relaxed) == kw { return LookupResult::NotFound; }
                }
                _ => return LookupResult::Busy,
            }
        }
        LookupResult::NotFound
    }
}