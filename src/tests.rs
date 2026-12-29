extern crate std;

use super::{EpochMap, InsertResult, LookupResult, MapBusy, MapFull, RemoveResult, BUSY, EMPTY};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::vec;
use std::vec::Vec;

static STATIC_MAP: EpochMap<u64, u64, 16> = EpochMap::new();

#[test]
fn const_static_storage_works_without_a_heap_constructor() {
    STATIC_MAP.try_clear().unwrap();
    assert_eq!(STATIC_MAP.try_insert(0x51, 0xA7), Ok(None));
    assert_eq!(STATIC_MAP.get(&0x51), Some(0xA7));
    assert_eq!(STATIC_MAP.remove(&0x51), Some(0xA7));
    assert_eq!(STATIC_MAP.try_advance_and_reclaim(), 1);
}


#[test]
fn basic_insert_get_remove() {
    let map = EpochMap::<u64, u64, 1024>::new();
    map.enter(0);
    assert_eq!(map.insert(1, 100), None);
    assert_eq!(map.get(&1), Some(100));
    assert_eq!(map.remove(&1), Some(100));
    assert_eq!(map.get(&1), None);
    assert_eq!(map.remove(&1), None);
    map.exit(0);
}

#[test]
fn insert_existing_returns_old_value() {
    let map = EpochMap::<u64, u64, 64>::new();
    assert_eq!(map.insert(7, 1), None);
    assert_eq!(map.insert(7, 2), Some(1));
    assert_eq!(map.get(&7), Some(2));
    assert_eq!(map.len_approx(), 1);
}

#[test]
fn key_zero_and_other_types_work() {
    let map = EpochMap::<u32, i64, 64>::new();
    assert_eq!(map.insert(0, -5), None);
    assert_eq!(map.get(&0), Some(-5));
}

#[test]
fn removed_key_can_be_reinserted() {
    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(5, 1);
    map.remove(&5);
    assert_eq!(map.retired_approx(), 1);
    assert_eq!(map.insert(5, 2), None);
    assert_eq!(map.retired_approx(), 0);
    assert_eq!(map.get(&5), Some(2));
}

#[test]
fn full_table_reports_error() {
    let map = EpochMap::<u64, u64, 8>::new();
    for i in 0..8u64 {
        assert_eq!(map.try_insert(i, i), Ok(None));
    }
    assert_eq!(map.try_insert(100, 1), Err(MapFull));
    assert_eq!(map.try_insert(3, 33), Ok(Some(3)));
}

#[test]
fn reclamation_preserves_wrapped_probe_chains() {
    let map = EpochMap::<u64, u64, 8>::new();
    let start = 6usize;
    let keys: Vec<u64> = (0u64..)
        .filter(|key| EpochMap::<u64, u64, 8>::start(*key) == start)
        .take(4)
        .collect();
    assert_eq!(keys.len(), 4);

    // These colliding keys occupy slots 6, 7, 0, 1 across the table boundary.
    for &key in &keys {
        assert_eq!(map.try_insert(key, key + 100), Ok(None));
    }

    assert_eq!(map.remove(&keys[1]), Some(keys[1] + 100));
    // Slot 7 cannot become EMPTY while slot 0 is occupied: that would break
    // the lookup chain for keys that wrapped from slot 7 to slot 0.
    assert_eq!(map.try_advance_and_reclaim(), 0);
    assert_eq!(map.get(&keys[2]), Some(keys[2] + 100));
    assert_eq!(map.get(&keys[3]), Some(keys[3] + 100));

    // The tail at slot 1 is safe to reclaim because slot 2 is EMPTY.
    assert_eq!(map.remove(&keys[3]), Some(keys[3] + 100));
    assert_eq!(map.try_advance_and_reclaim(), 1);
    assert_eq!(map.get(&keys[2]), Some(keys[2] + 100));

    // Once slot 0 is removed, the empty slot cascades backwards through
    // slot 7, allowing the previously retained tombstone to be reclaimed.
    assert_eq!(map.remove(&keys[2]), Some(keys[2] + 100));
    assert_eq!(map.try_advance_and_reclaim(), 2);
    assert_eq!(map.get(&keys[0]), Some(keys[0] + 100));
    assert_eq!(map.get(&keys[1]), None);
    assert_eq!(map.get(&keys[2]), None);
    assert_eq!(map.get(&keys[3]), None);
    assert_eq!(map.retired(), 0);
}

#[test]
fn tombstones_are_reused_when_the_table_is_full() {
    let map = EpochMap::<u64, u64, 8>::new();
    for key in 0..8u64 {
        assert_eq!(map.try_insert(key, key * 10), Ok(None));
    }

    assert_eq!(map.remove(&3), Some(30));
    assert_eq!(map.retired(), 1);
    assert_eq!(map.try_insert(100, 1000), Ok(None));
    assert_eq!(map.get(&100), Some(1000));
    assert_eq!(map.get(&3), None);
    assert_eq!(map.len(), 8);
    assert_eq!(map.retired(), 0);
}

#[test]
fn concurrent_inserts() {
    let map = Arc::new(EpochMap::<u64, u64, 8192>::new());
    let mut handles = vec![];

    for tid in 0..8usize {
        let m = map.clone();
        handles.push(thread::spawn(move || {
            m.enter(tid);
            for i in 0..500u64 {
                let k = (tid as u64) * 1000 + i;
                m.insert(k, k * 2);
            }
            m.exit(tid);
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    for tid in 0..8u64 {
        for i in 0..500u64 {
            let k = tid * 1000 + i;
            assert_eq!(map.get(&k), Some(k * 2), "key {} lost", k);
        }
    }
    assert_eq!(map.len_approx(), 4000);
}

#[test]
fn same_key_from_many_threads_is_stored_once() {
    let map = Arc::new(EpochMap::<u64, u64, 1024>::new());
    let mut handles = vec![];
    for tid in 0..8usize {
        let m = map.clone();
        handles.push(thread::spawn(move || {
            for k in 0..200u64 {
                m.insert(k, tid as u64);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(map.len_approx(), 200);
}

#[test]
fn reclaim_backs_off_while_a_thread_is_active() {
    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(1, 1);
    map.remove(&1);
    map.enter(0);
    assert_eq!(map.try_advance_and_reclaim(), 0);
    map.exit(0);
    assert!(map.try_advance_and_reclaim() >= 1);
}

#[test]
fn reclamation_reduces_tombstones() {
    let map = EpochMap::<u64, u64, 64>::new();
    for i in 0..10u64 {
        map.insert(i, i);
        map.remove(&i);
    }
    // Some insertions can reuse tombstones on their own probe chains;
    // all remaining tombstones must be reclaimed once the map is quiescent.
    let retired_before = map.retired_approx();
    assert!(retired_before > 0 && retired_before <= 10);
    let freed = map.try_advance_and_reclaim();
    assert_eq!(freed, retired_before);
    assert_eq!(map.retired_approx(), 0);
}

#[test]
fn removing_everything_then_reclaiming_frees_all() {
    let map = EpochMap::<u64, u64, 32>::new();
    for i in 0..16u64 {
        map.insert(i, i);
    }
    for i in 0..16u64 {
        map.remove(&i);
    }
    let e = map.epoch();
    let freed = map.try_advance_and_reclaim();
    assert!(freed > 0);
    assert_eq!(map.epoch(), e + 1);
}

#[test]
fn concurrent_work_with_background_reclaimer_without_manual_registration() {
    let map = Arc::new(EpochMap::<u64, u64, 8192>::new());
    let stop = Arc::new(AtomicBool::new(false));

    let reclaimer = {
        let m = map.clone();
        let stop = stop.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                m.try_advance_and_reclaim();
                thread::yield_now();
            }
        })
    };

    let mut workers = vec![];
    for tid in 0..4usize {
        let m = map.clone();
        workers.push(thread::spawn(move || {
            for i in 0..500u64 {
                let k = (tid as u64) * 10_000 + i;
                m.insert(k, k);
                if i % 2 == 1 {
                    assert_eq!(m.remove(&k), Some(k));
                }
            }
        }));
    }
    for w in workers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    reclaimer.join().unwrap();

    for tid in 0..4u64 {
        for i in 0..500u64 {
            let k = tid * 10_000 + i;
            let expected = if i % 2 == 0 { Some(k) } else { None };
            assert_eq!(map.get(&k), expected, "key {}", k);
        }
    }
}

#[test]
fn get_or_insert_and_contains() {
    let map = EpochMap::<u64, u64, 64>::new();
    map.enter(0);
    assert!(!map.contains_key(&10));
    assert_eq!(map.get_or_insert(10, 42), 42);
    assert!(map.contains_key(&10));
    assert_eq!(map.get_or_insert(10, 99), 42);
    assert_eq!(map.get_or_insert_with(11, || 77), 77);
    assert_eq!(map.len(), 2);
    map.exit(0);
}

#[test]
fn reads_never_pair_a_reused_slot_key_with_another_values_payload() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let first_key = 1u64;
    let second_key = (2u64..)
        .find(|key| {
            EpochMap::<u64, u64, 64>::start(*key) == EpochMap::<u64, u64, 64>::start(first_key)
        })
        .unwrap();
    map.insert(first_key, 0x1111);
    let stop = Arc::new(AtomicBool::new(false));
    let wrong_value_seen = Arc::new(AtomicBool::new(false));

    let reader = {
        let map = Arc::clone(&map);
        let stop = Arc::clone(&stop);
        let wrong_value_seen = Arc::clone(&wrong_value_seen);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                if let Some(value) = map.get(&first_key) {
                    if value != 0x1111 {
                        wrong_value_seen.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            }
        })
    };

    for _ in 0..50_000 {
        assert_eq!(map.remove(&first_key), Some(0x1111));
        assert_eq!(map.insert(second_key, 0x2222), None);
        assert_eq!(map.remove(&second_key), Some(0x2222));
        assert_eq!(map.insert(first_key, 0x1111), None);
    }
    stop.store(true, Ordering::Relaxed);
    reader.join().unwrap();
    assert!(!wrong_value_seen.load(Ordering::Relaxed));
    assert_eq!(map.get(&first_key), Some(0x1111));
}

#[test]
fn pin_guard_unregisters_during_unwinding_and_allows_reclamation() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 16>::new();
    assert_eq!(map.insert(7, 70), None);
    assert_eq!(map.remove(&7), Some(70));
    assert_eq!(map.retired(), 1);

    let result = catch_unwind(AssertUnwindSafe(|| {
        let _guard = map.pin(11);
        panic!("abort pinned batch");
    }));
    assert!(result.is_err());

    assert_eq!(map.try_advance_and_reclaim(), 1);
    assert_eq!(map.retired(), 0);
    assert_eq!(map.insert(7, 71), None);
    assert_eq!(map.get(&7), Some(71));
}

#[test]
fn duplicate_thread_registration_panics_without_unpinning_the_original_guard() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 16>::new();
    let guard = map.pin(3);
    let duplicate = catch_unwind(AssertUnwindSafe(|| {
        let _second = map.pin(3);
    }));

    assert!(duplicate.is_err());
    assert_eq!(map.insert(7, 70), None);
    assert_eq!(map.get(&7), Some(70));
    drop(guard);

    let reused = map.pin(3);
    assert_eq!(map.try_clear(), Err(MapBusy));
    drop(reused);
    map.try_clear().unwrap();
    assert!(map.is_empty());
}

#[test]
fn out_of_range_thread_registration_is_rejected() {
    use super::MAX_THREADS;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 16>::new();
    let result = catch_unwind(AssertUnwindSafe(|| map.enter(MAX_THREADS)));
    assert!(result.is_err());

    // A rejected registration must not leave any epoch slot pinned.
    assert_eq!(map.insert(1, 10), None);
    assert_eq!(map.try_advance_and_reclaim(), 0);
}

#[test]
fn panicking_update_restores_the_slot_and_preserves_its_value() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(5, 10);
    let result = catch_unwind(AssertUnwindSafe(|| {
        map.update(&5, |_| panic!("update callback panic"));
    }));
    assert!(result.is_err());
    assert_eq!(map.get(&5), Some(10));
    assert_eq!(map.len(), 1);
}

#[test]
fn try_clear_rejects_pinned_batches_then_resets_and_reuses_the_table() {
    let map = EpochMap::<u64, u64, 16>::new();
    map.insert(1, 10);
    map.insert(2, 20);
    assert_eq!(map.remove(&2), Some(20));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 1);

    let guard = map.pin(7);
    assert_eq!(map.try_clear(), Err(MapBusy));
    assert_eq!(map.get(&1), Some(10));
    drop(guard);

    map.try_clear().unwrap();
    assert_eq!(map.len(), 0);
    assert_eq!(map.retired(), 0);
    assert!(map.is_empty());
    assert_eq!(map.get(&1), None);

    assert_eq!(map.insert(1, 99), None);
    assert_eq!(map.get(&1), Some(99));
    assert_eq!(map.len(), 1);
}

#[test]
fn panicking_remove_if_restores_the_slot_and_counters() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(9, 90);
    let result = catch_unwind(AssertUnwindSafe(|| {
        map.remove_if(&9, |_| panic!("remove predicate panic"));
    }));
    assert!(result.is_err());
    assert_eq!(map.get(&9), Some(90));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 0);
    assert_eq!(map.remove(&9), Some(90));
}

#[test]
fn panicking_update_restores_the_original_value_and_releases_the_slot() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(17, 170);
    let result = catch_unwind(AssertUnwindSafe(|| {
        map.update(&17, |_| panic!("update closure panic"));
    }));

    assert!(result.is_err());
    assert_eq!(map.get(&17), Some(170));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 0);
    assert_eq!(map.update(&17, |value| value + 1), Some(171));
}

#[test]
fn rejected_remove_if_keeps_the_value_and_does_not_retire_the_slot() {
    let map = EpochMap::<u64, u64, 64>::new();
    map.insert(9, 90);
    assert_eq!(map.remove_if(&9, |_| false), None);
    assert_eq!(map.get(&9), Some(90));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 0);
}

#[test]
fn update_and_remove_if() {
    let map = EpochMap::<u64, u64, 64>::new();
    map.enter(0);
    map.insert(5, 10);
    assert_eq!(map.update(&5, |v| v * 3), Some(30));
    assert_eq!(map.get(&5), Some(30));
    assert_eq!(map.remove_if(&5, |&v| v > 20), Some(30));
    assert_eq!(map.get(&5), None);
    map.exit(0);
}

#[test]
fn fully_tombstoned_table_is_reclaimed_and_reusable() {
    let map = EpochMap::<u64, u64, 8>::new();
    for key in 0..8 {
        assert_eq!(map.insert(key, key), None);
    }
    for key in 0..8 {
        assert_eq!(map.remove(&key), Some(key));
    }
    assert_eq!(map.retired(), 8);
    assert_eq!(map.try_advance_and_reclaim(), 8);
    assert_eq!(map.retired(), 0);
    for key in 100..108 {
        assert_eq!(map.try_insert(key, key), Ok(None));
    }
}

#[test]
fn concurrent_insertions_remain_unique_while_earlier_tombstones_recycle() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let first_key = 1u64;
    let second_key = (2u64..)
        .find(|key| {
            EpochMap::<u64, u64, 64>::start(*key) == EpochMap::<u64, u64, 64>::start(first_key)
        })
        .unwrap();
    map.insert(first_key, 11);
    let barrier = Arc::new(std::sync::Barrier::new(9));
    let mut handles = Vec::new();

    for _ in 0..8 {
        let map = Arc::clone(&map);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            for _ in 0..5_000 {
                let _ = map.remove(&second_key);
                map.try_insert(second_key, 22).unwrap();
            }
        }));
    }

    let remover = {
        let map = Arc::clone(&map);
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || {
            barrier.wait();
            for _ in 0..5_000 {
                assert_eq!(map.remove(&first_key), Some(11));
                assert_eq!(map.insert(first_key, 11), None);
            }
        })
    };

    for handle in handles {
        handle.join().unwrap();
    }
    remover.join().unwrap();
    assert_eq!(map.get(&first_key), Some(11));
    assert_eq!(map.get(&second_key), Some(22));
    assert_eq!(map.len(), 2);
}

#[test]
fn colliding_key_churn_remains_correct_with_background_reclamation() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let first_key = 17u64;
    let start = EpochMap::<u64, u64, 64>::start(first_key);
    let keys: Vec<u64> = (first_key..)
        .filter(|key| EpochMap::<u64, u64, 64>::start(*key) == start)
        .take(4)
        .collect();
    assert_eq!(keys.len(), 4);

    for &key in &keys {
        assert_eq!(map.insert(key, key * 10), None);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let reclaimer = {
        let map = Arc::clone(&map);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = map.try_advance_and_reclaim();
                thread::yield_now();
            }
        })
    };

    let barrier = Arc::new(std::sync::Barrier::new(keys.len()));
    let mut workers = Vec::new();
    for key in keys.iter().copied() {
        let map = Arc::clone(&map);
        let barrier = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            barrier.wait();
            for _ in 0..10_000 {
                assert_eq!(map.remove(&key), Some(key * 10));
                assert_eq!(map.insert(key, key * 10), None);
            }
        }));
    }

    for worker in workers {
        worker.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    reclaimer.join().unwrap();

    for &key in &keys {
        assert_eq!(map.get(&key), Some(key * 10));
    }
    assert_eq!(map.len(), keys.len());
}

#[test]
fn concurrent_get_or_insert_never_overwrites_the_winner() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let mut handles = vec![];
    for tid in 0..8u64 {
        let map = Arc::clone(&map);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            map.get_or_insert(7, tid + 100)
        }));
    }
    let results: Vec<u64> = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    assert!(results.iter().all(|value| *value == results[0]));
    assert_eq!(map.get(&7), Some(results[0]));
    assert_eq!(map.len(), 1);
}

#[test]
fn reclaimer_defers_without_waiting_for_an_active_operation() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    map.insert(1, 1);
    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let updater = {
        let map = Arc::clone(&map);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        thread::spawn(move || {
            map.update(&1, |value| {
                entered.wait();
                release.wait();
                value + 1
            })
        })
    };
    entered.wait();
    assert_eq!(map.try_advance_and_reclaim(), 0);
    release.wait();
    assert_eq!(updater.join().unwrap(), Some(2));
    assert_eq!(map.get(&1), Some(2));
}

#[test]
fn fallible_get_or_insert_reports_full_table() {
    let map = EpochMap::<u64, u64, 4>::new();
    for key in 0..4 {
        assert_eq!(map.try_insert(key, key), Ok(None));
    }
    assert_eq!(map.try_get_or_insert(2, 99), Ok(2));
    assert_eq!(map.try_get_or_insert(9, 99), Err(MapFull));
    let mut called = false;
    assert_eq!(
        map.try_get_or_insert_with(1, || {
            called = true;
            88
        }),
        Ok(1)
    );
    assert!(!called);
    assert_eq!(
        map.try_get_or_insert_with(10, || {
            called = true;
            88
        }),
        Err(MapFull)
    );
    assert!(called);
}
#[test]
fn try_clear_backs_off_while_an_operation_is_in_flight() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    map.insert(7, 70);
    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));

    let updater = {
        let map = Arc::clone(&map);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        thread::spawn(move || {
            map.update(&7, |value| {
                entered.wait();
                release.wait();
                value + 1
            })
        })
    };

    entered.wait();
    assert_eq!(map.try_clear(), Err(MapBusy));
    release.wait();
    assert_eq!(updater.join().unwrap(), Some(71));
    assert_eq!(map.get(&7), Some(71));
    assert_eq!(map.len(), 1);
}

#[test]
fn update_and_remove_are_serialized_on_the_slot() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    map.insert(1, 10);
    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let updater = {
        let map = Arc::clone(&map);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        thread::spawn(move || {
            map.update(&1, |value| {
                entered.wait();
                release.wait();
                value + 1
            })
        })
    };
    entered.wait();
    let remover = {
        let map = Arc::clone(&map);
        thread::spawn(move || map.remove(&1))
    };
    release.wait();
    assert_eq!(updater.join().unwrap(), Some(11));
    assert_eq!(remover.join().unwrap(), Some(11));
    assert_eq!(map.get(&1), None);
}

#[test]
fn load_factor_and_is_empty() {
    let map = EpochMap::<u64, u64, 16>::new();
    assert!(map.is_empty());
    map.insert(1, 1);
    assert!(!map.is_empty());
    assert!(map.load_factor() > 0.0);
}

#[test]
fn overlapping_pin_guards_with_the_same_tid_are_rejected() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 8>::new();
    let guard = map.pin(7);
    let duplicate = catch_unwind(AssertUnwindSafe(|| {
        let _second = map.pin(7);
    }));
    assert!(duplicate.is_err());
    assert_ne!(map.epoch_locals[7].load(Ordering::SeqCst), 0);
    assert_eq!(map.try_advance_and_reclaim(), 0);

    drop(guard);
    assert_eq!(map.epoch_locals[7].load(Ordering::SeqCst), 0);
}

#[test]
fn pin_guard_unregisters_during_unwinding() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let map = EpochMap::<u64, u64, 8>::new();
    map.insert(11, 22);
    assert_eq!(map.remove(&11), Some(22));
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _guard = map.pin(7);
        panic!("exercise guard drop");
    }));
    assert!(result.is_err());
    assert_eq!(map.epoch_locals[7].load(Ordering::SeqCst), 0);
    assert!(map.try_advance_and_reclaim() > 0);
}

#[test]
fn get_or_insert_never_reads_a_reused_colliding_slots_value() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let first_key = 1u64;
    let second_key = (2u64..)
        .find(|key| {
            EpochMap::<u64, u64, 64>::start(*key) == EpochMap::<u64, u64, 64>::start(first_key)
        })
        .unwrap();
    map.insert(first_key, 0x1111);

    let stop = Arc::new(AtomicBool::new(false));
    let wrong_value_seen = Arc::new(AtomicBool::new(false));
    let reader = {
        let map = Arc::clone(&map);
        let stop = Arc::clone(&stop);
        let wrong_value_seen = Arc::clone(&wrong_value_seen);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match map.try_get_or_insert(first_key, 0x3333) {
                    Ok(0x1111 | 0x3333) => {}
                    Ok(_) | Err(_) => {
                        wrong_value_seen.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            }
        })
    };

    for _ in 0..20_000 {
        let _ = map.remove(&first_key);
        let _ = map.insert(second_key, 0x2222);
        let _ = map.remove(&second_key);
        let _ = map.insert(first_key, 0x1111);
    }

    stop.store(true, Ordering::Relaxed);
    reader.join().unwrap();
    assert!(!wrong_value_seen.load(Ordering::Relaxed));
    let _ = map.insert(first_key, 0x1111);
    assert_eq!(map.get(&first_key), Some(0x1111));
}

#[test]
fn deterministic_mixed_operations_match_a_reference_map() {
    use std::collections::BTreeMap;

    let map = EpochMap::<u64, u64, 128>::new();
    let mut reference = BTreeMap::new();
    let mut state = 0x6a09_e667_f3bc_c909u64;

    for step in 0..25_000u64 {
        // Fixed-seed xorshift keeps failures exactly reproducible.
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let key = (state >> 16) % 96;
        let value = state.rotate_left(23) ^ step;
        match state % 7 {
            0 => {
                assert_eq!(map.insert(key, value), reference.insert(key, value));
            }
            1 => {
                assert_eq!(map.remove(&key), reference.remove(&key));
            }
            2 => {
                assert_eq!(map.get(&key), reference.get(&key).copied());
            }
            3 => {
                let expected = reference.get_mut(&key).map(|stored| {
                    *stored = stored.wrapping_add(value);
                    *stored
                });
                assert_eq!(
                    map.update(&key, |stored| stored.wrapping_add(value)),
                    expected
                );
            }
            4 => {
                let should_remove = reference.get(&key).is_some_and(|stored| stored % 3 == 0);
                let expected = if should_remove {
                    reference.remove(&key)
                } else {
                    None
                };
                assert_eq!(map.remove_if(&key, |stored| *stored % 3 == 0), expected);
            }
            5 => {
                let expected = *reference.entry(key).or_insert(value);
                assert_eq!(map.get_or_insert(key, value), expected);
            }
            _ => {
                let _ = map.try_advance_and_reclaim();
            }
        }

        assert_eq!(map.len(), reference.len(), "length diverged at step {step}");
        if step % 257 == 0 {
            for check_key in 0..96u64 {
                assert_eq!(
                    map.get(&check_key),
                    reference.get(&check_key).copied(),
                    "value diverged for key {check_key} at step {step}"
                );
            }
        }
        if step != 0 && step % 4_093 == 0 {
            map.try_clear().unwrap();
            reference.clear();
        }
    }

    for key in 0..96u64 {
        assert_eq!(map.get(&key), reference.get(&key).copied());
    }
}

#[test]
fn deterministic_mixed_operations_match_reference_map() {
    use std::collections::HashMap;

    const CAPACITY: usize = 256;
    let map = EpochMap::<u64, u64, CAPACITY>::new();
    let mut reference = HashMap::<u64, u64>::new();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;

    // A fixed-seed state machine makes failures reproducible without relying
    // on scheduler timing or an external property-testing runtime.
    for step in 0..50_000u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let key = (state >> 16) % 512;
        let value = state.rotate_left(23) ^ step;

        match state % 4 {
            0 | 1 => {
                let expected = if reference.contains_key(&key) {
                    Ok(reference.insert(key, value))
                } else if reference.len() < CAPACITY {
                    reference.insert(key, value);
                    Ok(None)
                } else {
                    Err(MapFull)
                };
                assert_eq!(
                    map.try_insert(key, value),
                    expected,
                    "insert at step {step}"
                );
            }
            2 => {
                assert_eq!(
                    map.remove(&key),
                    reference.remove(&key),
                    "remove at step {step}"
                );
            }
            _ => {
                assert_eq!(
                    map.get(&key),
                    reference.get(&key).copied(),
                    "get at step {step}"
                );
            }
        }

        if step % 257 == 0 {
            let _ = map.try_advance_and_reclaim();
            assert_eq!(map.len(), reference.len(), "length at step {step}");
            for probe_key in 0..512u64 {
                assert_eq!(
                    map.get(&probe_key),
                    reference.get(&probe_key).copied(),
                    "key {probe_key} at step {step}"
                );
            }
        }
    }

    assert_eq!(map.len(), reference.len());
    for key in 0..512u64 {
        assert_eq!(
            map.get(&key),
            reference.get(&key).copied(),
            "final key {key}"
        );
    }
}

#[test]
fn batched_lookups_reuse_output_and_match_individual_reads() {
    let map = EpochMap::<u64, u64, 128>::new();
    for key in 0..80u64 {
        map.insert(key * 3, key * 17);
    }

    let keys: Vec<u64> = (0..120u64).map(|i| i * 2).collect();
    let expected: Vec<Option<u64>> = keys.iter().map(|key| map.get(key)).collect();
    let mut output = vec![Some(u64::MAX); keys.len()];

    map.get_many_into(&keys, &mut output);
    assert_eq!(output, expected);

    // Reuse the same caller-owned output buffer after mutations.
    map.remove(&0);
    map.insert(2, 999);
    map.get_many_into(&keys, &mut output);
    assert_eq!(output[0], None);
    assert_eq!(output[1], Some(999));
    assert_eq!(output[2], None);
}

#[test]
fn batched_lookups_hold_one_reclamation_admission_for_the_batch() {
    let map = EpochMap::<u64, u64, 16>::new();
    map.insert(1, 10);
    map.insert(2, 20);
    map.remove(&2);

    let _pin = map.pin(5);
    let keys = [1, 2, 3];
    let mut output = [None; 3];
    map.get_many_into(&keys, &mut output);

    assert_eq!(output, [Some(10), None, None]);
    assert_eq!(map.try_advance_and_reclaim(), 0);
}

#[test]
fn bounded_lookup_reports_found_and_absent_without_spinning() {
    let map = EpochMap::<u64, u64, 32>::new();
    map.insert(7, 91);
    assert_eq!(map.try_get_bounded(&7), LookupResult::Found(91));
    assert_eq!(map.try_get_bounded(&8), LookupResult::NotFound);
}

#[test]
fn bounded_lookup_reports_slot_contention_explicitly() {
    let map = EpochMap::<u64, u64, 32>::new();
    let key = 17u64;
    let index = EpochMap::<u64, u64, 32>::start(key);
    map.slots[index].state.store(BUSY, Ordering::SeqCst);
    assert_eq!(map.try_get_bounded(&key), LookupResult::Busy);
    map.slots[index].state.store(EMPTY, Ordering::SeqCst);
    assert_eq!(map.try_get_bounded(&key), LookupResult::NotFound);
}

#[test]
fn bounded_insert_handles_insert_replace_remove_and_tombstone_reuse() {
    let map = EpochMap::<u64, u64, 16>::new();
    assert_eq!(map.try_insert_bounded(5, 10), InsertResult::Inserted);
    assert_eq!(map.try_insert_bounded(5, 11), InsertResult::Replaced(10));
    assert_eq!(map.try_get_bounded(&5), LookupResult::Found(11));
    assert_eq!(map.remove(&5), Some(11));
    assert_eq!(map.try_insert_bounded(5, 12), InsertResult::Inserted);
    assert_eq!(map.try_get_bounded(&5), LookupResult::Found(12));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 0);
}

#[test]
fn bounded_insert_distinguishes_full_from_contention() {
    let map = EpochMap::<u64, u64, 4>::new();
    for key in 0..4u64 {
        assert_eq!(
            map.try_insert_bounded(key, key + 100),
            InsertResult::Inserted
        );
    }
    assert_eq!(map.try_insert_bounded(100, 200), InsertResult::Full);

    let contended = EpochMap::<u64, u64, 4>::new();
    let key = 9u64;
    let index = EpochMap::<u64, u64, 4>::start(key);
    contended.slots[index].state.store(BUSY, Ordering::SeqCst);
    assert_eq!(contended.try_insert_bounded(key, 1), InsertResult::Busy);
    contended.slots[index].state.store(EMPTY, Ordering::SeqCst);
}

#[test]
fn bounded_insert_returns_busy_when_its_shard_is_contended() {
    let map = EpochMap::<u64, u64, 16>::new();
    let shard = EpochMap::<u64, u64, 16>::start(3) % super::INSERT_SHARDS;
    map.insert_locks[shard].store(true, Ordering::Release);
    assert_eq!(map.try_insert_bounded(3, 30), InsertResult::Busy);
    map.insert_locks[shard].store(false, Ordering::Release);
}

#[test]
fn bounded_insert_does_not_mutate_while_readers_are_pinned() {
    let map = EpochMap::<u64, u64, 16>::new();
    assert_eq!(map.try_insert_bounded(41, 100), InsertResult::Inserted);
    let index = EpochMap::<u64, u64, 16>::start(41);
    map.slots[index].readers.store(1, Ordering::SeqCst);

    assert_eq!(map.try_insert_bounded(41, 200), InsertResult::Busy);
    assert_eq!(
        map.slots[index].state.load(Ordering::SeqCst),
        super::OCCUPIED
    );
    map.slots[index].readers.store(0, Ordering::SeqCst);
    assert_eq!(map.get(&41), Some(100));
    assert_eq!(map.len(), 1);
}

#[test]
fn bounded_operations_report_reclamation_gate_contention() {
    let map = EpochMap::<u64, u64, 16>::new();
    map.reclaiming.store(true, Ordering::SeqCst);
    assert_eq!(map.try_get_bounded(&1), LookupResult::Busy);
    assert_eq!(map.try_insert_bounded(1, 10), InsertResult::Busy);
    map.reclaiming.store(false, Ordering::SeqCst);
    assert_eq!(map.try_insert_bounded(1, 10), InsertResult::Inserted);
}

#[test]
fn bounded_insert_reuses_earlier_tombstone_without_duplicating_later_key() {
    let map = EpochMap::<u64, u64, 32>::new();
    let mut pair = None;

    'search: for first in 0..256u64 {
        for second in first + 1..512u64 {
            if EpochMap::<u64, u64, 32>::start(first) == EpochMap::<u64, u64, 32>::start(second) {
                pair = Some((first, second));
                break 'search;
            }
        }
    }

    let (first, second) = pair.expect("finite key search must find a collision");
    assert_eq!(map.try_insert_bounded(first, 10), InsertResult::Inserted);
    assert_eq!(map.try_insert_bounded(second, 20), InsertResult::Inserted);
    assert_eq!(map.remove(&first), Some(10));
    // An existing key beyond a tombstone must be replaced in place; inserting
    // into the earlier tombstone would create a duplicate key in the probe chain.
    assert_eq!(
        map.try_insert_bounded(second, 21),
        InsertResult::Replaced(20)
    );
    assert_eq!(map.try_get_bounded(&second), LookupResult::Found(21));

    let third = (512..4096u64)
        .find(|candidate| {
            EpochMap::<u64, u64, 32>::start(*candidate) == EpochMap::<u64, u64, 32>::start(first)
                && *candidate != first
                && *candidate != second
        })
        .expect("finite key search must find a third colliding key");

    assert_eq!(map.try_insert_bounded(third, 30), InsertResult::Inserted);
    assert_eq!(map.try_get_bounded(&second), LookupResult::Found(21));
    assert_eq!(map.try_get_bounded(&third), LookupResult::Found(30));
    assert_eq!(map.try_get_bounded(&first), LookupResult::NotFound);

    // Removing a key behind a tombstone must not truncate the probe chain.
    assert_eq!(map.try_remove_bounded(&second), RemoveResult::Removed(21));
    assert_eq!(map.try_get_bounded(&second), LookupResult::NotFound);
    assert_eq!(map.try_get_bounded(&third), LookupResult::Found(30));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 1);
}

#[test]
fn bounded_remove_handles_present_absent_and_repeated_removal() {
    let map = EpochMap::<u64, u64, 16>::new();
    assert_eq!(map.try_insert_bounded(12, 120), InsertResult::Inserted);
    assert_eq!(map.try_remove_bounded(&12), RemoveResult::Removed(120));
    assert_eq!(map.try_remove_bounded(&12), RemoveResult::NotFound);
    assert_eq!(map.try_remove_bounded(&13), RemoveResult::NotFound);
    assert_eq!(map.len(), 0);
    assert_eq!(map.retired(), 1);
}

#[test]
fn bounded_remove_preserves_value_when_readers_are_pinned() {
    let map = EpochMap::<u64, u64, 16>::new();
    assert_eq!(map.try_insert_bounded(21, 210), InsertResult::Inserted);
    let index = EpochMap::<u64, u64, 16>::start(21);
    map.slots[index].readers.store(1, Ordering::SeqCst);

    assert_eq!(map.try_remove_bounded(&21), RemoveResult::Busy);
    assert_eq!(
        map.slots[index].state.load(Ordering::SeqCst),
        super::OCCUPIED
    );
    map.slots[index].readers.store(0, Ordering::SeqCst);
    assert_eq!(map.get(&21), Some(210));
    assert_eq!(map.len(), 1);
    assert_eq!(map.retired(), 0);
}

#[test]
fn bounded_operations_survive_parallel_disjoint_key_workloads() {
    let map = Arc::new(EpochMap::<u64, u64, 256>::new());
    let mut workers = Vec::new();

    for worker in 0..4u64 {
        let map = Arc::clone(&map);
        workers.push(thread::spawn(move || {
            for offset in 0..32u64 {
                let key = worker * 32 + offset;
                let mut inserted = false;
                for _ in 0..100_000 {
                    match map.try_insert_bounded(key, key ^ 0x5a5a) {
                        InsertResult::Inserted => {
                            inserted = true;
                            break;
                        }
                        InsertResult::Busy => thread::yield_now(),
                        InsertResult::Replaced(_) => panic!("disjoint key unexpectedly existed"),
                        InsertResult::Full => panic!("capacity unexpectedly exhausted"),
                    }
                }
                assert!(
                    inserted,
                    "bounded insertion retry budget exhausted for {key}"
                );

                let mut found = false;
                for _ in 0..100_000 {
                    match map.try_get_bounded(&key) {
                        LookupResult::Found(value) => {
                            assert_eq!(value, key ^ 0x5a5a);
                            found = true;
                            break;
                        }
                        LookupResult::Busy => thread::yield_now(),
                        LookupResult::NotFound => thread::yield_now(),
                    }
                }
                assert!(found, "bounded lookup retry budget exhausted for {key}");
            }
        }));
    }

    for worker in workers {
        worker.join().expect("bounded worker panicked");
    }

    assert_eq!(map.len(), 128);
    for key in 0..128u64 {
        assert_eq!(map.try_get_bounded(&key), LookupResult::Found(key ^ 0x5a5a));
    }
}

#[test]
fn bounded_replacement_never_exposes_a_missing_value_to_concurrent_readers() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    assert_eq!(map.try_insert_bounded(1, 0), InsertResult::Inserted);

    let stop = Arc::new(AtomicBool::new(false));
    let missing = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();

    for _ in 0..3 {
        let map = Arc::clone(&map);
        let stop = Arc::clone(&stop);
        let missing = Arc::clone(&missing);
        readers.push(thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                match map.try_get_bounded(&1) {
                    LookupResult::Found(_) | LookupResult::Busy => {}
                    LookupResult::NotFound => {
                        missing.store(true, Ordering::Release);
                        break;
                    }
                }
            }
        }));
    }

    for value in 1..20_001u64 {
        let mut replaced = false;
        for _ in 0..100_000 {
            match map.try_insert_bounded(1, value) {
                InsertResult::Replaced(_) => {
                    replaced = true;
                    break;
                }
                InsertResult::Busy => thread::yield_now(),
                InsertResult::Inserted => panic!("existing key was unexpectedly reinserted"),
                InsertResult::Full => panic!("single-key map reported full"),
            }
        }
        assert!(replaced, "replacement retry budget exhausted at {value}");
    }

    stop.store(true, Ordering::Release);
    for reader in readers {
        reader.join().expect("reader worker panicked");
    }

    assert!(!missing.load(Ordering::Acquire));
    assert_eq!(map.try_get_bounded(&1), LookupResult::Found(20_000));
    assert_eq!(map.len(), 1);
}

#[test]
fn bounded_operations_keep_keys_and_values_consistent_across_probe_origins() {
    let map = Arc::new(EpochMap::<u64, u64, 64>::new());
    let mut key_at_16 = Vec::new();
    let mut key_at_17 = None;

    for key in 0..100_000u64 {
        match EpochMap::<u64, u64, 64>::start(key) {
            16 if key_at_16.len() < 2 => key_at_16.push(key),
            17 if key_at_17.is_none() => key_at_17 = Some(key),
            _ => {}
        }
        if key_at_16.len() == 2 && key_at_17.is_some() {
            break;
        }
    }

    let blocker = key_at_16[0];
    let moving = key_at_16[1];
    let other = key_at_17.expect("must find a key for adjacent probe origin");

    assert_eq!(map.try_insert_bounded(blocker, 7), InsertResult::Inserted);
    assert_eq!(map.try_insert_bounded(other, 1_000), InsertResult::Inserted);

    let first = {
        let map = Arc::clone(&map);
        thread::spawn(move || {
            for iteration in 0..10_000u64 {
                let value = 1_000 + iteration;
                loop {
                    match map.try_insert_bounded(other, value) {
                        InsertResult::Inserted => break,
                        InsertResult::Replaced(old) => {
                            assert!((1_000..11_000).contains(&old));
                            break;
                        }
                        InsertResult::Busy => thread::yield_now(),
                        InsertResult::Full => panic!("unexpected full map"),
                    }
                }

                loop {
                    match map.try_remove_bounded(&other) {
                        RemoveResult::Removed(old) => {
                            assert!((1_000..11_000).contains(&old));
                            break;
                        }
                        RemoveResult::NotFound => break,
                        RemoveResult::Busy => thread::yield_now(),
                    }
                }
            }
        })
    };

    let second = {
        let map = Arc::clone(&map);
        thread::spawn(move || {
            for iteration in 0..10_000u64 {
                let value = 20_000 + iteration;
                loop {
                    match map.try_insert_bounded(moving, value) {
                        InsertResult::Inserted => break,
                        InsertResult::Replaced(old) => {
                            assert!((20_000..30_000).contains(&old));
                            break;
                        }
                        InsertResult::Busy => thread::yield_now(),
                        InsertResult::Full => panic!("unexpected full map"),
                    }
                }

                loop {
                    match map.try_remove_bounded(&moving) {
                        RemoveResult::Removed(old) => {
                            assert!((20_000..30_000).contains(&old));
                            break;
                        }
                        RemoveResult::NotFound => break,
                        RemoveResult::Busy => thread::yield_now(),
                    }
                }
            }
        })
    };

    first.join().expect("first probe-origin worker panicked");
    second.join().expect("second probe-origin worker panicked");

    assert_eq!(map.get(&blocker), Some(7));
    if let Some(value) = map.get(&other) {
        assert!((1_000..11_000).contains(&value));
    }
    if let Some(value) = map.get(&moving) {
        assert!((20_000..30_000).contains(&value));
    }
}
