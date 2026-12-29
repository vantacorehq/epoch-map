#![cfg(kani)]

use epoch_map::EpochMap;

#[kani::proof]
#[kani::unwind(256)]
fn bounded_insert_replace_remove_preserves_observable_state() {
    let map = EpochMap::<u8, u8, 4>::new();
    let key: u8 = kani::any();
    let first: u8 = kani::any();
    let second: u8 = kani::any();

    assert_eq!(map.try_insert(key, first), Ok(None));
    assert_eq!(map.get(&key), Some(first));
    assert_eq!(map.try_insert(key, second), Ok(Some(first)));
    assert_eq!(map.get(&key), Some(second));
    assert_eq!(map.remove(&key), Some(second));
    assert_eq!(map.get(&key), None);
    assert_eq!(map.len(), 0);
    assert_eq!(map.retired(), 1);
}

#[kani::proof]
#[kani::unwind(256)]
fn bounded_collision_chain_survives_tombstone_and_reclaims_when_empty() {
    let map = EpochMap::<u8, u8, 4>::new();
    // 0 and 3 map to the same initial bucket for capacity four.
    let first = 0u8;
    let second = 3u8;

    assert_eq!(map.try_insert(first, 11), Ok(None));
    assert_eq!(map.try_insert(second, 22), Ok(None));
    assert_eq!(map.remove(&first), Some(11));

    // The first slot is a tombstone; reclaiming it would break the probe chain.
    assert_eq!(map.try_advance_and_reclaim(), 0);
    assert_eq!(map.get(&second), Some(22));

    assert_eq!(map.remove(&second), Some(22));
    assert_eq!(map.try_advance_and_reclaim(), 2);
    assert_eq!(map.get(&first), None);
    assert_eq!(map.get(&second), None);
    assert_eq!(map.len(), 0);
    assert_eq!(map.retired(), 0);
}
