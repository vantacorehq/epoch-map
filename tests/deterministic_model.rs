use epoch_map::{EpochMap, MapFull};
use std::collections::BTreeMap;

fn next(state: &mut u64) -> u64 {
    // Fixed xorshift64* stream: no wall clock, OS entropy, or external RNG.
    *state ^= *state >> 12;
    *state ^= *state << 25;
    *state ^= *state >> 27;
    state.wrapping_mul(0x2545_f491_4f6c_dd1d)
}

#[test]
fn seeded_state_machine_matches_reference_model() {
    const CAPACITY: usize = 64;
    const STEPS: usize = 20_000;
    const SEED: u64 = 0x5641_4e54_4143_4f52;

    let map = EpochMap::<u64, u64, CAPACITY>::new();
    let mut reference = BTreeMap::<u64, u64>::new();
    let mut seed = SEED;

    for step in 0..STEPS {
        let key = next(&mut seed) % 96;
        let value = next(&mut seed);
        match next(&mut seed) % 5 {
            0 | 1 => {
                if reference.contains_key(&key) || reference.len() < CAPACITY {
                    let expected = reference.insert(key, value);
                    assert_eq!(
                        map.try_insert(key, value),
                        Ok(expected),
                        "insert mismatch at step {step}"
                    );
                } else {
                    assert_eq!(
                        map.try_insert(key, value),
                        Err(MapFull),
                        "full-table mismatch at step {step}"
                    );
                }
            }
            2 => {
                let expected = reference.remove(&key);
                let actual = map.remove(&key);
                assert_eq!(actual, expected, "remove mismatch at step {step}");
            }
            3 => {
                assert_eq!(
                    map.get(&key),
                    reference.get(&key).copied(),
                    "get mismatch at step {step}"
                );
            }
            _ => {
                if let Some(&expected) = reference.get(&key) {
                    assert_eq!(
                        map.try_get_or_insert(key, value),
                        Ok(expected),
                        "existing-key mismatch at step {step}"
                    );
                } else if reference.len() < CAPACITY {
                    assert_eq!(
                        map.try_get_or_insert(key, value),
                        Ok(value),
                        "insert-if-absent mismatch at step {step}"
                    );
                    reference.insert(key, value);
                } else {
                    assert_eq!(
                        map.try_get_or_insert(key, value),
                        Err(MapFull),
                        "full get-or-insert mismatch at step {step}"
                    );
                }
            }
        }

        assert_eq!(map.len(), reference.len(), "length mismatch at step {step}");
        for (&expected_key, &expected_value) in &reference {
            assert_eq!(
                map.get(&expected_key),
                Some(expected_value),
                "lost key at step {step}"
            );
        }

        if step % 127 == 0 {
            let _ = map.try_advance_and_reclaim();
        }
    }

    let _ = map.try_advance_and_reclaim();
    assert_eq!(map.len(), reference.len());
    for (&key, &value) in &reference {
        assert_eq!(map.get(&key), Some(value));
    }
}
