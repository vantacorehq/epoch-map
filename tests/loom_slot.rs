//! Small-state Loom model of the slot reader/writer handshake used by EpochMap.
//! This checks the ordering protocol independently of the production atomics.

use loom::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use loom::thread;

const OCCUPIED: usize = 2;
const BUSY: usize = 1;

struct ModelSlot {
    state: AtomicUsize,
    readers: AtomicUsize,
    active_readers: AtomicUsize,
    value: AtomicUsize,
    writer_active: AtomicBool,
}

#[test]
fn writer_never_mutates_value_while_a_reader_holds_a_pin() {
    loom::model(|| {
        let slot = Arc::new(ModelSlot {
            state: AtomicUsize::new(OCCUPIED),
            readers: AtomicUsize::new(0),
            active_readers: AtomicUsize::new(0),
            value: AtomicUsize::new(11),
            writer_active: AtomicBool::new(false),
        });

        let reader_slot = Arc::clone(&slot);
        let reader = thread::spawn(move || {
            if reader_slot.state.load(Ordering::SeqCst) != OCCUPIED {
                return;
            }

            reader_slot.readers.fetch_add(1, Ordering::SeqCst);
            if reader_slot.state.load(Ordering::SeqCst) == OCCUPIED {
                reader_slot.active_readers.fetch_add(1, Ordering::SeqCst);
                let observed = reader_slot.value.load(Ordering::Relaxed);
                assert!(observed == 11 || observed == 29);
                reader_slot.active_readers.fetch_sub(1, Ordering::SeqCst);
            }
            reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
        });

        let writer_slot = Arc::clone(&slot);
        let writer = thread::spawn(move || {
            if writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                while writer_slot.readers.load(Ordering::SeqCst) != 0 {
                    thread::yield_now();
                }
                writer_slot.writer_active.store(true, Ordering::SeqCst);
                assert_eq!(writer_slot.active_readers.load(Ordering::SeqCst), 0);
                writer_slot.value.store(29, Ordering::Relaxed);
                writer_slot.writer_active.store(false, Ordering::SeqCst);
                writer_slot.state.store(OCCUPIED, Ordering::SeqCst);
            }
        });

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(slot.state.load(Ordering::SeqCst), OCCUPIED);
        assert_eq!(slot.value.load(Ordering::Relaxed), 29);
        assert_eq!(slot.readers.load(Ordering::SeqCst), 0);
        assert_eq!(slot.active_readers.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn a_reader_that_races_with_busy_publication_never_reads_the_mutating_value() {
    loom::model(|| {
        let slot = Arc::new(ModelSlot {
            state: AtomicUsize::new(OCCUPIED),
            readers: AtomicUsize::new(0),
            active_readers: AtomicUsize::new(0),
            value: AtomicUsize::new(11),
            writer_active: AtomicBool::new(false),
        });

        let reader_slot = Arc::clone(&slot);
        let reader = thread::spawn(move || {
            if reader_slot.state.load(Ordering::SeqCst) == OCCUPIED {
                reader_slot.readers.fetch_add(1, Ordering::SeqCst);
                let state = reader_slot.state.load(Ordering::SeqCst);
                if state == OCCUPIED {
                    assert!(!reader_slot.writer_active.load(Ordering::SeqCst));
                    let value = reader_slot.value.load(Ordering::Relaxed);
                    assert!(value == 11 || value == 29);
                }
                reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
            }
        });

        let writer_slot = Arc::clone(&slot);
        let writer = thread::spawn(move || {
            if writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                while writer_slot.readers.load(Ordering::SeqCst) != 0 {
                    thread::yield_now();
                }
                writer_slot.writer_active.store(true, Ordering::SeqCst);
                writer_slot.value.store(29, Ordering::Relaxed);
                writer_slot.writer_active.store(false, Ordering::SeqCst);
                writer_slot.state.store(OCCUPIED, Ordering::SeqCst);
            }
        });

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(slot.value.load(Ordering::Relaxed), 29);
        assert_eq!(slot.readers.load(Ordering::SeqCst), 0);
    });
}
