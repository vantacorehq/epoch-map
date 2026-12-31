//! Small-state Loom model of the slot reader/writer handshake used by EpochMap.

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
    value: AtomicUsize,
}

#[test]
fn writer_waits_for_a_reader_that_pinned_before_busy_publication() {
    loom::model(|| {
        let slot = Arc::new(ModelSlot {
            state: AtomicUsize::new(OCCUPIED),
            readers: AtomicUsize::new(0),
            value: AtomicUsize::new(11),
        });
        let reader_ready = Arc::new(AtomicBool::new(false));
        let writer_started = Arc::new(AtomicBool::new(false));

        let reader_slot = Arc::clone(&slot);
        let reader_ready_signal = Arc::clone(&reader_ready);
        let writer_started_signal = Arc::clone(&writer_started);
        let reader = thread::spawn(move || {
            reader_slot.readers.fetch_add(1, Ordering::SeqCst);
            reader_ready_signal.store(true, Ordering::SeqCst);
            while !writer_started_signal.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            assert_eq!(reader_slot.state.load(Ordering::SeqCst), BUSY);
            reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
        });

        let writer_slot = Arc::clone(&slot);
        let writer_ready_signal = Arc::clone(&reader_ready);
        let writer_started_signal = Arc::clone(&writer_started);
        let writer = thread::spawn(move || {
            while !writer_ready_signal.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap();
            writer_started_signal.store(true, Ordering::SeqCst);
            while writer_slot.readers.load(Ordering::SeqCst) != 0 {
                thread::yield_now();
            }
            writer_slot.value.store(29, Ordering::Relaxed);
            writer_slot.state.store(OCCUPIED, Ordering::SeqCst);
        });

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(slot.state.load(Ordering::SeqCst), OCCUPIED);
        assert_eq!(slot.value.load(Ordering::Relaxed), 29);
        assert_eq!(slot.readers.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn reader_entering_after_busy_publication_never_observes_partial_payload() {
    loom::model(|| {
        let slot = Arc::new(ModelSlot {
            state: AtomicUsize::new(OCCUPIED),
            readers: AtomicUsize::new(0),
            value: AtomicUsize::new(11),
        });
        let writer_started = Arc::new(AtomicBool::new(false));

        let writer_slot = Arc::clone(&slot);
        let writer_started_signal = Arc::clone(&writer_started);
        let writer = thread::spawn(move || {
            writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap();
            writer_started_signal.store(true, Ordering::SeqCst);
            while writer_slot.readers.load(Ordering::SeqCst) != 0 {
                thread::yield_now();
            }
            writer_slot.value.store(29, Ordering::Relaxed);
            writer_slot.state.store(OCCUPIED, Ordering::SeqCst);
        });

        let reader_slot = Arc::clone(&slot);
        let writer_started_signal = Arc::clone(&writer_started);
        let reader = thread::spawn(move || {
            while !writer_started_signal.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            reader_slot.readers.fetch_add(1, Ordering::SeqCst);
            let state = reader_slot.state.load(Ordering::SeqCst);
            if state == OCCUPIED {
                assert_eq!(reader_slot.value.load(Ordering::Relaxed), 29);
            } else {
                assert_eq!(state, BUSY);
            }
            reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
        });

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(slot.state.load(Ordering::SeqCst), OCCUPIED);
        assert_eq!(slot.value.load(Ordering::Relaxed), 29);
        assert_eq!(slot.readers.load(Ordering::SeqCst), 0);
    });
}
