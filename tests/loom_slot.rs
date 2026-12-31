//! Small-state Loom model of the slot reader/writer handshake used by EpochMap.

use loom::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Barrier,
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
        let rendezvous = Arc::new(Barrier::new(2));

        let reader_slot = Arc::clone(&slot);
        let reader_barrier = Arc::clone(&rendezvous);
        let reader = thread::spawn(move || {
            reader_slot.readers.fetch_add(1, Ordering::SeqCst);
            reader_barrier.wait();
            if reader_slot.state.load(Ordering::SeqCst) == OCCUPIED {
                assert_eq!(reader_slot.value.load(Ordering::Relaxed), 11);
            }
            reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
        });

        let writer_slot = Arc::clone(&slot);
        let writer = thread::spawn(move || {
            rendezvous.wait();
            writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap();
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
fn reader_entering_after_busy_publication_never_reads_the_payload() {
    loom::model(|| {
        let slot = Arc::new(ModelSlot {
            state: AtomicUsize::new(OCCUPIED),
            readers: AtomicUsize::new(0),
            value: AtomicUsize::new(11),
        });
        let rendezvous = Arc::new(Barrier::new(2));

        let writer_slot = Arc::clone(&slot);
        let writer_barrier = Arc::clone(&rendezvous);
        let writer = thread::spawn(move || {
            writer_slot
                .state
                .compare_exchange(OCCUPIED, BUSY, Ordering::SeqCst, Ordering::SeqCst)
                .unwrap();
            writer_barrier.wait();
            while writer_slot.readers.load(Ordering::SeqCst) != 0 {
                thread::yield_now();
            }
            writer_slot.value.store(29, Ordering::Relaxed);
            writer_slot.state.store(OCCUPIED, Ordering::SeqCst);
        });

        let reader_slot = Arc::clone(&slot);
        let reader = thread::spawn(move || {
            reader_slot.readers.fetch_add(1, Ordering::SeqCst);
            rendezvous.wait();
            assert_eq!(reader_slot.state.load(Ordering::SeqCst), BUSY);
            reader_slot.readers.fetch_sub(1, Ordering::SeqCst);
        });

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(slot.state.load(Ordering::SeqCst), OCCUPIED);
        assert_eq!(slot.value.load(Ordering::Relaxed), 29);
        assert_eq!(slot.readers.load(Ordering::SeqCst), 0);
    });
}
