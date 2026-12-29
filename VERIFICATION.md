# Verification contract

This document separates properties that are specified, properties exercised by executable models, and properties that remain outside the current proof boundary.

## State model

Each slot has one of four encoded states:

| State | Meaning | Permitted next states |
|---|---|---|
| EMPTY | No key is published in this slot | BUSY |
| BUSY | A writer exclusively owns the slot | OCCUPIED, TOMBSTONE, or the prior state on guard drop |
| OCCUPIED | Key/value pair is published | BUSY |
| TOMBSTONE | Key was removed; probe-chain continuity is retained | BUSY or EMPTY after safe reclamation |

The principal sequential invariants are:

1. Every OCCUPIED slot contains exactly one published key/value word pair.
2. A successful insertion or replacement publishes the value before publishing OCCUPIED.
3. A reader returns a value only after validating OCCUPIED across the reader-count handshake.
4. A TOMBSTONE is not converted to EMPTY while a later occupied slot still depends on that probe-chain prefix.
5. Reclamation and clear do not mutate slots while an admitted operation or registered batch is active.
6. At quiescence, `live_count` equals the number of OCCUPIED slots and `retired_count` equals the number of TOMBSTONE slots.

## Executable verification

- `tests/kani.rs` contains bounded symbolic proofs for insert/replace/remove and a colliding probe chain.
- `tests/deterministic_model.rs` replays a fixed xorshift64* stream against a `BTreeMap` reference model. The seed and step count are constants; failures report the first divergent step.
- `.github/workflows/kani.yml` runs Kani proofs independently from the ordinary CI matrix.

## Proof boundary

These checks are bounded proofs and deterministic software-level simulations. They are not a proof of all possible executions for arbitrary capacity, all CPU memory models, compiler correctness, DMA behavior, physical RAM bit flips, storage-device firmware, or hardware failure recovery.

The implementation currently uses `no_std + alloc`; construction allocates the slot table once. The present public API is not a zero-allocation construction API, and its spinning paths do not establish wait-free or lock-free progress. Those claims require separate API and progress proofs before they can be made.
