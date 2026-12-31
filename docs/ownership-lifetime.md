# Ownership, Lifetime (`-gc none`), Error Atomicity, and Durability — `radoxv/state`

This document defines memory ownership, invalidation rules, error atomicity,
single-owner concurrency boundaries, and honest durability / side-effect
reconciliation guarantees for `radoxv/state` under both **V default GC** and
**`-gc none`** (verified locally with **0 leaks** and **0 ASan/UBSan findings**
via `make lsan`, and **0 `vlint` diagnostics** via `make lint`).

V does not enforce affine/move-only lifetimes or automatic RAII destructors.
`radoxv/state` establishes deterministic resource cleanup through single-owner
contracts, explicit owned-vs-view type separation, strictly idempotent
`close()`/`destroy()`, zero-closure `user_data voidptr` callbacks, and
static-literal `StructuredError` returns.

---

## 1. Dual-Mode Ownership Matrix (GC Default & `-gc none`)

| Category | Public types | Cleanup under `-gc none` | Copy rule |
|---|---|---|---|
| **Value (0 heap)** | `Revision`, `EventMeta` (input struct), `Event[E]` (when `E` is value), `EffectSpec` (input struct), `EffectKind`, `SequencePolicy`, `DuplicatePolicy`, `CapacityPolicy`, `InvariantPolicy`, `ReceiptStatus`, `ReceiptSpec` (input struct), `RecordOutcome`, `ReplayResult[S]` (value `S`), `MachineConfig`, `TransitionConfig`, `MachineStats`, `ReceiptLedgerConfig`, `RunStatus`, `UncertainRecoveryPolicy`, `StepIdempotency`, `RetryMatchPolicy`, `TimerStatus`, `StepDisposition`, `CompensationStatus`, `CheckpointPolicy`, `CheckpointStatus`, `CheckpointConfig`, `CheckpointOutcome`, `CheckpointStats`, `RunConfig`, `RunStats`, `StepSpec` (input struct), `EffectApplyOptions` (input struct), `CompensationSpec` (input struct), `CompensationReport` | None | Freely copyable |
| **Non-owning view (0 heap, borrowed)** | `EffectView`, `ReceiptView`, `StepAttempt`, `Effect.target()`, `Effect.idempotency_key()`, `Effect.payload_view()`, `StepResult.payload_view()`, `StepOutcome.payload_view()`, `StepOutcome.timer_id_view()`, `TimerPollReport.fired_id_at()`, `Run.run_id()`, `Run.workflow_name()`, `Run.output_view()` | **Never free/destroy** | Valid only while the owning `Effect`, `Transition[S]`, `ReceiptLedger`, `StepResult`, `StepOutcome`, `TimerPollReport`, or `Run` remains alive and unmutated (for `StepAttempt` and `RetryClassifyFn`'s `IError`, strictly during the callback invocation) |
| **Single-owner heap container / handle** | `Effect`, `EffectCollector`, `Transition[S]`, `Snapshot[S]`, `Machine[S, E]`, `ReceiptLedger`, `StepResult`, `StepOutcome`, `TimerPollReport`, `workflow.Run` | Call `destroy()` idempotently under `-gc none` (for `workflow.Run`, call `close()` first if you need to inspect OS close/flush errors) | **Single owner only:** never destroy shallow struct copies; use `Effect.clone()` or `Snapshot.clone()` when an independent copy is needed |

### Transitively Value-Semantic `S` Contract (`Machine[S, E]`, `Transition[S]`, `Snapshot[S]`)
`Machine[S, E]`, `Transition[S]`, and `Snapshot[S]` copy and return `S` by value.
Snapshot isolation, pure non-aliasing transitions, and automatic error-atomic
rollback require **`S` to be transitively value-semantic** (scalars, booleans,
enums, fixed-width value structs, or opaque immutable IDs with zero mutable
heap aliases). Callers who place mutable heap references inside `S` forfeit
aliasing isolation and automatic rollback of those external allocations.
`Machine.user_data` must outlive the `Machine`.

---

## 2. Explicit Resource Lifetimes & Invalidation

1. **`EffectCollector` Staging Cleanup:** `transition()` and `Machine.step()`
   construct an internal `EffectCollector` before calling `ReducerFn`. Every
   `EffectSpec` passed to `emit()` is deep-cloned (`target`, `idempotency_key`,
   `payload`). If the reducer fails OR `InvariantFn` rejects the candidate next
   state, the staged effects are destroyed immediately before returning the
   error (0 leaked bytes under `-gc none`).
2. **`Transition[S].take_effects()` Ownership Transfer:** Calling
   `take_effects()` transfers ownership of the `[]Effect` slice to the caller
   and empties `Transition`'s internal slice. The caller MUST call
   `eff.destroy()` on each element and `unsafe { effs.free() }` under `-gc none`.
   If `take_effects()` is NOT called, `Transition.destroy()` destroys every
   remaining `Effect` and frees the backing array idempotently.
3. **`StepResult` Ownership Transfer:** A `StepFn` returns an owned `StepResult`
   (created via `step_result_from_bytes(...)` or `empty_step_result()`).
   `Run.execute_step` takes ownership of `StepResult`, clones/encodes its bytes
   into the journal and `StepOutcome`, and destroys `StepResult` before
   returning (on both success and journal-write error paths).
4. **`workflow.Run` & Underlying `storage.journal.Journal`:** `Run` owns its
   `storage.journal.Journal` exclusively. `Run.close() !` closes the underlying
   journal (propagating OS close errors); subsequent mutating/query operations
   on a closed `Run` fail closed with `err_closed` (`70103`). `Run.destroy()`
   closes any still-open journal, frees all step/timer/compensation records,
   receipt ledger entries, and owned strings/buffers, and zeroes internal state
   so repeated `destroy()` calls are strictly idempotent.
5. **Clock Lifetime (`MonotonicClockRef`):** `RunConfig.clock` and
   `RetryPolicy.clock` borrow a `base.context.MonotonicClockRef`. When backed by
   `base.clock.ManualClock`, the `ManualClock` MUST outlive every `Run` that
   references its `monotonic_source()`.
6. **`QuarantineLedger`:** owns its retained generations, target IDs, reasons, keys and receipts until idempotent `destroy()`. Entry and receipt views borrow ledger storage; a caller must copy their bytes before persisting them independently. A purge callback borrows its target ID only for the call.

---

## 3. Single-Owner Concurrency Contract

- `state.Machine[S, E]`, `state.ReceiptLedger`, `state.QuarantineLedger`, and `state.workflow.Run`
  are **single-owner / externally synchronized** types with **zero hidden
  background threads**.
- Pure functions (`state.transition`, `state.replay`,
  `workflow.compute_retry_delay_ns`) hold zero mutable global state and are
  safely callable concurrently across threads on disjoint inputs.
- Because `radoxv/state` spawns no background threads, `run_tsan` is `false` in
  CI; thread-safe concurrency coordination belongs in `radoxv/tasks`.

---

## 4. Error Atomicity Matrix

| Module | Operations | State guaranteed on error |
|---|---|---|
| `state` | `transition`, `Machine.step`, `Machine.restore`, `Machine.replay` | State `S`, `Revision`, `last_seq`, dedup table, and counters remain 100% unchanged; any effects emitted before reducer/invariant failure are freed with 0 leaks |
| `state` | `ReceiptLedger.record`, `ReceiptLedger.reconcile` | Existing receipt entries, statuses, payloads, and capacity count remain 100% unchanged on conflict, limit-exceeded, or invalid input |
| `state` | `QuarantineLedger.logical_delete`, `restore`, `purge_expired` | Invalid arguments and rejected transitions leave entries and receipts unchanged. Callback failure leaves that entry quarantined with no purge receipt; prior successful entries are not rolled back. The caller owns external retry safety and persistence. |
| `state.workflow` | `start_*`, `resume_*`, `schedule_timer`, `cancel_timer`, `reconcile_step`, `register_compensation`, `complete`, `fail`, `cancel`, `checkpoint`, `compact` | Validation, context cancellation, capacity ceilings, nondeterministic replay, and invalid lifecycle state checks happen **before** journal append so failed calls leave journal and in-memory state unchanged |
| `state.workflow` | `execute_step` / `execute_step_with_budget` / `apply_effect` | Validation, nondeterminism, cancellation, and `.uncertain` guards fail BEFORE `step_dispatched` (0 journal writes, 0 `StepFn` calls). If a storage I/O fault occurs **after** `step_dispatched` succeeded and `StepFn` executed, the step is explicitly marked `.uncertain` (and run enters `.awaiting_reconciliation` under `.mark_uncertain`) rather than falsely claiming rollback of an already-dispatched external side effect. Under opt-in `.fixed_interval` or `.adaptive_cost` checkpoint policies, any post-commit snapshot or compaction fault is reported solely in `CheckpointOutcome` (`.failed` / `.compact_failed`) without rolling back, masking, or marking the already-committed step `.uncertain`, and without resetting uncheckpointed replay debt when snapshot persistence fails (note: write/sync/torn-write faults during `storage.journal.snapshot()` fence the live journal handle so subsequent new appends fail pre-dispatch with `70111` until reopened; torn snapshot tails reopen automatically under `.truncate_corrupt_tail` and fail closed with `70110` under `.strict_fail`) |
| `state.workflow` | `maybe_checkpoint` | Returns `Err` only on uninitialized (`70102`) or closed (`70103`) runs; snapshot/compaction storage, sync, or size-limit faults are reported in `CheckpointOutcome` without altering committed workflow state (underlying `storage.journal` fencing still applies on write/sync/torn-write faults) |

---

## 5. Honest Durability, Clock Timeline & Side-Effect Boundaries

1. **Journal Durability & Dispatch Barrier Conditioning:** `state.workflow.Run`
   delegates all persistence and sync barriers to `storage.journal`. Under
   `.fsync_data` / `.fsync_full`, `step_dispatched` and `comp_dispatched` are
   flushed to the OS storage driver before invoking `StepFn`/`CompensationFn`,
   subject to physical storage hardware honoring flush barriers. Under
   `.buffered_write`, records live in the OS page cache until `Run.sync()!`
   completes — protecting against process crashes where the OS survives, NOT
   against sudden power loss.
2. **External Side Effects Are Never Magically Exactly-Once:** A crash or write
   fault after dispatch cannot distinguish locally whether the external action
   committed remotely. Both steps and saga compensations surface this honestly:
   - `.non_idempotent` actions **always** become `.uncertain` ->
     `.awaiting_reconciliation` (`err_uncertain_step`) regardless of
     `RunConfig.uncertain_policy`.
   - Under `.mark_uncertain`, every unmatched dispatch requires explicit
     `reconcile_step(...)` or `reconcile_compensation(...)`.
   - Under `.retry_if_deduplicated`, resume retry is allowed **only** when the
     persisted original `StepIdempotency` is `.idempotent_only` or
     `.deduplicated_key` (honest at-least-once with caller-side deduplication).
3. **Monotonic Clock Epoch & At-Most-Once Timer Poll Reports:** `run_started`
   and `WFS1` persist `(clock_domain_id, clock_epoch, last_observed_now_ns)`.
   Reopening under a different domain/epoch or regressed clock fails closed
   with `err_clock_mismatch` (`70118`). `poll_timers` persists `timer_fired`
   durably; `TimerPollReport` delivery across a crash right after persistence
   is at-most-once, while `r.timer_status(timer_id) == .fired` remains durable.
4. **Single-Writer File Discipline:** `start_file` rejects an existing path
   with `err_invalid_state` without mutating it; `resume_file` verifies missing
   files (`err_corrupt_history`) and checks identity/clock compatibility in
   memory before invoking `.truncate_corrupt_tail`. Cross-process concurrent
   writers on the same file path are outside single-owner `Run` scope and
   require external coordination.

---

## 6. V 0.5.3 `-gc none` & `vlint` v2 Invariants

1. Zero fixed-size array fields in generic structs (`Machine[S, E]`,
   `Transition[S]`, `Snapshot[S]`, `Event[E]`).
2. Zero anonymous slice literals passed as function arguments without explicit
   named variables and `defer { unsafe { s.free() } }`.
3. Every caught `IError` is destroyed via `base.errors.destroy_error(err)` on
   every non-propagating branch (`mem-or-err-leak`), and `_ := fallible() or {}`
   is never used (`mem-or-discard-codegen-bug`).
4. Narrow-scalar Result unwraps are isolated from functions owning stack structs
   (`mem-narrow-result-leak`), and public APIs return enums/structs rather than
   scalar `!bool`.
5. `vlint.toml` (`version = 2`, `gc_none = true`, `v_version = "0.5.3"`) passes
   with **0 errors and 0 warnings** (`make lint`).
