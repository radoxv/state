# API Design Guidelines — `radoxv/state`

Design rules and review checklist for public APIs in `radoxv/state`, aligned
with **V Design Standard 0.2**. Approved behavioural guarantees live in
`.drift/contracts/state-*.toml`; this document governs naming, error contracts,
policies, ownership, and evolution.

## 1. Core Principles

1. **Native first & progressive dogfooding.** Reuse V's native `[]u8`, `string`,
   `?T`, `!T`, `IError` and published upstream ecosystem primitives
   (`base.errors`, `base.context`, `base.resources`, `memory`, `codec`,
   `storage.pages`, `storage.journal`, `tasks.resilience`) rather than
   duplicating parallel retry, clock, checksum, or journal types.
2. **Concrete types before interfaces.** Prefer concrete generic types
   (`Machine[S, E]`, `Transition[S]`, `Snapshot[S]`, `Event[E]`), explicit
   function pointers with `user_data voidptr`, and zero-allocation read-only
   views (`EffectView`, `ReceiptView`) over heap-boxed interfaces that leak
   under `-gc none`.
3. **Mechanism over policy.** Never hide defaults inside library code. Callers
   must explicitly specify `SequencePolicy`, `DuplicatePolicy`,
   `CapacityPolicy`, `InvariantPolicy`, `UncertainRecoveryPolicy`,
   `StepIdempotency`, `RetryMatchPolicy`, `clock_epoch`, `DurabilityMode`,
   `ChecksumPolicy`, `RecoveryMode`, `tasks.resilience.RetryPolicy`, clock
   source, schema version, and all bounded ceilings. Zero values and `.unset`
   enums fail closed.
4. **One wrapper per signature.** Never invent `!?T`. Local pure lookups return
   `?ReceiptView` / `?TimerStatus` / `?u64`. Fallible operations return `!T`
   with explicit disposition enums (`StepDisposition`, `RecordOutcome`) when
   multiple normal outcomes exist.
5. **Strict purity in `state`, honest durability in `state.workflow`.** Root
   `state` performs zero I/O and imports only `base.errors` and `memory`.
   `state.workflow` delegates durability to `storage.journal` and never claims
   magic exactly-once execution for external side effects.
6. **Error atomicity.** Rejected transitions, invariant failures, policy
   breaches, nondeterministic replays, and pre-dispatch cancellations leave
   live state unchanged and free all staging allocations. Post-dispatch crashes
   surface `.uncertain` honestly rather than fabricating rollback of external
   side effects.
7. **Strictly acyclic Phase-07 DAG.** Enforced by `python3 tools/check_imports.py`
   with zero bare submodule imports and zero downstream/dev imports in
   production.

## 2. Public Naming Dictionary

Use English identifiers: `snake_case` for functions/fields and `PascalCase` for
types. Avoid vague names (`Manager`, `Engine`, `Helper`, `Service`, `Impl`).

| Verb / Name | Meaning in `radoxv/state` | Avoid using for |
| --- | --- | --- |
| `new_*` | Construct an in-memory coordinator/structure (`new_machine`, `new_receipt_ledger`, `new_snapshot`, `new_revision`) | Opening OS files or spawning threads |
| `start_*` / `resume_*` | Create a new durable `workflow.Run` or reopen and replay an existing one from `storage.journal` | Pure in-memory value allocation |
| `transition` / `step` | Evaluate a pure deterministic state transition producing `Transition[S]` + declarative `Effect`s | Performing I/O inside a reducer |
| `emit` | Stage a declarative `EffectSpec` inside `EffectCollector` | Executing a side effect |
| `replay` | Deterministically fold events from a `Snapshot[S]` or replay journal history | Blindly re-invoking external side effects |
| `snapshot` / `restore` | Capture or restore a versioned, revision-aligned `Snapshot[S]` | Returning a live mutable alias |
| `reconcile` / `reconcile_step` / `reconcile_compensation` | Explicitly resolve an `.uncertain` receipt, step, or saga compensation | Silently overwriting conflicting terminal receipts |
| `execute_step` / `apply_effect` | Execute or replay a keyed durable workflow step (or bridge a `state.EffectView`) | Unkeyed non-idempotent side effects |
| `schedule_timer` / `cancel_timer` / `poll_timers` | Persist, cancel, and deterministically fire monotonic workflow timers | Sleeping or spawning timer threads |
| `register_compensation` / `compensate` | Register and run LIFO durable saga compensations | Automatic rollback of committed external actions |
| `checkpoint` / `compact` | Persist a `WFS1` snapshot in `storage.journal` and safely compact journal history | Truncating uncheckpointed history |
| `sync` | Flush the underlying journal up to its declared `DurabilityMode` | Implying hardware write-back cache immunity |
| `close` / `destroy` | Idempotent teardown releasing journal handles and heap memory under `-gc none` | Silently completing an active run |

## 3. Absence, Errors, and Codes

- Use `?T` ONLY for pure local non-fallible lookups (`ReceiptLedger.get`,
  `QuarantineLedger.get`, `QuarantineLedger.receipt`, `Run.step_receipt`,
  `Run.timer_status`, `Run.next_timer_due_ns`).
- Use `!T` with disjoint local codes (`70000..70099` for `state`,
  `70100..70199` for `state.workflow`) paired with canonical `base.errors.Code`
  categories via `errors.new_literal(...)`.
- Control flow and tests MUST discriminate on `errors.code_of(err)` and
  `errors.category_of(err)`, never by parsing error message strings.

## 4. API Review Checklist

- [ ] Upstream `base`, `memory`, `codec`, `storage`, and `tasks` primitives reused directly where applicable.
- [ ] Every policy enum has `.unset` as zero value and fails closed; every config validates bounds before allocating.
- [ ] Pure `state` imports ONLY `base.errors` and `memory`; zero I/O or hidden global state.
- [ ] External side-effect crash semantics (`.mark_uncertain` vs `.retry_if_deduplicated`) and journal durability tiers are stated honestly.
- [ ] Ownership, views, error atomicity, and idempotent `close()`/`destroy()` pass `make lsan` (0 leaks) and `make lint` (0 diagnostics).
- [ ] Unit, negative, crash-reopen, fault-injection, law/oracle tests, module docs, and DRIFT contracts agree.
