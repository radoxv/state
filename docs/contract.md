# Behaviour Contracts and DRIFT Assurance — `radoxv/state`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and both contracts start as drafts
requiring explicit owner review and approval (`drift approve` is never executed
by agents on the owner's behalf).

## Contract Plan (4 Contracts / 30 Cases)

All 4 contracts (each `<= 12` cases with disjoint `bind.code`) use the typed
`state-api@1` profile (`.drift/profiles/state-api@1.toml`), where:
- Every case supplies explicit `when.*` inputs and documents its scenario and
  slot mapping below (DRIFT 0.3 canonical TOML forbids inline `#` comments:
  `DR-E004`);
- `then.error_code` records the stable local decimal error code as text (`""`
  on success) and `then.category` records the canonical `base.errors.Code` name
  — never fragile diagnostic prose;
- Rejected/error-atomic cases declare `writes = []`; workflow mutating cases
  declare `writes = ["journal"]` and explicit indirect arrays
  (`indirect = ["caller_step_callbacks"]` / `["caller_compensation_callbacks"]`)
  to qualify external callback effects without blocking approval (`DR-E602`);
- All DRIFT tests under `tools/drift/tests/` use qualified imports
  (`import state`, `import state.workflow`) and execute under `-W -gc none`.

| Contract file | Module | Code binding | Cases |
|---|---|---|---:|
| `.drift/contracts/state-core.toml` | `state` | `state.v`, `machine.v` | 11 |
| `.drift/contracts/state-receipts.toml` | `state` | `receipt.v` | 3 |
| `.drift/contracts/state-workflow-steps.toml` | `state.workflow` | `workflow/workflow.v` | 10 |
| `.drift/contracts/state-workflow-durable.toml` | `state.workflow` | `workflow/durable.v`, `workflow/codec.v` | 6 |

## Case Scenario & Slot Mapping Registry (30 Cases)

### `state-core` (11 Cases)

- **`state-transition-pure-and-effect-order`:** Pure `state.transition` applies `when.int_input = 10` on initial state `5` at `rev = 0`, emitting 2 declarative effects (`when.samples = ["charge", "notify"]`) -> `ok = true`, `int_output = 15` (next state), `int_secondary = 1` (next revision), `bool_output = true` (input untouched), `items = ["charge", "notify"]`.
- **`state-machine-monotonic-sequence-and-snapshot-replay`:** `Machine.step` processes 3 contiguous events (`when.samples = ["5", "7", "3"]`), captures `snap2` at `seq = 2` (including ordered dedup window), replays suffix `[redelivered ev2, ev3]` via pure `state.replay(&snap2, ...)` -> `ok = true`, `int_output = 15` (replayed state matches full fold), `int_secondary = 3` (revision == last_seq), `int_tertiary = 1` (prefix duplicate ignored across snapshot boundary!), `bool_output = true`.
- **`state-restore-replaces-dedup-and-prune-window`:** Advance `Machine` through `ev-1`, `ev-2`, capture `snap2`, advance through `ev-3`, then `restore(&snap2)` (atomically replacing dedup window so `ev-3` is NOT suppressed!) and re-apply `ev-3` (`ok = true`, `int_output = 3` rev), then `prune_dedup_before(3)` prunes `int_secondary = 2` entries leaving `int_tertiary = 1` dedup entry (`bool_output = true`).
- **`state-sequence-gap-and-schema-mismatch-atomic`:** After `seq = 1` (`val = 10`), applying `seq = when.int_arg (3)` under `.strict_contiguous` fails `70005` (`.conflict`), and applying `schema_version = when.int_extra (2)` fails `int_secondary = 70004` -> `int_output = 10` (state unchanged), `int_tertiary = 1` (revision unchanged).
- **`state-duplicate-event-reject-vs-ignore-idempotent`:** Repeating `(event_id = "ev-dup", seq = 1)` under `.reject` fails `70006` (`.conflict`, `int_output = 10`); under `.ignore_idempotent`, repeating same `(id, seq)` succeeds with `applied = false` (`bool_output = false`), `duplicate = true` (`bool_secondary = true`), `effect_count = 0` (`int_secondary = 0`), while reusing `"ev-dup"` with a DIFFERENT `seq = 2` ALWAYS fails `int_tertiary = 70006`.
- **`state-dedup-capacity-reject-vs-evict-oldest`:** With `max_dedup_ids = when.int_limit (2)`: under `.reject_when_full`, 3rd unique event fails `70008` (`.limit_exceeded`, `int_output = 2` rev unchanged); under `.evict_oldest`, 3rd succeeds with `int_secondary = 1` eviction and `bool_output = true` (`!has_seen_event("ev-1") && has_seen_event("ev-3")`).
- **`state-invariant-violation-rolls-back-atomically`:** Reducer emits 2 effects and returns negative state `when.int_input = -5` rejected by `InvariantFn` -> `Machine.step` fails `70009` (`.conflict`) atomically keeping `int_output = 10`, `int_secondary = 1` (revision unchanged), `bool_output = false` (`has_seen_event` false).
- **`state-reducer-error-cleans-effects-atomically`:** Reducer emits 1 effect then returns `err_transition_rejected` (`70010`) -> `Machine.step` fails `70010` (`.conflict`) leaving `int_output = 10`, `int_secondary = 1`, `bool_output = false`.
- **`state-invalid-effect-and-duplicate-key-rejected`:** Emitting `.unset` kind fails `70007`, empty key/target fails `70007`, non-timer `delay_ns > 0` fails `70007`, duplicate intra-transition `idempotency_key` fails `70007` (`.invalid_input`), and emitting `when.int_limit + 1` effects fails `int_secondary = 70008` (`.limit_exceeded`), leaving `int_output = 0` revision unchanged (`bool_output = true`).
- **`state-snapshot-restore-validation-and-invariant-rejected`:** Valid `Snapshot` restores `int_output = 42` at `rev = when.int_arg (4)`; zero-value `Snapshot{}` fails `70014` (`.invalid_input`); inconsistent `new_snapshot(rev=0, last_seq=5)` fails `70014`; schema mismatch fails `int_secondary = 70004`; invariant-violating snapshot fails `int_tertiary = 70009` (`err_invariant_violated`, distinct from `70014`) preserving `42` (`bool_output = true`).
- **`state-zero-value-and-unset-policy-rejected`:** Zero-value `Machine{}.step(...)` fails `70002` (`.invalid_input`), zero-value `ReceiptLedger{}.record(...)` fails `int_secondary = 70002`, and `.unset` `MachineConfig` fails `int_output = 70001`.

### `state-receipts` (3 Cases)

- **`state-receipt-ledger-idempotent-and-conflict-rejected`:** Recording `.succeeded` receipt for `when.text_arg ("k-pay")` with `when.text_extra ("ok")` twice returns `.idempotent_hit` (`bool_output = true`), while re-recording `"k-pay"` with conflicting payload fails `70012` (`.conflict`) preserving `text_output = "ok"`.
- **`state-receipt-uncertain-requires-explicit-reconcile`:** Recording `.uncertain` receipt for `when.text_arg ("k-unc")` rejects blind `record(..., .succeeded)` with `70012` (`.conflict`), while explicit `reconcile(key, .succeeded, ...)` succeeds (`bool_output = true`) and yields terminal `text_output = "resolved"`.
- **`state-receipt-reconcile-absent-and-evict-protects-nonterminal`:** `reconcile` on absent key fails `70013` (`.not_found`); invalid reconcile target `.uncertain` fails `int_secondary = 70012`; filling a `max_entries = when.int_limit (2)` `.evict_oldest` ledger with 2 `.uncertain`/`.pending` entries and inserting a 3rd fails `int_tertiary = 70008` (`err_limit_exceeded`) without evicting non-terminal entries (`int_output = 2`, `bool_output = true`).

### `state-workflow-steps` (10 Cases)

- **`workflow-step-execute-and-idempotent-replay`:** Execute step `when.text_arg ("charge")` (`key = when.text_extra ("k-chg-1")`, verifying `StepAttempt` forwards `run_id`, `step_name`, `idempotency_key`, `attempt`, `input`) -> `calls == 1`; reopen via `resume_memory_from_bytes` and re-execute same step -> `ok = true`, `bool_output = true` (`replayed == true`), `int_output = 1` (total calls unchanged), `text_output = "charged"`.
- **`workflow-nondeterministic-replay-detected`:** After persisting `key = when.text_extra ("k-det")` with `step_name = "charge"`, `idempotency = .deduplicated_key`, `effect_id`, and exact input `"amt=10"`, replaying with altered step name, altered idempotency, altered `effect_id`, or single-byte-altered input `"amt=11"` fails `70113` (`.conflict`) with `int_output = 1` (zero re-execution) and `bool_output = true`.
- **`workflow-retry-backoff-cap-jitter-and-timer-resume`:** Step fails retryably on attempt 1 under `tasks.resilience.RetryPolicy` (`seed = when.int_arg (42)`, `max_attempts = 3`, `.exponential`, `.full` jitter) -> `disposition == .scheduled_retry`, persisted `next_retry_at_ns - now_ns` equals exact oracle `resilience.compute_backoff_ns` (`bool_output = true`), early retry before `next_retry_at_ns` returns `.scheduled_retry` without invoking `StepFn` (`int_output = 1`), reopen + advance `ManualClock` + retry succeeds on attempt `int_secondary = 2` (`bool_secondary = true`).
- **`workflow-retry-exhaustion-and-budget-quota`:** Exhausting `max_attempts = when.int_limit (2)` fails `70114` (`.unavailable`) with `int_output = 2` attempts and `.failed_permanent` receipt (`bool_output = true`); with a zero-token `base.resources.Quota`, `execute_step_with_budget` runs attempt 1 (`int_tertiary = 1`) and denies the retry with `int_secondary = 70115` (`err_retry_budget_exhausted`).
- **`workflow-crash-after-dispatch-mark-uncertain-blocks-double-exec`:** Inject one-shot `io_write_error` (`after_ops: 1`, so `step_dispatched` persists, `StepFn` runs once, `step_completed` fails `int_secondary = 70111`); BOTH live handle re-call AND reopened handle under `.mark_uncertain` enter `.awaiting_reconciliation` and refuse blind `execute_step` with `70112` (`.conflict`, `int_output = 1` call total, `bool_secondary = true`), and after `reconcile_step(..., .succeeded, "reconciled")` returns `text_output = "reconciled"` (`bool_output = true`).
- **`workflow-non-idempotent-step-blocks-auto-retry-even-under-dedup-policy`:** A `.non_idempotent` step interrupted after `step_dispatched` and reopened under `UncertainRecoveryPolicy.retry_if_deduplicated` STILL fails closed with `70112` (`.conflict`) and `int_output = 1` call total (zero automatic re-execution), and attempting to upgrade its `StepIdempotency` to `.deduplicated_key` on resume fails `int_secondary = 70113`.
- **`workflow-crash-after-dispatch-retry-if-deduplicated`:** Crash after `step_dispatched` for a `.deduplicated_key` step reopened under `.retry_if_deduplicated` -> `execute_step` retries cleanly as attempt `int_secondary = 2`, `int_output = 2` total calls, `ok = true`, `text_output = "dedup-ok"`.
- **`workflow-corrupt-history-and-torn-tail-recovery`:** Torn journal tail under `.strict_fail` fails `70110` (`.corrupt`), while `.truncate_corrupt_tail` recovers valid prefix (`bool_output = true`); mid-log byte flip and corrupt `WFS1` after `compact()` fail `70110` (`bool_secondary = true`), and `run_id` mismatch fails `int_secondary = 70119` (`err_identity_mismatch`).
- **`workflow-apply-state-effect-bridge-and-cancellation`:** Apply declarative `state.EffectView` items (`.command`, `.schedule_timer`, `.compensate`) via `Run.apply_effect` observing all 3 distinct `StepDisposition` outcomes (`items = ["executed", "timer_scheduled", "compensation_registered"]`, `int_output = 3`), `.unset` effect fails `int_tertiary = 70104`, and canceled `base.context.Context` fails `70106` (`.canceled`) with `int_secondary = 0` journal writes added.
- **`workflow-zero-value-unset-policy-and-closed-rejected`:** Zero-value `Run{}` fails `70102` (`.invalid_input`), `.unset` `RunConfig` fails `int_output = 70101`, and closed `Run` fails `int_secondary = 70103`.

### `state-workflow-durable` (6 Cases)

- **`workflow-persistent-timers-survive-reopen-and-cancel`:** Schedule `t1` (`+50ms`) and `t2` (`+20ms`), cancel `t1`, reopen from journal bytes, advance `ManualClock` by `when.int_arg (30)` ms, `poll_timers` -> `ok = true`, `int_output = 1` fired, `items = ["t2"]`, `bool_output = true` (`t1` stayed `.canceled`), `bool_secondary = false` (`next_timer_due_ns` is `none`).
- **`workflow-timer-idempotent-replay-and-conflict-rejected`:** Schedule `t1` (`delay_ns = 1000`), advance clock, re-call `schedule_timer("t1", 1000)` -> returns original `fire_at_ns` idempotently (`bool_output = true`, `int_output = 2000`); calling `schedule_timer("t1", 2000)` fails `70116` (`.conflict`), and `cancel_timer("missing")` fails `int_secondary = 70116`.
- **`workflow-clock-domain-epoch-mismatch-and-overflow-rejected`:** Reopening persisted run with different `clock_epoch` fails `70118` (`.conflict`), reopening with regressed clock fails `int_secondary = 70118`, and `schedule_timer("ov", max_u64)` fails `int_tertiary = 70117` (`err_overflow`, `bool_output = true`).
- **`workflow-saga-compensation-lifo-and-resume-idempotency`:** Register `when.samples = ["c1", "c2", "c3"]`, fail handler on `c2` after `c3` completes -> returns `int_secondary = 70114` while status stays `.compensating` (`bool_secondary = true`); reopen and call `compensate` again -> skips completed `c3`, runs `c2` then `c1` strictly in LIFO order `items = ["c3", "c2", "c1"]`, transitions to `.compensated` (`bool_output = true`), and calling `compensate` again is a 0-callback no-op (`int_output = 3` total executions).
- **`workflow-compensation-crash-uncertain-and-reconcile`:** Inject write fault on `comp_completed` after `comp_dispatched` -> fails `int_secondary = 70111`; reopen under `.mark_uncertain` refuses blind `compensate` with `70112` (`.conflict`, `int_output = 1` callback total); explicit `reconcile_compensation(key, .succeeded, 0)` resolves cleanly (`bool_output = true`), and calling `compensate` on a `.completed` run fails `int_tertiary = 70109`.
- **`workflow-checkpoint-compact-and-reopen-continuity`:** Calling `compact()` before any `checkpoint()` fails `int_secondary = 70109`; execute `s1`, `checkpoint()`, `compact()` (verifying journal shrinks, `bool_output = true`), append post-checkpoint step `s2`, reopen from compacted journal bytes, replay `s1` (`0` extra calls, `int_output = 2` total), `complete("done")` -> `ok = true`, `bool_secondary = true` (`journal_last_seq` strictly advanced), `text_output = "done"`.
