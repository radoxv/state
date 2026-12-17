# Module `state.workflow` (`workflow/`)

- **Import:** `import state.workflow`
- **V6 Atlas Surface:** `workflow` (P1)
- **DAG Layer:** Layer 1 (imports `state` internally; zero cycles)
- **External Runtime Imports:** `base.errors`, `base.context`, `base.resources`, `memory`, `codec`, `storage.pages`, `storage.journal`, `tasks.resilience`, `os` (non-destructive file preflight)
- **DRIFT Contracts:** [`.drift/contracts/state-workflow-steps.toml`](../../.drift/contracts/state-workflow-steps.toml), [`.drift/contracts/state-workflow-durable.toml`](../../.drift/contracts/state-workflow-durable.toml)

## 1. Responsibilities

1. **Journal-Backed Durable Execution (`Run`):** persists every workflow event
   as a bounded little-endian `WFJ1` record inside `storage.journal.Journal`
   (inheriting CRC32C framing under `.crc32c`, explicit `DurabilityMode`, prefix
   crash `RecoveryMode`, and `FaultSpec` injection).
2. **Idempotent Step Execution & Exact Input Verification (`execute_step`):**
   records `step_dispatched` binding `(step_name, idempotency_key, idempotency,
   effect_id, exact input, attempt)` before invoking `StepFn(mut ctx,
   StepAttempt, ud)`. Completed steps replay from the persisted receipt without
   re-invoking `StepFn`; replaying a key with a different `step_name`,
   `idempotency`, or any altered `input` byte fails closed with
   `err_nondeterministic_replay` (`70113`).
3. **Explicit `StepIdempotency`, Dogfooded Retry Policy & Single-Commit Backoff:**
   separates per-step `StepIdempotency` (`.non_idempotent`, `.idempotent_only`,
   `.deduplicated_key`) from `tasks.resilience.RetryPolicy` so one-shot
   non-idempotent steps never fabricate a fake idempotency attestation. On a
   retryable failure (when `retry_match != .never_retry`), `execute_step`
   computes backoff via `resilience.compute_backoff_ns` (verifying clock domain
   parity with `RunConfig.clock` and optional `base.resources.Quota` retry
   budget) and atomically commits `(attempt, error_code, rng_state,
   next_retry_at_ns)` in a single `step_failed_retryable` record without
   colliding with the user timer namespace.
4. **Honest Crash-After-Dispatch Recovery (Steps & Compensations):**
   - `.non_idempotent` steps/compensations **always** fail closed to
     `.uncertain` / `.awaiting_reconciliation` (`err_uncertain_step`, `70112`),
     even when `RunConfig.uncertain_policy == .retry_if_deduplicated`.
   - Under `.mark_uncertain`, every unmatched dispatch fails closed until
     explicit `reconcile_step(...)` or `reconcile_compensation(...)`.
   - Under `.retry_if_deduplicated`, automatic resume retry is permitted
     strictly when the persisted original `StepIdempotency` is
     `.idempotent_only` or `.deduplicated_key` AND `max_attempts >= 2`
     (a `.never_retry` step with `max_attempts == 1` returns
     `err_uncertain_step` `70112` and requires explicit reconciliation).
   - Under `.fsync_data`/`.fsync_full`, dispatch is synced to the OS driver
     before callback execution; under `.buffered_write`, crash detection covers
     process crashes where the OS page cache survives (not power loss).
5. **Monotonic Clock Epoch & Persistent User Timers:** `run_started` and `WFS1`
   persist `(clock_domain_id, clock_epoch, last_observed_now_ns)`; reopening
   with a mismatched domain/epoch or regressed clock fails closed with
   `err_clock_mismatch` (`70118`). Re-scheduling an existing `timer_id` with
   identical `delay_ns` idempotently returns the original `fire_at_ns`, while
   conflicting `delay_ns` fails `err_timer_conflict` (`70116`). Due timers fire
   in deterministic `(fire_at_ns, timer_seq)` order (`TimerPollReport` delivery
   is at-most-once across crashes right after `timer_fired`, while
   `timer_status(id) == .fired` remains durable).
6. **LIFO Saga Compensations (`register_compensation`, `compensate`,
   `reconcile_compensation`):** executes pending compensations strictly in
   reverse registration order with full crash-after-dispatch uncertainty
   handling and explicit run-state rules: `.completed`/`.canceled` -> `70109`;
   `.awaiting_reconciliation` returns `err_uncertain_step` (`70112`) if any
   compensation is `.uncertain` (and cannot auto-retry) or `err_invalid_state`
   (`70109`) if the run is awaiting reconciliation of an unrelated step;
   `.compensated` -> 0-write no-op. `status` transitions to `.compensating`
   only after the first `comp_dispatched` append succeeds.
7. **Lossless `WFS1` Snapshots, Compaction, Opt-In Adaptive Checkpointing & `state.EffectView` Bridge:**
   `checkpoint()` encodes complete run state (including `effect_id`,
   `idempotency`, exact `input`, `has_rng_state`, retry RNG, historical run
   flags, timers, compensations, and clock epoch) as `WFS1` v2 while
   backward-compatibly decoding `WFS1` v1 snapshots from `0.1.x`; `compact()`
   rejects uncheckpointed runs (`70109`) and compacts via
   `journal.compact_before(last_checkpoint_seq + 1)`. `RunConfig.checkpoint`
   defaults to `CheckpointPolicy.manual` (zero drift for existing callers) and
   supports opt-in `.fixed_interval` and `.adaptive_cost` (comparing cumulative
   replay cost against exact `WFS1` snapshot + optional compaction write cost
   via `cost_ratio_bps` or integer Young-Daly `mtbf_cost_bytes`, with optional
   `max_records_between` / `max_replay_bytes_between` ceilings and proactive
   `max_total_bytes` compaction headroom triggering). Automatic evaluation runs
   after successful mutating transitions and on-demand via `maybe_checkpoint()`
   (permanent error returns still accumulate exact replay debt counters).
   Post-commit checkpoint maintenance is strictly separated from committed step
   durability: snapshot or compaction faults report explicit `CheckpointOutcome`
   (`.failed` / `.compact_failed`) without rolling back or masking committed
   steps or resetting uncheckpointed replay debt when snapshot persistence fails.
   Honest storage boundaries apply: a write, sync, or torn-write fault during
   `storage.journal.snapshot()` fences the live journal handle (committed steps
   still replay on the live handle, while new appends fail pre-dispatch with
   `err_io_failed` `70111` until reopened), and a torn snapshot tail requires
   `RecoveryMode.truncate_corrupt_tail` (or operator repair under `.strict_fail`)
   to reopen. `apply_effect` bridges `state.EffectView` cleanly into
   `.executed`/`.replayed`/`.scheduled_retry`, `.timer_scheduled`, or
   `.compensation_registered`.

## 2. On-Disk Binary Formats (`codec.Writer` / `codec.Reader`, Little-Endian)

### `WFJ1` Workflow Journal Record Payload (inside `storage.journal` `JRNL`)
| Field | Type | Description |
|---|---|---|
| `magic` | `4 bytes` | `'WFJ1'` |
| `version` | `u16` | `1` |
| `kind` | `u8` | Event kind (`1=run_started`, `2=step_dispatched`, `3=step_completed`, `4=step_failed_retryable`, `5=step_failed_permanent`, `6=step_reconciled`, `7=timer_scheduled`, `8=timer_fired`, `9=timer_canceled`, `10=comp_registered`, `11=comp_dispatched`, `12=comp_completed`, `13=comp_failed`, `14=comp_reconciled`, `15=run_completed`, `16=run_failed`, `17=run_canceled`, `18=run_compensated`) |
| `flags` | `u8` | Reserved (`0`; non-zero rejected with `err_corrupt_history`) |
| `body` | variant | Kind-specific fixed-order fields (UTF-8 strings, `u8`/`u32`/`u64`, `clock_domain_id`, `clock_epoch`, `observed_now_ns`, `StepIdempotency`, `effect_id`, exact `input`/`payload` bytes, `rng_state`, `next_retry_at_ns`); trailing bytes rejected |

### `WFS1` Workflow Snapshot Payload (inside `storage.journal` `JSNP`)
| Field | Type | Description |
|---|---|---|
| `magic` | `4 bytes` | `'WFS1'` |
| `version` | `u16` | `2` (encoder emits `2`; decoder backward-compatibly reads both `1` and `2`) |
| `header` | fields | `run_id`, `workflow_name`, `schema_version`, `clock_domain_id`, `clock_epoch`, `last_observed_now_ns`, `status`, `run_flags` (`u8` in v2: `had_comp_started` / `had_run_failed`), `next_timer_seq`, `next_comp_seq`, `run_error_code`, `output` |
| `steps` | array | Complete step/receipt table (`step_name`, `idempotency_key`, `idempotency`, `effect_id`, `input`, `attempt`, `status`, `error_code`, `step_flags` (`u8` in v2: bit 0 = `has_rng_state`, bit 1 = `unbudgeted_retry`), `rng_state`, `next_retry_at_ns`, `result_payload`) — rebuilds `ReceiptLedger` and retry RNG/quota state losslessly |
| `timers` | array | User timers (`timer_id`, `timer_seq`, `delay_ns`, `fire_at_ns`, `status`) |
| `compensations` | array | Saga compensations (`comp_seq`, `idempotency_key`, `idempotency`, `target`, `payload`, `status`, `attempts`, `error_code`) |

> **Headroom rule:** `RunConfig.validate()` enforces `journal.max_record_bytes
> >= 128 + 2*max_id_bytes + max_payload_bytes` so legal step records never fail
> size limits post-dispatch. Callers using `checkpoint()` should size
> `journal.max_record_bytes` to accommodate all persisted step inputs/outputs,
> timers, and compensations (exceeding it fails `checkpoint()` atomically with
> `err_limit_exceeded`, `70108`).

## 3. Error Codes (`70100..70199`)

| Constant | Code | `base.errors.Code` | Condition |
|---|---:|---|---|
| `err_invalid_config` | `70101` | `.invalid_input` | `.unset` policy, zero ceilings, `clock_epoch == 0`, invalid `JournalConfig`, record headroom too small, invalid clock, empty `run_id`/`workflow_name`, `schema_version == 0`, or invalid/mismatched `RetryPolicy`/`StepIdempotency` |
| `err_uninitialized` | `70102` | `.invalid_input` | Operation on zero-value `Run{}` |
| `err_closed` | `70103` | `.closed` | Operation on closed `Run` |
| `err_invalid_input` | `70104` | `.invalid_input` | Empty/oversized `step_name`, `idempotency_key`, `timer_id`, or `target`; nil `StepFn`/`CompensationFn`; `.unset` `EffectView.kind`; invalid reconcile status |
| `err_invalid_context` | `70105` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_canceled` | `70106` | `.canceled` | Context canceled |
| `err_deadline_exceeded` | `70107` | `.timeout` | Context deadline exceeded |
| `err_limit_exceeded` | `70108` | `.limit_exceeded` | `max_steps`, `max_timers`, `max_compensations`, `max_payload_bytes` (including oversized `StepResult`), WFS1 snapshot size, or journal `max_total_bytes` exceeded |
| `err_invalid_state` | `70109` | `.conflict` | Invalid lifecycle state (e.g., `start_file` on existing file, step on terminal run, `complete` with uncertain steps, `compensate` on `.completed`/`.canceled`/`.awaiting_reconciliation`, `compact` without checkpoint) |
| `err_corrupt_history` | `70110` | `.corrupt` | Underlying journal corruption, missing/empty file on `resume_file`, invalid `WFJ1`/`WFS1` magic/version/enums/duplicates/trailing bytes |
| `err_io_failed` | `70111` | `.unavailable` | Underlying journal OS I/O failure or injected storage fault |
| `err_uncertain_step` | `70112` | `.conflict` | Unmatched step or compensation dispatch is `.uncertain` and requires explicit `reconcile_step` / `reconcile_compensation` |
| `err_nondeterministic_replay` | `70113` | `.conflict` | Replayed `idempotency_key` mismatches persisted `step_name`, `idempotency`, or exact `input` bytes |
| `err_step_failed` | `70114` | `.unavailable` | Step failed permanently or exhausted `RetryPolicy.max_attempts`, or compensation handler returned error |
| `err_retry_budget_exhausted` | `70115` | `.limit_exceeded` | Caller `base.resources.Quota` denied retry token in `execute_step_with_budget` |
| `err_timer_conflict` | `70116` | `.conflict` | Duplicate `timer_id` with different `delay_ns`, or `cancel_timer` on missing/already-fired/already-canceled timer |
| `err_overflow` | `70117` | `.invalid_input` | Checked `u64` overflow computing `fire_at_ns = now_ns + delay_ns` or sequence/attempt counters |
| `err_clock_mismatch` | `70118` | `.conflict` | Reopen `clock.domain_id()` or `clock_epoch` mismatches persisted history, or clock regressed below `last_observed_now_ns` |
| `err_identity_mismatch` | `70119` | `.conflict` | Reopen `run_id`, `workflow_name`, or `schema_version` mismatches persisted history |

## 4. Public API Surface

```v
pub const workflow_record_magic = [u8(`W`), `F`, `J`, `1`]!
pub const workflow_snapshot_magic = [u8(`W`), `F`, `S`, `1`]!
pub const workflow_format_version = u16(1)

pub enum RunStatus {
	unset
	running
	awaiting_reconciliation
	compensating
	completed
	failed
	compensated
	canceled
}

pub enum UncertainRecoveryPolicy {
	unset
	mark_uncertain
	retry_if_deduplicated
}

pub enum StepIdempotency { unset, non_idempotent, idempotent_only, deduplicated_key }
pub enum RetryMatchPolicy {
	unset
	never_retry
	use_predicate
	retry_transient_categories
}

pub enum TimerStatus { unset, pending, fired, canceled }
pub enum StepDisposition {
	unset
	executed
	replayed
	scheduled_retry
	timer_scheduled
	compensation_registered
}
pub enum CompensationStatus { unset, registered, in_flight, completed, failed, uncertain }
pub enum CheckpointPolicy { unset, manual, fixed_interval, adaptive_cost }
pub enum CheckpointStatus {
	unset
	not_needed
	checkpointed
	checkpointed_and_compacted
	failed
	compact_failed
}

pub struct CheckpointConfig {
pub:
	policy                   CheckpointPolicy = .manual
	compact_after_checkpoint bool
	interval_records         u64
	cost_ratio_bps           u64
	record_overhead_bytes    u64
	min_records_between      u64
	mtbf_cost_bytes          u64
	max_records_between      u64
	max_replay_bytes_between u64
}
pub fn (c CheckpointConfig) validate() !

pub struct CheckpointOutcome {
pub:
	status             CheckpointStatus
	checkpoint_seq     u64
	snapshot_bytes     u64
	compacted_bytes    u64
	replay_cost_before u64
	threshold_cost     u64
	records_before     u64
	duration_ns        u64
	error_code         int
}

pub struct CheckpointStats {
pub:
	policy                         CheckpointPolicy
	last_checkpoint_seq            u64
	records_since_checkpoint       u64
	replay_bytes_since_checkpoint  u64
	current_replay_cost            u64
	estimated_snapshot_bytes       u64
	current_threshold_cost         u64
	checkpoints_completed          u64
	checkpoints_failed             u64
	compactions_completed          u64
	compactions_failed             u64
	total_event_bytes_written      u64
	total_snapshot_bytes_written   u64
	total_compaction_bytes_written u64
	last_snapshot_bytes            u64
	last_snapshot_duration_ns      u64
}

pub struct RunConfig {
pub:
	run_id            string
	workflow_name     string
	schema_version    u32
	clock_epoch       u64
	uncertain_policy  UncertainRecoveryPolicy
	clock             bctx.MonotonicClockRef
	journal           journal.JournalConfig
	checkpoint        CheckpointConfig
	max_steps         int
	max_timers        int
	max_compensations int
	max_id_bytes      int
	max_payload_bytes int
}
pub fn (c RunConfig) validate() !

pub struct StepResult { ... }
pub fn step_result_from_bytes(src []u8) StepResult
pub fn empty_step_result() StepResult
pub fn (r &StepResult) payload_view() []u8
pub fn (mut r StepResult) destroy()

pub struct StepAttempt {
pub:
	run_id          string
	step_name       string
	idempotency_key string
	attempt         u32
	input           []u8
}

pub type StepFn = fn (mut bctx.Context, StepAttempt, voidptr) !StepResult
pub type RetryClassifyFn = fn (IError, voidptr) bool
pub type CompensationFn = fn (mut bctx.Context, string, string, []u8, voidptr) !

pub struct StepSpec {
pub:
	step_name       string
	idempotency_key string
	idempotency     StepIdempotency
	effect_id       u64
	input           []u8
	retry           resilience.RetryPolicy
	retry_match     RetryMatchPolicy
	classify_retry  RetryClassifyFn = unsafe { nil }
	classify_data   voidptr
}

pub struct EffectApplyOptions {
pub:
	idempotency    StepIdempotency
	retry          resilience.RetryPolicy
	retry_match    RetryMatchPolicy
	classify_retry RetryClassifyFn = unsafe { nil }
	classify_data  voidptr
	step_fn        StepFn = unsafe { nil }
	user_data      voidptr
}

pub struct StepOutcome {
pub:
	disposition      StepDisposition
	attempt          u32
	replayed         bool
	next_retry_at_ns u64
	checkpoint       CheckpointOutcome
mut:
	timer_id_str string
	payload      []u8
}
pub fn (o &StepOutcome) payload_view() []u8
pub fn (o &StepOutcome) timer_id_view() string
pub fn (mut o StepOutcome) destroy()

pub struct CompensationSpec {
pub:
	idempotency_key string
	idempotency     StepIdempotency
	target          string
	payload         []u8
}

pub struct TimerPollReport {
pub:
	fired_count int
	checkpoint  CheckpointOutcome
mut:
	fired_ids []string
}
pub fn (r &TimerPollReport) fired_id_at(index int) !string
pub fn (mut r TimerPollReport) destroy()

pub struct CompensationReport {
pub:
	executed_count int
	skipped_count  int
	total_count    int
	checkpoint     CheckpointOutcome
}

pub struct RunStats {
pub:
	status               RunStatus
	steps_total          int
	steps_succeeded      int
	steps_uncertain      int
	timers_pending       int
	timers_fired         int
	compensations_total  int
	compensations_done   int
	journal_last_seq     u64
	journal_synced_seq   u64
	last_checkpoint_seq  u64
}

pub fn compute_retry_delay_ns(policy resilience.RetryPolicy, attempt int, rng_state u64) !(u64, u64)

pub struct Run { ... }
pub fn start_memory(cfg RunConfig) !Run
pub fn start_file(path string, cfg RunConfig) !Run
pub fn resume_memory_from_bytes(raw []u8, cfg RunConfig) !Run
pub fn resume_file(path string, cfg RunConfig) !Run

pub fn (r &Run) is_initialized() bool
pub fn (r &Run) run_id() string
pub fn (r &Run) workflow_name() string
pub fn (r &Run) schema_version() u32
pub fn (r &Run) clock_epoch() u64
pub fn (r &Run) status() RunStatus
pub fn (r &Run) output_view() []u8
pub fn (r &Run) journal_last_seq() u64
pub fn (r &Run) journal_synced_seq() u64
pub fn (r &Run) journal_size_bytes() u64
pub fn (r &Run) stats() RunStats
pub fn (r &Run) checkpoint_stats() CheckpointStats
pub fn (r &Run) last_checkpoint_outcome() CheckpointOutcome
pub fn (r &Run) step_receipt(idempotency_key string) ?state.ReceiptView
pub fn (r &Run) timer_status(timer_id string) ?TimerStatus
pub fn (r &Run) next_timer_due_ns() ?u64
pub fn (r &Run) copy_journal_bytes_into(mut dst []u8) !int

pub fn (mut r Run) set_journal_fault(spec pages.FaultSpec) !
pub fn (mut r Run) clear_journal_fault()

pub fn (mut r Run) execute_step(mut ctx bctx.Context, spec StepSpec, step_fn StepFn, user_data voidptr) !StepOutcome
pub fn (mut r Run) execute_step_with_budget(mut ctx bctx.Context, spec StepSpec, mut budget resources.Quota, step_fn StepFn, user_data voidptr) !StepOutcome
pub fn (mut r Run) apply_effect(mut ctx bctx.Context, eff state.EffectView, opts EffectApplyOptions) !StepOutcome
pub fn (mut r Run) reconcile_step(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int, result_payload []u8) !

pub fn (mut r Run) schedule_timer(mut ctx bctx.Context, timer_id string, delay_ns u64) !u64
pub fn (mut r Run) cancel_timer(mut ctx bctx.Context, timer_id string) !
pub fn (mut r Run) poll_timers(mut ctx bctx.Context) !TimerPollReport

pub fn (mut r Run) register_compensation(mut ctx bctx.Context, spec CompensationSpec) !
pub fn (mut r Run) reconcile_compensation(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int) !
pub fn (mut r Run) compensate(mut ctx bctx.Context, handler CompensationFn, user_data voidptr) !CompensationReport

pub fn (mut r Run) complete(mut ctx bctx.Context, output []u8) !
pub fn (mut r Run) fail(mut ctx bctx.Context, error_code int) !
pub fn (mut r Run) cancel(mut ctx bctx.Context) !
pub fn (mut r Run) sync() !
pub fn (mut r Run) maybe_checkpoint() !CheckpointOutcome
pub fn (mut r Run) checkpoint() !u64
pub fn (mut r Run) compact() !u64
pub fn (mut r Run) close() !
pub fn (mut r Run) destroy()
```
