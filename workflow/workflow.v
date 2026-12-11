// Module workflow provides journal-backed durable workflow execution built over
// pure state, storage.journal, storage.pages, tasks.resilience, codec, memory,
// and base.{errors,context,resources}.
// Layer 1: imports state internally; zero cycles; zero hidden background threads.
module workflow

import base.context as bctx
import base.errors
import base.resources
import memory
import state
import storage.journal
import storage.pages
import tasks.resilience

// Local stable error codes for module state.workflow (70100..70199).
pub const err_invalid_config = 70101
pub const err_uninitialized = 70102
pub const err_closed = 70103
pub const err_invalid_input = 70104
pub const err_invalid_context = 70105
pub const err_canceled = 70106
pub const err_deadline_exceeded = 70107
pub const err_limit_exceeded = 70108
pub const err_invalid_state = 70109
pub const err_corrupt_history = 70110
pub const err_io_failed = 70111
pub const err_uncertain_step = 70112
pub const err_nondeterministic_replay = 70113
pub const err_step_failed = 70114
pub const err_retry_budget_exhausted = 70115
pub const err_timer_conflict = 70116
pub const err_overflow = 70117
pub const err_clock_mismatch = 70118
pub const err_identity_mismatch = 70119

// RunStatus describes the persisted lifecycle state of a durable workflow Run.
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

// UncertainRecoveryPolicy controls how resume handles an unmatched dispatch record.
// Zero value .unset fails closed with err_invalid_config.
pub enum UncertainRecoveryPolicy {
	unset
	mark_uncertain
	retry_if_deduplicated
}

// StepIdempotency explicitly declares whether an external step or compensation may
// be automatically retried after transient failure or crash-after-dispatch.
// Zero value .unset fails closed with err_invalid_config.
pub enum StepIdempotency {
	unset
	non_idempotent
	idempotent_only
	deduplicated_key
}

// RetryMatchPolicy selects how step failures are classified for retry.
// Zero value .unset fails closed with err_invalid_config.
pub enum RetryMatchPolicy {
	unset
	never_retry
	use_predicate
	retry_transient_categories
}

// TimerStatus describes the persisted lifecycle state of a user workflow timer.
pub enum TimerStatus {
	unset
	pending
	fired
	canceled
}

// StepDisposition reports the normal execution outcome of execute_step / apply_effect.
pub enum StepDisposition {
	unset
	executed
	replayed
	scheduled_retry
	timer_scheduled
	compensation_registered
}

// CompensationStatus describes the persisted lifecycle state of a saga compensation.
pub enum CompensationStatus {
	unset
	registered
	in_flight
	completed
	failed
	uncertain
}

// RunConfig configures a durable workflow Run and its underlying storage.journal.
// clock_epoch must be non-zero and identifies the monotonic timeline across restarts.
pub struct RunConfig {
pub:
	run_id            string
	workflow_name     string
	schema_version    u32
	clock_epoch       u64
	uncertain_policy  UncertainRecoveryPolicy
	clock             bctx.MonotonicClockRef
	journal           journal.JournalConfig
	max_steps         int
	max_timers        int
	max_compensations int
	max_id_bytes      int
	max_payload_bytes int
}

// validate verifies all RunConfig policies, bounds, clock, JournalConfig, and
// worst-case single WFJ1 record headroom against journal.max_record_bytes.
pub fn (c RunConfig) validate() ! {
	if c.uncertain_policy == .unset || !c.clock.is_valid() || c.schema_version == 0
		|| c.clock_epoch == 0 || c.max_steps <= 0 || c.max_timers <= 0 || c.max_compensations <= 0
		|| c.max_id_bytes <= 0 || c.max_payload_bytes <= 0 || c.run_id == ''
		|| c.run_id.len > c.max_id_bytes || c.workflow_name == ''
		|| c.workflow_name.len > c.max_id_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid workflow run config')
	}
	c.journal.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid workflow journal config')
	}
	// Ensure journal.max_record_bytes can always fit a worst-case single WFJ1 step record
	// (fixed envelope 128B + 2*max_id_bytes + max_payload_bytes) without failing after StepFn ran.
	id_pair := memory.checked_mul_u64(u64(c.max_id_bytes), 2) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow id limit overflow')
	}
	with_payload := memory.checked_add_u64(id_pair, u64(c.max_payload_bytes)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow record headroom overflow')
	}
	min_record := memory.checked_add_u64(with_payload, 128) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow record headroom overflow')
	}
	if c.journal.max_record_bytes < min_record {
		return errors.new_literal(err_invalid_config, .invalid_input, 'journal max_record_bytes too small for workflow step record')
	}
	_ = workflow_codec_limits(c)!
}

// StepResult carries an owned payload produced by StepFn (consumed and freed by Run).
pub struct StepResult {
mut:
	payload []u8
}

// step_result_from_bytes deep-clones src into an owned StepResult.
pub fn step_result_from_bytes(src []u8) StepResult {
	if src.len == 0 {
		return StepResult{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return StepResult{
		payload: out
	}
}

// empty_step_result constructs an empty StepResult (0 heap allocations).
pub fn empty_step_result() StepResult {
	return StepResult{}
}

// payload_view returns a borrowed view of r's payload.
pub fn (r &StepResult) payload_view() []u8 {
	return r.payload
}

// destroy frees r's owned payload idempotently under -gc none.
pub fn (mut r StepResult) destroy() {
	unsafe {
		if r.payload.cap > 0 {
			r.payload.free()
		}
	}
	r = StepResult{}
}

// StepAttempt is a zero-allocation borrowed descriptor passed into StepFn.
// Valid strictly for the duration of the StepFn invocation; never free.
pub struct StepAttempt {
pub:
	run_id          string
	step_name       string
	idempotency_key string
	attempt         u32
	input           []u8
}

// StepFn executes a single external workflow step attempt with explicit user_data.
pub type StepFn = fn (mut bctx.Context, StepAttempt, voidptr) !StepResult

// RetryClassifyFn classifies whether a borrowed StepFn error is retryable.
pub type RetryClassifyFn = fn (IError, voidptr) bool

// CompensationFn executes a single LIFO saga compensation action (key, target, payload, user_data).
pub type CompensationFn = fn (mut bctx.Context, string, string, []u8, voidptr) !

// StepSpec describes a keyed durable workflow step, its explicit StepIdempotency
// attestation, and its retry matching/backoff policy.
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

// EffectApplyOptions supplies execution options when bridging a state.EffectView via apply_effect.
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

// StepOutcome reports the result of execute_step / execute_step_with_budget / apply_effect.
// Single owner; call destroy() idempotently under -gc none.
pub struct StepOutcome {
pub:
	disposition      StepDisposition
	attempt          u32
	replayed         bool
	next_retry_at_ns u64
mut:
	timer_id_str string
	payload      []u8
}

// payload_view returns a borrowed view of the step output payload.
pub fn (o &StepOutcome) payload_view() []u8 {
	return o.payload
}

// timer_id_view returns a borrowed view of the scheduled timer ID (for .timer_scheduled; empty otherwise).
pub fn (o &StepOutcome) timer_id_view() string {
	return o.timer_id_str
}

// destroy frees owned buffers idempotently under -gc none.
pub fn (mut o StepOutcome) destroy() {
	unsafe {
		if o.timer_id_str.len > 0 {
			o.timer_id_str.free()
		}
		if o.payload.cap > 0 {
			o.payload.free()
		}
	}
	o = StepOutcome{}
}

// CompensationSpec describes a durable LIFO saga compensation action with explicit idempotency.
pub struct CompensationSpec {
pub:
	idempotency_key string
	idempotency     StepIdempotency
	target          string
	payload         []u8
}

// TimerPollReport lists timers fired during poll_timers().
// Single owner; call destroy() idempotently under -gc none.
pub struct TimerPollReport {
pub:
	fired_count int
mut:
	fired_ids []string
}

// fired_id_at returns a borrowed view of the fired timer ID at index.
pub fn (r &TimerPollReport) fired_id_at(index int) !string {
	if index < 0 || index >= r.fired_ids.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'fired timer index out of bounds')
	}
	return r.fired_ids[index]
}

// destroy frees owned timer ID strings idempotently under -gc none.
pub fn (mut r TimerPollReport) destroy() {
	unsafe {
		if r.fired_ids.cap > 0 {
			r.fired_ids.free()
		}
	}
	r = TimerPollReport{}
}

// CompensationReport summarizes a compensate() pass.
pub struct CompensationReport {
pub:
	executed_count int
	skipped_count  int
	total_count    int
}

// RunStats exposes descriptive workflow execution counters.
pub struct RunStats {
pub:
	status              RunStatus
	steps_total         int
	steps_succeeded     int
	steps_uncertain     int
	timers_pending      int
	timers_fired        int
	compensations_total int
	compensations_done  int
	journal_last_seq    u64
	journal_synced_seq  u64
	last_checkpoint_seq u64
}

// compute_retry_delay_ns delegates directly to tasks.resilience.compute_backoff_ns.
pub fn compute_retry_delay_ns(policy resilience.RetryPolicy, attempt int, rng_state u64) !(u64, u64) {
	delay, next_rng := resilience.compute_backoff_ns(policy, attempt, rng_state) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid retry backoff parameters')
	}
	return delay, next_rng
}

// Run is a single-owner, journal-backed durable workflow execution instance.
// Call close() to observe OS flush/close errors and destroy() idempotently under -gc none.
pub struct Run {
	schema_ver        u32
	clock_domain_id   u64
	clock_epoch_val   u64
	uncertain_policy  UncertainRecoveryPolicy
	clock             bctx.MonotonicClockRef
	journal_cfg       journal.JournalConfig
	max_steps         int
	max_timers        int
	max_compensations int
	max_id_bytes      int
	max_payload_bytes int
	initialized       bool
mut:
	closed               bool
	run_id_str           string
	workflow_name_str    string
	status_val           RunStatus
	run_error_code       int
	last_observed_now_ns u64
	output_bytes         []u8
	last_checkpoint_seq  u64
	j                    journal.Journal
	receipts             state.ReceiptLedger
}

// start_memory creates a fresh memory-backed durable workflow Run.
pub fn start_memory(cfg RunConfig) !Run {
	cfg.validate()!
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// start_file creates a fresh file-backed durable workflow Run at path.
// Rejects an existing file at path with err_invalid_state without modifying it.
pub fn start_file(path string, cfg RunConfig) !Run {
	cfg.validate()!
	_ = path
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// resume_memory_from_bytes reopens and replays a persisted workflow Run from raw journal bytes.
pub fn resume_memory_from_bytes(raw []u8, cfg RunConfig) !Run {
	cfg.validate()!
	_ = raw
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// resume_file reopens and replays an existing file-backed workflow Run at path.
// Verifies identity and clock compatibility before destructive tail recovery.
pub fn resume_file(path string, cfg RunConfig) !Run {
	cfg.validate()!
	_ = path
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// is_initialized reports whether r was constructed by start_* or resume_* and not destroyed.
pub fn (r &Run) is_initialized() bool {
	return r.initialized
}

// run_id returns a borrowed view of the workflow run identifier.
pub fn (r &Run) run_id() string {
	return r.run_id_str
}

// workflow_name returns a borrowed view of the workflow name.
pub fn (r &Run) workflow_name() string {
	return r.workflow_name_str
}

// schema_version returns the pinned workflow schema version.
pub fn (r &Run) schema_version() u32 {
	return r.schema_ver
}

// clock_epoch returns the persisted monotonic clock epoch of r.
pub fn (r &Run) clock_epoch() u64 {
	return r.clock_epoch_val
}

// status returns the current lifecycle RunStatus.
pub fn (r &Run) status() RunStatus {
	return r.status_val
}

// output_view returns a borrowed view of the persisted completion payload.
pub fn (r &Run) output_view() []u8 {
	return r.output_bytes
}

// journal_last_seq returns the latest sequence number persisted in the underlying journal.
pub fn (r &Run) journal_last_seq() u64 {
	if !r.initialized || r.closed {
		return 0
	}
	return r.j.last_seq()
}

// journal_synced_seq returns the latest durably synced sequence number in the underlying journal.
pub fn (r &Run) journal_synced_seq() u64 {
	if !r.initialized || r.closed {
		return 0
	}
	return r.j.synced_seq()
}

// journal_size_bytes returns the serialized byte size of the underlying journal.
pub fn (r &Run) journal_size_bytes() u64 {
	if !r.initialized || r.closed {
		return 0
	}
	return r.j.size_bytes()
}

// stats returns descriptive counters for r.
pub fn (r &Run) stats() RunStats {
	return RunStats{
		status:              r.status_val
		journal_last_seq:    r.journal_last_seq()
		journal_synced_seq:  r.journal_synced_seq()
		last_checkpoint_seq: r.last_checkpoint_seq
	}
}

// step_receipt returns a borrowed state.ReceiptView for idempotency_key, or none if absent.
pub fn (r &Run) step_receipt(idempotency_key string) ?state.ReceiptView {
	if !r.initialized || r.closed {
		return none
	}
	return r.receipts.get(idempotency_key)
}

// copy_journal_bytes_into copies the raw underlying journal image into dst for inspection or reopen.
pub fn (r &Run) copy_journal_bytes_into(mut dst []u8) !int {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = dst
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// set_journal_fault injects a deterministic storage.pages.FaultSpec into the backing journal.
pub fn (mut r Run) set_journal_fault(spec pages.FaultSpec) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = spec
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// clear_journal_fault clears any active injected journal fault.
pub fn (mut r Run) clear_journal_fault() {
	if !r.initialized || r.closed {
		return
	}
	r.j.clear_fault()
}

// execute_step runs or replays a keyed durable step with explicit StepIdempotency and retry policy.
pub fn (mut r Run) execute_step(mut ctx bctx.Context, spec StepSpec, step_fn StepFn, user_data voidptr) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = spec
	_ = step_fn
	_ = user_data
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// execute_step_with_budget runs or replays a keyed durable step bounded by a base.resources.Quota retry budget.
pub fn (mut r Run) execute_step_with_budget(mut ctx bctx.Context, spec StepSpec, mut budget resources.Quota, step_fn StepFn, user_data voidptr) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = spec
	_ = budget
	_ = step_fn
	_ = user_data
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// apply_effect bridges a declarative state.EffectView into a durable step, timer, or compensation.
pub fn (mut r Run) apply_effect(mut ctx bctx.Context, eff state.EffectView, opts EffectApplyOptions) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = eff
	_ = opts
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// reconcile_step explicitly resolves an .uncertain step after inspecting external state.
pub fn (mut r Run) reconcile_step(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int, result_payload []u8) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = idempotency_key
	_ = resolved
	_ = error_code
	_ = result_payload
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// complete durably transitions r to .completed with output payload.
pub fn (mut r Run) complete(mut ctx bctx.Context, output []u8) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = output
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// fail durably transitions r to .failed with error_code.
pub fn (mut r Run) fail(mut ctx bctx.Context, error_code int) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = error_code
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// cancel durably transitions r to .canceled.
pub fn (mut r Run) cancel(mut ctx bctx.Context) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// sync flushes the underlying storage.journal according to its DurabilityMode.
pub fn (mut r Run) sync() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	r.j.sync() or {
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'workflow journal sync failed')
	}
}

// close closes the underlying journal idempotently and marks r closed.
pub fn (mut r Run) close() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return
	}
	r.j.close() or {
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'workflow journal close failed')
	}
	r.closed = true
}

// destroy closes the journal and frees all owned memory idempotently under -gc none.
pub fn (mut r Run) destroy() {
	if !r.initialized {
		return
	}
	r.j.destroy()
	r.receipts.destroy()
	unsafe {
		if r.run_id_str.len > 0 {
			r.run_id_str.free()
		}
		if r.workflow_name_str.len > 0 {
			r.workflow_name_str.free()
		}
		if r.output_bytes.cap > 0 {
			r.output_bytes.free()
		}
	}
	r = Run{}
}
