// Module workflow provides journal-backed durable workflow execution built over
// pure state, storage.journal, storage.pages, tasks.resilience, codec, memory,
// and base.{errors,context,resources}.
// Layer 1: imports state internally; zero cycles; zero hidden background threads.
module workflow

import base.context as bctx
import base.errors
import base.resources
import memory
import os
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

const max_journal_wire_record_bytes = u64(max_u32) - u64(journal.record_overhead_bytes) * 2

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
// checkpoint defaults to CheckpointPolicy.manual for zero drift on existing callers.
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

// validate verifies all RunConfig policies, bounds, clock, JournalConfig,
// CheckpointConfig, and worst-case single WFJ1 record headroom against journal.max_record_bytes.
pub fn (c RunConfig) validate() ! {
	if c.uncertain_policy == .unset || !c.clock.is_valid() || c.schema_version == 0
		|| c.clock_epoch == 0 || c.max_steps <= 0 || c.max_timers <= 0 || c.max_compensations <= 0
		|| c.max_id_bytes <= 0 || c.max_payload_bytes <= 0 || c.run_id == ''
		|| c.run_id.len > c.max_id_bytes || c.workflow_name == ''
		|| c.workflow_name.len > c.max_id_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid workflow run config')
	}
	c.checkpoint.validate()!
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
	if min_record > max_journal_wire_record_bytes
		|| c.journal.max_record_bytes > max_journal_wire_record_bytes || min_record > u64(max_int)
		|| !memory.check_array_metadata_cap(int(min_record), 1) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow record headroom exceeds journal wire limit')
	}
	if c.journal.max_record_bytes < min_record {
		return errors.new_literal(err_invalid_config, .invalid_input, 'journal max_record_bytes too small for workflow step record')
	}
	_ = workflow_codec_limits(c)!
	if u64(c.max_steps) > u64(max_u32) || u64(c.max_timers) > u64(max_u32)
		|| u64(c.max_compensations) > u64(max_u32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow table capacity exceeds WFS1 u32 limit')
	}
	if !memory.check_array_metadata_cap(c.max_steps, u64(sizeof(StepEntry)))
		|| !memory.check_array_metadata_cap(c.max_timers, u64(sizeof(TimerEntry)))
		|| !memory.check_array_metadata_cap(c.max_compensations, u64(sizeof(CompEntry))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'workflow table capacity exceeds representable array size')
	}
	_ = wf_next_index_cap(c.max_steps, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_steps index capacity overflow')
	}
	_ = wf_next_index_cap(c.max_timers, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_timers index capacity overflow')
	}
	_ = wf_next_index_cap(c.max_compensations, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_compensations index capacity overflow')
	}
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
// checkpoint reports post-commit maintenance outcome strictly separated from step durability.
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
	checkpoint  CheckpointOutcome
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
	checkpoint     CheckpointOutcome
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
	checkpoint_cfg    CheckpointConfig
	max_steps         int
	max_timers        int
	max_compensations int
	max_id_bytes      int
	max_payload_bytes int
	initialized       bool
mut:
	closed                           bool
	in_callback                      bool
	journal_fenced                   bool
	last_append_definitely_unwritten bool
	had_comp_started                 bool
	had_run_failed                   bool
	run_id_str                       string
	workflow_name_str                string
	status_val                       RunStatus
	run_error_code                   int
	last_observed_now_ns             u64
	output_bytes                     []u8
	last_checkpoint_seq              u64
	next_timer_seq                   u64 = 1
	next_comp_seq                    u64 = 1
	steps                            []StepEntry
	timers                           []TimerEntry
	compensations                    []CompEntry
	step_index                       WfKeyIndex
	timer_index                      WfKeyIndex
	comp_index                       WfKeyIndex
	wfs1_steps_bytes                 u64
	wfs1_timers_bytes                u64
	wfs1_comps_bytes                 u64
	records_since_checkpoint         u64
	replay_bytes_since_checkpoint    u64
	interval_ref_snap_cost           u64
	checkpoints_completed            u64
	checkpoints_failed               u64
	compactions_completed            u64
	compactions_failed               u64
	total_event_bytes_written        u64
	total_snapshot_bytes_written     u64
	total_compaction_bytes_written   u64
	last_snapshot_bytes              u64
	last_snapshot_duration_ns        u64
	last_ckpt_outcome                CheckpointOutcome
	j                                journal.Journal
	receipts                         state.ReceiptLedger
}

fn (r &Run) as_config() RunConfig {
	return RunConfig{
		run_id:            r.run_id_str
		workflow_name:     r.workflow_name_str
		schema_version:    r.schema_ver
		clock_epoch:       r.clock_epoch_val
		uncertain_policy:  r.uncertain_policy
		clock:             r.clock
		journal:           r.journal_cfg
		checkpoint:        r.checkpoint_cfg
		max_steps:         r.max_steps
		max_timers:        r.max_timers
		max_compensations: r.max_compensations
		max_id_bytes:      r.max_id_bytes
		max_payload_bytes: r.max_payload_bytes
	}
}

fn map_journal_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == journal.err_corrupt_record || code == journal.err_snapshot_misaligned {
		return errors.new_literal(err_corrupt_history, .corrupt, 'corrupt workflow journal')
	}
	if code == journal.err_limit_exceeded || code == journal.err_buffer_too_small {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'workflow journal limit exceeded')
	}
	if code == journal.err_invalid_config {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid workflow journal config')
	}
	if code == journal.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'workflow journal canceled')
	}
	if code == journal.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'workflow journal deadline exceeded')
	}
	if code == journal.err_invalid_context {
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid workflow context')
	}
	return errors.new_literal(err_io_failed, .unavailable, 'workflow journal I/O failed')
}

fn map_receipt_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == state.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'receipt ledger limit exceeded')
	}
	if code == state.err_overflow {
		return errors.new_literal(err_overflow, .invalid_input, 'receipt attempt overflow')
	}
	return errors.new_literal(err_invalid_state, .conflict, 'inconsistent step receipt state')
}

fn check_wf_ctx(ctx &bctx.Context) ! {
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'workflow operation canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'workflow deadline exceeded')
		}
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}
}

fn (mut r Run) record_journal_io_err(err IError, may_fence bool) {
	code := errors.code_of(err)
	if code != journal.err_io_failed {
		r.last_append_definitely_unwritten = true
		return
	}
	msg := err.msg()
	if msg == 'journal is fenced after I/O or sync failure' {
		r.journal_fenced = true
		r.last_append_definitely_unwritten = true
	} else if msg == 'injected io_write_error fault' {
		r.last_append_definitely_unwritten = true
	} else {
		if may_fence {
			r.journal_fenced = true
		}
		r.last_append_definitely_unwritten = false
	}
}

fn (mut r Run) append_wf_record(rec WfRecord) !journal.RecordMeta {
	r.last_append_definitely_unwritten = false
	cfg := r.as_config()
	buf_len := int(wfj1_max_record_bytes(cfg))
	mut buf := []u8{len: buf_len, cap: buf_len}
	defer {
		unsafe {
			if buf.cap > 0 {
				buf.free()
			}
		}
	}
	n := encode_wfj1_into(mut buf, cfg, rec) or {
		r.last_append_definitely_unwritten = true
		return err
	}
	meta := r.j.append(buf[..n]) or {
		r.record_journal_io_err(err, true)
		return map_journal_err(err)
	}
	r.journal_fenced = false
	frame_bytes := sat_add_u64(u64(journal.record_overhead_bytes), u64(n))
	r.records_since_checkpoint = sat_add_u64(r.records_since_checkpoint, 1)
	r.replay_bytes_since_checkpoint = sat_add_u64(r.replay_bytes_since_checkpoint, frame_bytes)
	r.total_event_bytes_written = sat_add_u64(r.total_event_bytes_written, frame_bytes)
	return meta
}

fn (mut r Run) rebuild_receipts() ! {
	r.receipts.destroy()
	mut ledger := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       r.max_steps
		max_id_bytes:      r.max_id_bytes
		max_payload_bytes: r.max_payload_bytes
		capacity_policy:   .reject_when_full
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'failed to initialize receipt ledger')
	}
	mut ok := false
	defer {
		if !ok {
			ledger.destroy()
		}
	}
	for i in 0 .. r.steps.len {
		st := &r.steps[i]
		_ = ledger.record(state.ReceiptSpec{
			idempotency_key: st.idempotency_key
			effect_id:       st.effect_id
			attempt:         st.attempt
			status:          st.status
			error_code:      st.error_code
			result_payload:  st.result_payload
		}) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_history, .corrupt, 'inconsistent step receipt state')
		}
	}
	ok = true
	r.receipts = ledger
}

fn new_empty_run(cfg RunConfig, j journal.Journal) !Run {
	mut ledger := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       cfg.max_steps
		max_id_bytes:      cfg.max_id_bytes
		max_payload_bytes: cfg.max_payload_bytes
		capacity_policy:   .reject_when_full
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'failed to initialize receipt ledger')
	}
	return Run{
		schema_ver:        cfg.schema_version
		clock_domain_id:   cfg.clock.domain_id()
		clock_epoch_val:   cfg.clock_epoch
		uncertain_policy:  cfg.uncertain_policy
		clock:             cfg.clock
		journal_cfg:       cfg.journal
		checkpoint_cfg:    cfg.checkpoint
		max_steps:         cfg.max_steps
		max_timers:        cfg.max_timers
		max_compensations: cfg.max_compensations
		max_id_bytes:      cfg.max_id_bytes
		max_payload_bytes: cfg.max_payload_bytes
		initialized:       true
		run_id_str:        cfg.run_id.clone()
		workflow_name_str: cfg.workflow_name.clone()
		status_val:        .running
		next_timer_seq:    1
		next_comp_seq:     1
		steps:             []StepEntry{cap: cfg.max_steps}
		timers:            []TimerEntry{cap: cfg.max_timers}
		compensations:     []CompEntry{cap: cfg.max_compensations}
		j:                 j
		receipts:          ledger
	}
}

// start_memory creates a fresh memory-backed durable workflow Run.
pub fn start_memory(cfg RunConfig) !Run {
	cfg.validate()!
	mut j := journal.open_memory(cfg.journal) or { return map_journal_err(err) }
	mut j_owned := true
	defer {
		if j_owned {
			j.destroy()
		}
	}
	mut r := new_empty_run(cfg, j)!
	j_owned = false
	mut ok := false
	defer {
		if !ok {
			r.destroy()
		}
	}
	now_ns := cfg.clock.now_ns()
	r.last_observed_now_ns = now_ns
	rec := WfRecord{
		kind:            .run_started
		run_id:          r.run_id_str
		workflow_name:   r.workflow_name_str
		schema_version:  r.schema_ver
		clock_domain_id: r.clock_domain_id
		clock_epoch:     r.clock_epoch_val
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	ok = true
	return r
}

// start_file creates a fresh file-backed durable workflow Run at path.
// Rejects an existing file at path with err_invalid_state without modifying it.
pub fn start_file(path string, cfg RunConfig) !Run {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_input, .invalid_input, 'workflow file path must not be empty')
	}
	if os.exists(path) {
		return errors.new_literal(err_invalid_state, .conflict, 'workflow file already exists')
	}
	mut j := journal.open_file(path, cfg.journal) or { return map_journal_err(err) }
	mut ok := false
	defer {
		if !ok {
			os.rm(path) or { errors.destroy_error(err) }
		}
	}
	mut j_owned := true
	defer {
		if j_owned {
			j.destroy()
		}
	}
	mut r := new_empty_run(cfg, j)!
	j_owned = false
	defer {
		if !ok {
			r.destroy()
		}
	}
	now_ns := cfg.clock.now_ns()
	r.last_observed_now_ns = now_ns
	rec := WfRecord{
		kind:            .run_started
		run_id:          r.run_id_str
		workflow_name:   r.workflow_name_str
		schema_version:  r.schema_ver
		clock_domain_id: r.clock_domain_id
		clock_epoch:     r.clock_epoch_val
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	ok = true
	return r
}

fn (r &Run) find_step_idx(key string) int {
	if r.steps.len == 0 {
		return -1
	}
	return r.step_index.find_step(r.steps, key, wf_hash_str(key))
}

fn (r &Run) find_timer_idx(timer_id string) int {
	if r.timers.len == 0 {
		return -1
	}
	return r.timer_index.find_timer(r.timers, timer_id, wf_hash_str(timer_id))
}

fn (r &Run) find_comp_idx(key string) int {
	if r.compensations.len == 0 {
		return -1
	}
	return r.comp_index.find_comp(r.compensations, key, wf_hash_str(key))
}

fn (r &Run) has_uncertain_items() bool {
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .uncertain {
			return true
		}
	}
	for i in 0 .. r.compensations.len {
		if r.compensations[i].status == .uncertain {
			return true
		}
	}
	return false
}

fn is_terminal_run_status(s RunStatus) bool {
	return s == .completed || s == .canceled || s == .compensated
}

fn error_code_fits_i32(code int) bool {
	return code >= int(min_i32) && code <= int(max_i32)
}

fn clamp_error_code_i32(code int) i32 {
	if code > int(max_i32) {
		return max_i32
	}
	if code < int(min_i32) {
		return min_i32
	}
	return i32(code)
}

fn (r &Run) has_blocking_uncertain_comps() bool {
	for i in 0 .. r.compensations.len {
		if r.compensations[i].status == .uncertain
			&& (r.compensations[i].idempotency == .non_idempotent
				|| r.uncertain_policy == .mark_uncertain) {
			return true
		}
	}
	return false
}

fn (r &Run) has_blocking_uncertain_items() bool {
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .uncertain
			&& (r.steps[i].idempotency == .non_idempotent || r.uncertain_policy == .mark_uncertain) {
			return true
		}
	}
	return r.has_blocking_uncertain_comps()
}

fn (r &Run) is_blocking_idempotency(idem StepIdempotency) bool {
	return idem == .non_idempotent || r.uncertain_policy == .mark_uncertain
}

fn (mut r Run) resolve_reconciliation_status() {
	if r.status_val != .awaiting_reconciliation {
		return
	}
	mut comp_started := r.had_comp_started
	if !comp_started {
		for i in 0 .. r.compensations.len {
			c := &r.compensations[i]
			if c.attempts > 0 || c.status in [.in_flight, .completed, .failed, .uncertain] {
				comp_started = true
				r.had_comp_started = true
				break
			}
		}
	}
	if comp_started {
		if r.has_blocking_uncertain_comps() {
			return
		}
		r.status_val = .compensating
	} else {
		if r.has_blocking_uncertain_items() {
			return
		}
		if r.had_run_failed {
			r.status_val = .failed
		} else {
			r.status_val = .running
		}
	}
}

fn (mut r Run) resolve_reconciliation_status_replay(id &ReplayIdentity) {
	if r.status_val != .awaiting_reconciliation {
		return
	}
	if r.had_comp_started {
		if id.blocking_unresolved_comps > 0 {
			return
		}
		r.status_val = .compensating
	} else {
		if id.blocking_unresolved_steps > 0 || id.blocking_unresolved_comps > 0 {
			return
		}
		if r.had_run_failed {
			r.status_val = .failed
		} else {
			r.status_val = .running
		}
	}
}

struct ReplayIdentity {
mut:
	saw_start                  bool
	run_id                     string
	wf_name                    string
	schema                     u32
	dom                        u64
	epoch                      u64
	non_idem_unresolved_steps  int
	non_idem_unresolved_comps  int
	blocking_unresolved_steps  int
	blocking_unresolved_comps  int
	in_flight_or_uncertain_cmp int
	completed_comp_suffix      int
}

fn (mut id ReplayIdentity) destroy() {
	unsafe {
		if id.run_id != '' {
			id.run_id.free()
		}
		if id.wf_name != '' {
			id.wf_name.free()
		}
	}
	id = ReplayIdentity{}
}

fn (mut r Run) apply_replayed_record(rec WfRecord, mut id ReplayIdentity) ! {
	if rec.observed_now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_corrupt_history, .corrupt, 'regressed observed_now_ns in journal')
	}
	if rec.kind != .run_started && !id.saw_start {
		return errors.new_literal(err_corrupt_history, .corrupt, 'record before run_started in journal')
	}
	if is_terminal_run_status(r.status_val) {
		if r.status_val == .completed || rec.kind !in [.step_reconciled, .comp_reconciled] {
			return errors.new_literal(err_corrupt_history, .corrupt, 'record after terminal workflow status')
		}
	}
	r.last_observed_now_ns = rec.observed_now_ns
	match rec.kind {
		.run_started {
			if id.saw_start {
				return errors.new_literal(err_corrupt_history, .corrupt, 'duplicate run_started record')
			}
			id.saw_start = true
			unsafe {
				if id.run_id != '' {
					id.run_id.free()
				}
				if id.wf_name != '' {
					id.wf_name.free()
				}
			}
			id.run_id = rec.run_id.clone()
			id.wf_name = rec.workflow_name.clone()
			id.schema = rec.schema_version
			id.dom = rec.clock_domain_id
			id.epoch = rec.clock_epoch
			r.status_val = .running
		}
		.step_dispatched {
			if r.status_val == .awaiting_reconciliation {
				if r.had_comp_started || r.had_run_failed
					|| id.non_idem_unresolved_steps > 0
					|| id.non_idem_unresolved_comps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'step_dispatched while awaiting non-idempotent reconciliation')
				}
				r.status_val = .running
			} else if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'step_dispatched while run is not running')
			}
			if id.non_idem_unresolved_steps > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'step_dispatched while non_idempotent step unresolved')
			}
			idx := r.find_step_idx(rec.idempotency_key)
			if idx >= 0 {
				if r.steps[idx].step_name != rec.step_name
					|| r.steps[idx].idempotency != rec.idempotency
					|| r.steps[idx].effect_id != rec.effect_id
					|| !bytes_equal_wf(r.steps[idx].input, rec.input) {
					return errors.new_literal(err_corrupt_history, .corrupt, 'corrupt step dispatch mismatch')
				}
				if r.steps[idx].idempotency == .non_idempotent {
					return errors.new_literal(err_corrupt_history, .corrupt, 'second step_dispatched on non_idempotent step')
				}
				if r.steps[idx].status in [.succeeded, .failed_permanent] {
					return errors.new_literal(err_corrupt_history, .corrupt, 'step_dispatched resurrects terminal step')
				}
				if r.steps[idx].status == .failed_retryable
					&& rec.observed_now_ns < r.steps[idx].next_retry_at_ns {
					return errors.new_literal(err_corrupt_history, .corrupt, 'step_dispatched before retry deadline')
				}
				if r.steps[idx].attempt == max_u32 || rec.attempt != r.steps[idx].attempt + 1 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'non-contiguous step_dispatched attempt')
				}
				unsafe {
					if r.steps[idx].result_payload.cap > 0 {
						r.steps[idx].result_payload.free()
					}
				}
				was_unresolved := r.steps[idx].status in [.pending, .uncertain]
				r.steps[idx].result_payload = []u8{}
				r.steps[idx].attempt = rec.attempt
				r.steps[idx].status = .pending
				r.steps[idx].unbudgeted_retry = false
				if !was_unresolved && r.is_blocking_idempotency(r.steps[idx].idempotency) {
					id.blocking_unresolved_steps++
				}
			} else {
				if rec.attempt != 1 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'initial step_dispatched attempt must be 1')
				}
				if r.steps.len >= r.max_steps {
					return errors.new_literal(err_corrupt_history, .corrupt, 'step count exceeds max_steps')
				}
				r.step_index.ensure_step_cap(r.steps, r.steps.len + 1) or {
					errors.destroy_error(err)
					return errors.new_literal(err_corrupt_history, .corrupt, 'step index capacity exceeded')
				}
				kh := wf_hash_str(rec.idempotency_key)
				new_idx := r.steps.len
				r.steps << StepEntry{
					step_name:       rec.step_name.clone()
					idempotency_key: rec.idempotency_key.clone()
					key_hash:        kh
					idempotency:     rec.idempotency
					effect_id:       rec.effect_id
					input:           clone_bytes_wf(rec.input)
					attempt:         rec.attempt
					status:          .pending
				}
				wf_insert_bucket(mut r.step_index.buckets, kh, new_idx)
				if rec.idempotency == .non_idempotent {
					id.non_idem_unresolved_steps++
				}
				if r.is_blocking_idempotency(rec.idempotency) {
					id.blocking_unresolved_steps++
				}
			}
		}
		.step_completed {
			if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'step_completed while run is not running')
			}
			idx := r.find_step_idx(rec.idempotency_key)
			if idx < 0 || r.steps[idx].status != .pending || rec.attempt != r.steps[idx].attempt {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_completed transition')
			}
			if r.steps[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_steps--
			}
			if r.is_blocking_idempotency(r.steps[idx].idempotency) {
				id.blocking_unresolved_steps--
			}
			unsafe {
				if r.steps[idx].result_payload.cap > 0 {
					r.steps[idx].result_payload.free()
				}
			}
			r.steps[idx].attempt = rec.attempt
			r.steps[idx].status = .succeeded
			r.steps[idx].error_code = 0
			r.steps[idx].unbudgeted_retry = false
			r.steps[idx].result_payload = clone_bytes_wf(rec.result_payload)
		}
		.step_failed_retryable {
			if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'step_failed_retryable while run is not running')
			}
			idx := r.find_step_idx(rec.idempotency_key)
			if idx < 0 || r.steps[idx].status != .pending || rec.attempt != r.steps[idx].attempt
				|| r.steps[idx].idempotency == .non_idempotent {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_failed_retryable transition')
			}
			if r.is_blocking_idempotency(r.steps[idx].idempotency) {
				id.blocking_unresolved_steps--
			}
			r.steps[idx].attempt = rec.attempt
			r.steps[idx].status = .failed_retryable
			r.steps[idx].error_code = int(rec.error_code)
			r.steps[idx].rng_state = rec.rng_state
			r.steps[idx].has_rng_state = true
			r.steps[idx].unbudgeted_retry = false
			r.steps[idx].next_retry_at_ns = rec.next_retry_at_ns
		}
		.step_failed_permanent {
			if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'step_failed_permanent while run is not running')
			}
			idx := r.find_step_idx(rec.idempotency_key)
			if idx < 0 || r.steps[idx].status != .pending || rec.attempt != r.steps[idx].attempt {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_failed_permanent transition')
			}
			if r.steps[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_steps--
			}
			if r.is_blocking_idempotency(r.steps[idx].idempotency) {
				id.blocking_unresolved_steps--
			}
			r.steps[idx].attempt = rec.attempt
			r.steps[idx].status = .failed_permanent
			r.steps[idx].error_code = int(rec.error_code)
			r.steps[idx].unbudgeted_retry = false
		}
		.step_reconciled {
			idx := r.find_step_idx(rec.idempotency_key)
			if idx < 0 || r.steps[idx].status !in [.pending, .uncertain]
				|| rec.attempt != r.steps[idx].attempt {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_reconciled transition')
			}
			if r.steps[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_steps--
			}
			if r.is_blocking_idempotency(r.steps[idx].idempotency) {
				id.blocking_unresolved_steps--
			}
			unsafe {
				if r.steps[idx].result_payload.cap > 0 {
					r.steps[idx].result_payload.free()
				}
			}
			r.steps[idx].attempt = rec.attempt
			r.steps[idx].status = rec.resolved_status
			r.steps[idx].error_code = int(rec.error_code)
			r.steps[idx].unbudgeted_retry = (rec.resolved_status == .failed_retryable)
			r.steps[idx].result_payload = clone_bytes_wf(rec.result_payload)
			r.resolve_reconciliation_status_replay(&id)
		}
		.timer_scheduled {
			if r.status_val == .awaiting_reconciliation {
				if r.had_comp_started || r.had_run_failed
					|| id.non_idem_unresolved_steps > 0
					|| id.non_idem_unresolved_comps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'timer_scheduled while awaiting non-idempotent reconciliation')
				}
				r.status_val = .running
			} else if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_scheduled while run is not running')
			}
			if id.non_idem_unresolved_steps > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_scheduled while non_idempotent step unresolved')
			}
			idx := r.find_timer_idx(rec.timer_id)
			if idx >= 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'duplicate timer_scheduled')
			}
			if r.timers.len >= r.max_timers {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer count exceeds max_timers')
			}
			if rec.timer_seq != r.next_timer_seq {
				return errors.new_literal(err_corrupt_history, .corrupt, 'non-contiguous timer_seq in journal')
			}
			next_tseq := memory.checked_add_u64(rec.timer_seq, 1) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_seq overflow in journal')
			}
			r.timer_index.ensure_timer_cap(r.timers, r.timers.len + 1) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer index capacity exceeded')
			}
			th := wf_hash_str(rec.timer_id)
			new_tidx := r.timers.len
			r.timers << TimerEntry{
				timer_id:   rec.timer_id.clone()
				id_hash:    th
				timer_seq:  rec.timer_seq
				delay_ns:   rec.delay_ns
				fire_at_ns: rec.fire_at_ns
				status:     .pending
			}
			wf_insert_bucket(mut r.timer_index.buckets, th, new_tidx)
			r.next_timer_seq = next_tseq
		}
		.timer_fired {
			if r.status_val == .awaiting_reconciliation {
				if r.had_comp_started || r.had_run_failed
					|| id.non_idem_unresolved_steps > 0
					|| id.non_idem_unresolved_comps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'timer_fired while awaiting non-idempotent reconciliation')
				}
				r.status_val = .running
			} else if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_fired while run is not running')
			}
			if id.non_idem_unresolved_steps > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_fired while non_idempotent step unresolved')
			}
			idx := r.find_timer_idx(rec.timer_id)
			if idx < 0 || r.timers[idx].status != .pending
				|| rec.observed_now_ns < r.timers[idx].fire_at_ns {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid timer_fired transition')
			}
			r.timers[idx].status = .fired
		}
		.timer_canceled {
			if r.status_val == .awaiting_reconciliation {
				if r.had_comp_started || r.had_run_failed
					|| id.non_idem_unresolved_steps > 0
					|| id.non_idem_unresolved_comps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'timer_canceled while awaiting non-idempotent reconciliation')
				}
				r.status_val = .running
			} else if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_canceled while run is not running')
			}
			if id.non_idem_unresolved_steps > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_canceled while non_idempotent step unresolved')
			}
			idx := r.find_timer_idx(rec.timer_id)
			if idx < 0 || r.timers[idx].status != .pending {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid timer_canceled transition')
			}
			r.timers[idx].status = .canceled
		}
		.comp_registered {
			if r.status_val == .awaiting_reconciliation {
				if r.had_comp_started || r.had_run_failed
					|| id.non_idem_unresolved_steps > 0
					|| id.non_idem_unresolved_comps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'comp_registered while awaiting non-idempotent reconciliation')
				}
				r.status_val = .running
			} else if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_registered while run is not running')
			}
			if id.non_idem_unresolved_steps > 0 || id.completed_comp_suffix > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_registered while non_idempotent step unresolved or compensations completed')
			}
			idx := r.find_comp_idx(rec.idempotency_key)
			if idx >= 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'duplicate comp_registered')
			}
			if r.compensations.len >= r.max_compensations {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp count exceeds max_compensations')
			}
			if rec.comp_seq != r.next_comp_seq {
				return errors.new_literal(err_corrupt_history, .corrupt, 'non-contiguous comp_seq in journal')
			}
			next_cseq := memory.checked_add_u64(rec.comp_seq, 1) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_seq overflow in journal')
			}
			r.comp_index.ensure_comp_cap(r.compensations, r.compensations.len + 1) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp index capacity exceeded')
			}
			ch := wf_hash_str(rec.idempotency_key)
			new_cidx := r.compensations.len
			r.compensations << CompEntry{
				comp_seq:        rec.comp_seq
				idempotency_key: rec.idempotency_key.clone()
				key_hash:        ch
				idempotency:     rec.idempotency
				target:          rec.target.clone()
				payload:         clone_bytes_wf(rec.payload)
				status:          .registered
			}
			wf_insert_bucket(mut r.comp_index.buckets, ch, new_cidx)
			r.next_comp_seq = next_cseq
		}
		.comp_dispatched {
			if r.status_val == .awaiting_reconciliation {
				if id.non_idem_unresolved_comps > 0
					|| (!r.had_comp_started && id.non_idem_unresolved_steps > 0) {
					return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched while awaiting non-idempotent reconciliation')
				}
				r.status_val = .compensating
			} else if r.status_val == .running {
				if id.non_idem_unresolved_steps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched while non_idempotent step unresolved')
				}
			} else if r.status_val !in [.failed, .compensating] {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched in invalid run state')
			}
			if id.non_idem_unresolved_comps > 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched while non_idempotent compensation unresolved')
			}
			idx := r.find_comp_idx(rec.idempotency_key)
			if idx < 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched without registration')
			}
			expected_idx := r.compensations.len - 1 - id.completed_comp_suffix
			if idx != expected_idx {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched violates LIFO order')
			}
			if r.compensations[idx].status == .completed {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_dispatched resurrects completed compensation')
			}
			if r.compensations[idx].status in [.in_flight, .uncertain]
				&& r.compensations[idx].idempotency == .non_idempotent {
				return errors.new_literal(err_corrupt_history, .corrupt, 'double comp_dispatched on non_idempotent compensation')
			}
			if r.compensations[idx].attempts == max_u32
				|| rec.attempt != r.compensations[idx].attempts + 1 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'non-contiguous comp_dispatched attempt')
			}
			was_unresolved := r.compensations[idx].status in [.in_flight, .uncertain]
			r.compensations[idx].attempts = rec.attempt
			r.compensations[idx].status = .in_flight
			if !was_unresolved {
				id.in_flight_or_uncertain_cmp++
				if r.compensations[idx].idempotency == .non_idempotent {
					id.non_idem_unresolved_comps++
				}
				if r.is_blocking_idempotency(r.compensations[idx].idempotency) {
					id.blocking_unresolved_comps++
				}
			}
			r.had_comp_started = true
			if r.status_val == .running || r.status_val == .failed {
				r.status_val = .compensating
			}
		}
		.comp_completed {
			if r.status_val != .compensating {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_completed while run is not compensating')
			}
			idx := r.find_comp_idx(rec.idempotency_key)
			if idx < 0 || r.compensations[idx].status != .in_flight
				|| rec.attempt != r.compensations[idx].attempts {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_completed transition')
			}
			id.in_flight_or_uncertain_cmp--
			if r.compensations[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_comps--
			}
			if r.is_blocking_idempotency(r.compensations[idx].idempotency) {
				id.blocking_unresolved_comps--
			}
			r.compensations[idx].attempts = rec.attempt
			r.compensations[idx].status = .completed
			r.compensations[idx].error_code = 0
			id.completed_comp_suffix++
		}
		.comp_failed {
			if r.status_val != .compensating {
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp_failed while run is not compensating')
			}
			idx := r.find_comp_idx(rec.idempotency_key)
			if idx < 0 || r.compensations[idx].status != .in_flight
				|| rec.attempt != r.compensations[idx].attempts {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_failed transition')
			}
			id.in_flight_or_uncertain_cmp--
			if r.compensations[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_comps--
			}
			if r.is_blocking_idempotency(r.compensations[idx].idempotency) {
				id.blocking_unresolved_comps--
			}
			r.compensations[idx].attempts = rec.attempt
			r.compensations[idx].status = .failed
			r.compensations[idx].error_code = int(rec.error_code)
			r.had_comp_started = true
		}
		.comp_reconciled {
			idx := r.find_comp_idx(rec.idempotency_key)
			if idx < 0 || r.compensations[idx].status !in [.in_flight, .uncertain] {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_reconciled transition')
			}
			id.in_flight_or_uncertain_cmp--
			if r.compensations[idx].idempotency == .non_idempotent {
				id.non_idem_unresolved_comps--
			}
			if r.is_blocking_idempotency(r.compensations[idx].idempotency) {
				id.blocking_unresolved_comps--
			}
			r.compensations[idx].error_code = int(rec.error_code)
			if rec.resolved_status == .succeeded {
				r.compensations[idx].status = .completed
				id.completed_comp_suffix++
			} else if rec.resolved_status == .failed_permanent {
				r.compensations[idx].status = .failed
			} else {
				r.compensations[idx].status = .registered
			}
			r.resolve_reconciliation_status_replay(&id)
		}
		.run_completed {
			if r.status_val != .running {
				return errors.new_literal(err_corrupt_history, .corrupt, 'run_completed in invalid run state')
			}
			for i in 0 .. r.steps.len {
				if r.steps[i].status in [.pending, .uncertain] {
					return errors.new_literal(err_corrupt_history, .corrupt, 'run_completed with incomplete step')
				}
			}
			for i in 0 .. r.compensations.len {
				if r.compensations[i].status in [.in_flight, .uncertain] {
					return errors.new_literal(err_corrupt_history, .corrupt, 'run_completed with incomplete compensation')
				}
			}
			unsafe {
				if r.output_bytes.cap > 0 {
					r.output_bytes.free()
				}
			}
			r.output_bytes = clone_bytes_wf(rec.output)
			r.status_val = .completed
		}
		.run_failed {
			if r.status_val !in [.running, .awaiting_reconciliation]
				&& !(r.status_val == .compensating && id.in_flight_or_uncertain_cmp > 0) {
				return errors.new_literal(err_corrupt_history, .corrupt, 'run_failed in invalid run state')
			}
			r.run_error_code = int(rec.error_code)
			r.had_run_failed = true
			r.status_val = .failed
		}
		.run_canceled {
			if r.status_val !in [.running, .awaiting_reconciliation]
				&& !(r.status_val == .compensating && id.in_flight_or_uncertain_cmp > 0) {
				return errors.new_literal(err_corrupt_history, .corrupt, 'run_canceled in invalid run state')
			}
			r.status_val = .canceled
		}
		.run_compensated {
			if r.status_val == .awaiting_reconciliation {
				if id.non_idem_unresolved_comps > 0
					|| (!r.had_comp_started && id.non_idem_unresolved_steps > 0) {
					return errors.new_literal(err_corrupt_history, .corrupt, 'run_compensated while awaiting non-idempotent reconciliation')
				}
				r.status_val = .compensating
			} else if r.status_val == .running {
				if id.non_idem_unresolved_steps > 0 {
					return errors.new_literal(err_corrupt_history, .corrupt, 'run_compensated while non_idempotent step unresolved')
				}
			} else if r.status_val !in [.failed, .compensating] {
				return errors.new_literal(err_corrupt_history, .corrupt, 'run_compensated in invalid run state')
			}
			if id.completed_comp_suffix != r.compensations.len {
				return errors.new_literal(err_corrupt_history, .corrupt, 'run_compensated with uncompleted compensation')
			}
			r.status_val = .compensated
		}
		.unset {
			return errors.new_literal(err_corrupt_history, .corrupt, 'unset record kind in journal')
		}
	}
}

fn replay_journal_into_run_at(mut r Run, cfg RunConfig, observed_now_ns u64) ! {
	mut id := ReplayIdentity{}
	defer {
		id.destroy()
	}

	mut from_seq := u64(1)
	if mut snap := r.j.latest_snapshot() {
		snap_payload_len := u64(snap.payload_view().len)
		mut wsnap := decode_wfs1(snap.payload_view(), cfg) or {
			snap.destroy()
			return err
		}
		snap_seq := snap.at_seq()
		snap.destroy()
		id.saw_start = true
		id.run_id = wsnap.run_id.clone()
		id.wf_name = wsnap.workflow_name.clone()
		id.schema = wsnap.schema_version
		id.dom = wsnap.clock_domain_id
		id.epoch = wsnap.clock_epoch
		r.last_observed_now_ns = wsnap.last_observed_now_ns
		r.status_val = wsnap.status
		r.had_comp_started = wsnap.had_comp_started
		r.had_run_failed = wsnap.had_run_failed
		r.next_timer_seq = wsnap.next_timer_seq
		r.next_comp_seq = wsnap.next_comp_seq
		r.run_error_code = int(wsnap.run_error_code)
		r.output_bytes = clone_bytes_wf(wsnap.output)
		r.last_checkpoint_seq = snap_seq
		r.last_snapshot_bytes = snap_payload_len
		r.interval_ref_snap_cost = snapshot_write_cost_for_payload(snap_payload_len, cfg.checkpoint.compact_after_checkpoint)
		for i in 0 .. wsnap.steps.len {
			r.steps << wsnap.steps[i]
		}
		for i in 0 .. wsnap.timers.len {
			r.timers << wsnap.timers[i]
		}
		for i in 0 .. wsnap.compensations.len {
			r.compensations << wsnap.compensations[i]
		}
		unsafe {
			if wsnap.steps.cap > 0 {
				wsnap.steps.free()
			}
			if wsnap.timers.cap > 0 {
				wsnap.timers.free()
			}
			if wsnap.compensations.cap > 0 {
				wsnap.compensations.free()
			}
		}
		wsnap.steps = []StepEntry{}
		wsnap.timers = []TimerEntry{}
		wsnap.compensations = []CompEntry{}
		wsnap.destroy()
		if r.steps.len > 0 {
			r.step_index.ensure_step_cap(r.steps, r.steps.len) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'step index capacity exceeded')
			}
		}
		if r.timers.len > 0 {
			r.timer_index.ensure_timer_cap(r.timers, r.timers.len) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer index capacity exceeded')
			}
		}
		if r.compensations.len > 0 {
			r.comp_index.ensure_comp_cap(r.compensations, r.compensations.len) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'comp index capacity exceeded')
			}
		}
		for i in 0 .. r.steps.len {
			if r.steps[i].status in [.pending, .uncertain] {
				if r.steps[i].idempotency == .non_idempotent {
					id.non_idem_unresolved_steps++
				}
				if r.is_blocking_idempotency(r.steps[i].idempotency) {
					id.blocking_unresolved_steps++
				}
			}
		}
		for i in 0 .. r.compensations.len {
			if r.compensations[i].status in [.in_flight, .uncertain] {
				id.in_flight_or_uncertain_cmp++
				if r.compensations[i].idempotency == .non_idempotent {
					id.non_idem_unresolved_comps++
				}
				if r.is_blocking_idempotency(r.compensations[i].idempotency) {
					id.blocking_unresolved_comps++
				}
			}
		}
		for i := r.compensations.len - 1; i >= 0; i-- {
			if r.compensations[i].status == .completed {
				id.completed_comp_suffix++
			} else {
				break
			}
		}
		from_seq = memory.checked_add_u64(snap_seq, 1) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_history, .corrupt, 'snapshot sequence overflow')
		}
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code != journal.err_out_of_bounds {
			return errors.new_literal(err_corrupt_history, .corrupt, 'corrupt workflow snapshot')
		}
	}

	mut ctx := bctx.background()
	mut cur := r.j.replay_from(from_seq) or { return map_journal_err(err) }
	defer {
		cur.destroy()
	}
	for {
		mut jrec, has_more := cur.next(&ctx, mut r.j) or { return map_journal_err(err) }
		if !has_more {
			jrec.destroy()
			break
		}
		if jrec.kind() == .event {
			rec_payload_len := u64(jrec.payload_view().len)
			mut wfrec := decode_wfj1(jrec.payload_view(), cfg) or {
				jrec.destroy()
				return err
			}
			jrec.destroy()
			r.apply_replayed_record(wfrec, mut id) or {
				wfrec.destroy()
				return err
			}
			wfrec.destroy()
			frame_bytes := sat_add_u64(u64(journal.record_overhead_bytes), rec_payload_len)
			r.records_since_checkpoint = sat_add_u64(r.records_since_checkpoint, 1)
			r.replay_bytes_since_checkpoint = sat_add_u64(r.replay_bytes_since_checkpoint,
				frame_bytes)
		} else {
			jrec.destroy()
		}
	}

	if !id.saw_start {
		return errors.new_literal(err_corrupt_history, .corrupt, 'workflow journal missing run_started')
	}
	if id.run_id != cfg.run_id || id.wf_name != cfg.workflow_name || id.schema != cfg.schema_version {
		return errors.new_literal(err_identity_mismatch, .conflict, 'workflow run identity mismatch')
	}
	if id.dom != cfg.clock.domain_id() || id.epoch != cfg.clock_epoch
		|| observed_now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock domain, epoch, or monotonicity mismatch')
	}

	// Resolve unmatched dispatches and re-evaluate snapshot uncertainty against current policy.
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .pending {
			r.steps[i].status = .uncertain
		}
		if r.steps[i].status == .uncertain
			&& (r.steps[i].idempotency == .non_idempotent || r.uncertain_policy == .mark_uncertain) {
			if r.status_val == .running {
				r.status_val = .awaiting_reconciliation
			}
		}
	}
	for i in 0 .. r.compensations.len {
		if r.compensations[i].status == .in_flight {
			r.compensations[i].status = .uncertain
		}
		if r.compensations[i].status == .uncertain
			&& (r.compensations[i].idempotency == .non_idempotent
				|| r.uncertain_policy == .mark_uncertain) {
			if r.status_val == .running || r.status_val == .compensating {
				r.status_val = .awaiting_reconciliation
			}
		}
	}
	r.resolve_reconciliation_status()
	r.recompute_wfs1_body_sizes()
	r.rebuild_receipts()!
}

fn read_file_bounded(path string, max_bytes u64) ![]u8 {
	mut f := os.open_file(path, 'rb') or {
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'failed to open workflow file')
	}
	defer {
		f.close()
	}
	mut chunk := []u8{len: 4096, cap: 4096}
	defer {
		unsafe {
			if chunk.cap > 0 {
				chunk.free()
			}
		}
	}
	effective_max := if max_bytes > u64(max_int) - 64 { u64(max_int) - 64 } else { max_bytes }
	init_cap := if effective_max < 4096 { int(effective_max) } else { 4096 }
	mut out := []u8{cap: init_cap}
	mut ok := false
	defer {
		if !ok {
			unsafe {
				if out.cap > 0 {
					out.free()
				}
			}
		}
	}
	for {
		n := f.read(mut chunk) or {
			if err is os.Eof {
				errors.destroy_error(err)
				break
			}
			errors.destroy_error(err)
			return errors.new_literal(err_io_failed, .unavailable, 'failed to read workflow file')
		}
		if n <= 0 {
			break
		}
		new_len := u64(out.len) + u64(n)
		if new_len > effective_max {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'workflow file exceeds max_total_bytes')
		}
		if int(new_len) > out.cap {
			mut next_cap := if out.cap > max_int / 2 { int(effective_max) } else { out.cap * 2 }
			if next_cap < int(new_len) {
				next_cap = int(new_len)
			}
			if u64(next_cap) > effective_max {
				next_cap = int(effective_max)
			}
			mut grown := []u8{len: out.len, cap: next_cap}
			for i in 0 .. out.len {
				grown[i] = out[i]
			}
			unsafe {
				if out.cap > 0 {
					out.free()
				}
				out = grown
			}
		}
		for i in 0 .. n {
			out << chunk[i]
		}
	}
	if out.len == 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'workflow file is empty')
	}
	ok = true
	return out
}

fn resume_memory_from_bytes_at(raw []u8, cfg RunConfig, observed_now_ns u64) !Run {
	cfg.validate()!
	mut j := journal.open_memory_from_bytes(raw, cfg.journal) or { return map_journal_err(err) }
	mut j_owned := true
	defer {
		if j_owned {
			j.destroy()
		}
	}
	mut r := new_empty_run(cfg, j)!
	j_owned = false
	mut ok := false
	defer {
		if !ok {
			r.destroy()
		}
	}
	replay_journal_into_run_at(mut r, cfg, observed_now_ns)!
	ok = true
	return r
}

// resume_memory_from_bytes reopens and replays a persisted workflow Run from raw journal bytes.
pub fn resume_memory_from_bytes(raw []u8, cfg RunConfig) !Run {
	cfg.validate()!
	return resume_memory_from_bytes_at(raw, cfg, cfg.clock.now_ns())
}

// resume_file reopens and replays an existing file-backed workflow Run at path.
// Verifies identity and clock compatibility before destructive tail recovery.
pub fn resume_file(path string, cfg RunConfig) !Run {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_input, .invalid_input, 'workflow file path must not be empty')
	}
	if !os.exists(path) {
		return errors.new_literal(err_corrupt_history, .corrupt, 'workflow file does not exist')
	}
	raw := read_file_bounded(path, cfg.journal.max_total_bytes)!
	defer {
		unsafe {
			if raw.cap > 0 {
				raw.free()
			}
		}
	}
	probe_now_ns := cfg.clock.now_ns()
	mut probe := resume_memory_from_bytes_at(raw, cfg, probe_now_ns)!
	probe.destroy()
	mut j := journal.open_file(path, cfg.journal) or { return map_journal_err(err) }
	mut j_owned := true
	defer {
		if j_owned {
			j.destroy()
		}
	}
	mut r := new_empty_run(cfg, j)!
	j_owned = false
	mut ok := false
	defer {
		if !ok {
			r.destroy()
		}
	}
	replay_journal_into_run_at(mut r, cfg, probe_now_ns)!
	ok = true
	return r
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
	mut steps_succ := 0
	mut steps_unc := 0
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .succeeded {
			steps_succ++
		} else if r.steps[i].status == .uncertain {
			steps_unc++
		}
	}
	mut t_pend := 0
	mut t_fired := 0
	for i in 0 .. r.timers.len {
		if r.timers[i].status == .pending {
			t_pend++
		} else if r.timers[i].status == .fired {
			t_fired++
		}
	}
	mut c_done := 0
	for i in 0 .. r.compensations.len {
		if r.compensations[i].status == .completed {
			c_done++
		}
	}
	return RunStats{
		status:              r.status_val
		steps_total:         r.steps.len
		steps_succeeded:     steps_succ
		steps_uncertain:     steps_unc
		timers_pending:      t_pend
		timers_fired:        t_fired
		compensations_total: r.compensations.len
		compensations_done:  c_done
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
	return r.j.copy_raw_bytes_into(mut dst) or { return map_journal_err(err) }
}

// set_journal_fault injects a deterministic storage.pages.FaultSpec into the backing journal.
pub fn (mut r Run) set_journal_fault(spec pages.FaultSpec) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	r.j.set_fault(spec) or { return map_journal_err(err) }
}

// clear_journal_fault clears any active injected journal fault.
pub fn (mut r Run) clear_journal_fault() {
	if !r.initialized || r.closed || r.in_callback {
		return
	}
	r.j.clear_fault()
}

fn validate_step_spec(r &Run, spec &StepSpec, step_fn StepFn) !int {
	if spec.step_name == '' || spec.step_name.len > r.max_id_bytes
		|| spec.idempotency_key == '' || spec.idempotency_key.len > r.max_id_bytes
		|| step_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid step spec')
	}
	if spec.input.len > r.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'step input exceeds max_payload_bytes')
	}
	if spec.idempotency == .unset || spec.retry_match == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'step idempotency and retry_match must be set')
	}
	if spec.idempotency == .non_idempotent && spec.retry_match != .never_retry {
		return errors.new_literal(err_invalid_config, .invalid_input, 'non_idempotent step must use never_retry')
	}
	if spec.retry_match == .never_retry {
		if spec.retry.max_attempts != 0 && spec.retry.max_attempts != 1 {
			return errors.new_literal(err_invalid_config, .invalid_input, 'never_retry requires max_attempts 0 or 1')
		}
		return 1
	}
	if spec.retry_match == .use_predicate && spec.classify_retry == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'use_predicate requires classify_retry callback')
	}
	resilience.validate_retry_policy(spec.retry) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid step retry policy')
	}
	if spec.retry.clock.domain_id() != r.clock_domain_id {
		return errors.new_literal(err_invalid_config, .invalid_input, 'retry policy clock domain mismatch')
	}
	if spec.idempotency == .idempotent_only && spec.retry.idempotency != .idempotent_only {
		return errors.new_literal(err_invalid_config, .invalid_input, 'retry policy idempotency mismatch')
	}
	if spec.idempotency == .deduplicated_key && spec.retry.idempotency != .deduplicated_key {
		return errors.new_literal(err_invalid_config, .invalid_input, 'retry policy idempotency mismatch')
	}
	if u64(spec.retry.max_attempts) > u64(max_u32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'retry policy max_attempts exceeds u32')
	}
	return spec.retry.max_attempts
}

fn (mut r Run) execute_step_internal(mut ctx bctx.Context, spec StepSpec, budget &resources.Quota, has_budget bool, step_fn StepFn, user_data voidptr) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	check_wf_ctx(&ctx)!
	max_attempts := validate_step_spec(r, &spec, step_fn)!

	mut idx := r.find_step_idx(spec.idempotency_key)
	mut next_attempt := u32(1)
	mut cur_rng := spec.retry.seed
	mut acquired_recovery_token := false
	mut has_now := false
	mut now_ns := u64(0)
	if idx >= 0 {
		existing := &r.steps[idx]
		if existing.step_name != spec.step_name || existing.idempotency != spec.idempotency
			|| existing.effect_id != spec.effect_id
			|| !bytes_equal_wf(existing.input, spec.input) {
			return errors.new_literal(err_nondeterministic_replay, .conflict, 'nondeterministic step replay')
		}
		if existing.status == .succeeded {
			return StepOutcome{
				disposition: .replayed
				attempt:     existing.attempt
				replayed:    true
				checkpoint:  CheckpointOutcome{
					status: .not_needed
				}
				payload:     clone_bytes_wf(existing.result_payload)
			}
		}
		if existing.status == .failed_permanent {
			return errors.new_literal(err_step_failed, .unavailable, 'step failed permanently')
		}
		if existing.status == .uncertain {
			if existing.idempotency == .non_idempotent || r.uncertain_policy == .mark_uncertain {
				return errors.new_literal(err_uncertain_step, .conflict, 'uncertain step requires explicit reconciliation')
			}
			if r.status_val != .running {
				return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
			}
			if max_attempts < 2 {
				return errors.new_literal(err_uncertain_step, .conflict, 'uncertain step requires explicit reconciliation when max_attempts < 2')
			}
			if u64(existing.attempt) >= u64(max_attempts) {
				return errors.new_literal(err_step_failed, .unavailable, 'step retry attempts exhausted')
			}
			if existing.attempt == max_u32 {
				return errors.new_literal(err_overflow, .invalid_input, 'step attempt overflow')
			}
			next_attempt = existing.attempt + 1
			cur_rng = if existing.has_rng_state { existing.rng_state } else { spec.retry.seed }
			if has_budget {
				if r.journal_fenced {
					return errors.new_literal(err_io_failed, .unavailable, 'workflow journal is fenced')
				}
				mut q := unsafe { &resources.Quota(budget) }
				mut acquired := false
				if aq := q.try_acquire(1) {
					acquired = aq
				} else {
					errors.destroy_error(err)
				}
				if !acquired {
					return errors.new_literal(err_retry_budget_exhausted, .limit_exceeded, 'retry budget exhausted')
				}
				acquired_recovery_token = true
			}
		} else if existing.status == .failed_retryable {
			if r.status_val != .running {
				return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
			}
			now_ns = r.clock.now_ns()
			has_now = true
			if now_ns < r.last_observed_now_ns {
				return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
			}
			if now_ns < existing.next_retry_at_ns {
				return StepOutcome{
					disposition:      .scheduled_retry
					attempt:          existing.attempt
					replayed:         false
					next_retry_at_ns: existing.next_retry_at_ns
					checkpoint:       CheckpointOutcome{
						status: .not_needed
					}
				}
			}
			if u64(existing.attempt) >= u64(max_attempts) {
				return errors.new_literal(err_step_failed, .unavailable, 'step retry attempts exhausted')
			}
			if existing.attempt == max_u32 {
				return errors.new_literal(err_overflow, .invalid_input, 'step attempt overflow')
			}
			next_attempt = existing.attempt + 1
			cur_rng = if existing.has_rng_state { existing.rng_state } else { spec.retry.seed }
			if existing.unbudgeted_retry && has_budget {
				if r.journal_fenced {
					return errors.new_literal(err_io_failed, .unavailable, 'workflow journal is fenced')
				}
				mut q := unsafe { &resources.Quota(budget) }
				mut acquired := false
				if aq := q.try_acquire(1) {
					acquired = aq
				} else {
					errors.destroy_error(err)
				}
				if !acquired {
					return errors.new_literal(err_retry_budget_exhausted, .limit_exceeded, 'retry budget exhausted')
				}
				acquired_recovery_token = true
			}
		} else {
			return errors.new_literal(err_invalid_state, .conflict, 'invalid step state')
		}
	} else {
		if r.status_val == .awaiting_reconciliation {
			return errors.new_literal(err_uncertain_step, .conflict, 'workflow run awaiting reconciliation')
		}
		if r.status_val != .running {
			return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
		}
		if r.steps.len >= r.max_steps {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_steps exceeded')
		}
		r.step_index.ensure_step_cap(r.steps, r.steps.len + 1)!
	}

	if !has_now {
		now_ns = r.clock.now_ns()
		if now_ns < r.last_observed_now_ns {
			if acquired_recovery_token {
				mut q := unsafe { &resources.Quota(budget) }
				q.release(1) or { errors.destroy_error(err) }
			}
			return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
		}
	}

	disp_step_name := if idx >= 0 { r.steps[idx].step_name } else { spec.step_name }
	disp_key := if idx >= 0 { r.steps[idx].idempotency_key } else { spec.idempotency_key }
	disp_input := if idx >= 0 { r.steps[idx].input } else { spec.input }
	disp_rec := WfRecord{
		kind:            .step_dispatched
		step_name:       disp_step_name
		idempotency_key: disp_key
		idempotency:     spec.idempotency
		effect_id:       spec.effect_id
		attempt:         next_attempt
		observed_now_ns: now_ns
		input:           disp_input
	}
	_ = r.append_wf_record(disp_rec) or {
		if acquired_recovery_token && r.last_append_definitely_unwritten {
			mut q := unsafe { &resources.Quota(budget) }
			q.release(1) or { errors.destroy_error(err) }
		}
		return err
	}
	r.last_observed_now_ns = now_ns

	if idx < 0 {
		kh := wf_hash_str(spec.idempotency_key)
		r.steps << StepEntry{
			step_name:       spec.step_name.clone()
			idempotency_key: spec.idempotency_key.clone()
			key_hash:        kh
			idempotency:     spec.idempotency
			effect_id:       spec.effect_id
			input:           clone_bytes_wf(spec.input)
			attempt:         next_attempt
			status:          .pending
		}
		idx = r.steps.len - 1
		wf_insert_bucket(mut r.step_index.buckets, kh, idx)
		r.wfs1_steps_bytes = sat_add_u64(r.wfs1_steps_bytes, wfs1_step_entry_len(&r.steps[idx]))
		empty_p := []u8{}
		_ = r.receipts.record(state.ReceiptSpec{
			idempotency_key: r.steps[idx].idempotency_key
			effect_id:       spec.effect_id
			attempt:         next_attempt
			status:          .pending
			result_payload:  empty_p
		}) or { return map_receipt_err(err) }
	} else {
		if r.steps[idx].status == .uncertain {
			empty_p := []u8{}
			r.receipts.reconcile(r.steps[idx].idempotency_key, .failed_retryable, r.steps[idx].attempt,
				r.steps[idx].error_code, empty_p) or { return map_receipt_err(err) }
		}
		empty_clear := []u8{}
		r.update_step_payload_size(r.steps[idx].result_payload, empty_clear)
		unsafe {
			if r.steps[idx].result_payload.cap > 0 {
				r.steps[idx].result_payload.free()
			}
		}
		r.steps[idx].result_payload = []u8{}
		r.steps[idx].attempt = next_attempt
		r.steps[idx].status = .pending
		r.steps[idx].unbudgeted_retry = false
		empty_p := []u8{}
		_ = r.receipts.record(state.ReceiptSpec{
			idempotency_key: r.steps[idx].idempotency_key
			effect_id:       spec.effect_id
			attempt:         next_attempt
			status:          .pending
			result_payload:  empty_p
		}) or { return map_receipt_err(err) }
	}

	att := StepAttempt{
		run_id:          r.run_id_str
		step_name:       r.steps[idx].step_name
		idempotency_key: r.steps[idx].idempotency_key
		attempt:         next_attempt
		input:           r.steps[idx].input
	}
	mut has_step_err := false
	mut cb_code := 0
	mut retryable := false
	res := step_fn(mut ctx, att, user_data) or {
		has_step_err = true
		cb_code = errors.code_of(err)
		cb_cat := errors.category_of(err)
		if ctx.is_done() || cb_cat == .canceled {
			retryable = false
		} else if spec.retry_match == .use_predicate {
			retryable = spec.classify_retry(err, spec.classify_data)
		} else if spec.retry_match == .retry_transient_categories {
			retryable = (cb_cat == .unavailable || cb_cat == .timeout)
		}
		errors.destroy_error(err)
		StepResult{}
	}
	if !has_step_err {
		return r.finish_step_success(idx, spec, next_attempt, res)
	} else {
		persisted_cb_code := clamp_error_code_i32(cb_code)
		after_now := r.clock.now_ns()
		if after_now < r.last_observed_now_ns {
			r.mark_step_uncertain_on_io_err(idx)
			return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
		}
		if retryable && u64(next_attempt) < u64(max_attempts) {
			mut acquired_retry_token := false
			if has_budget {
				mut q := unsafe { &resources.Quota(budget) }
				mut acquired := false
				if aq := q.try_acquire(1) {
					acquired = aq
				} else {
					errors.destroy_error(err)
				}
				if !acquired {
					fail_rec := WfRecord{
						kind:            .step_failed_permanent
						idempotency_key: r.steps[idx].idempotency_key
						attempt:         next_attempt
						error_code:      i32(err_retry_budget_exhausted)
						observed_now_ns: after_now
					}
					_ = r.append_wf_record(fail_rec) or {
						r.mark_step_uncertain_on_io_err(idx)
						return err
					}
					r.last_observed_now_ns = after_now
					r.steps[idx].status = .failed_permanent
					r.steps[idx].error_code = err_retry_budget_exhausted
					empty_p := []u8{}
					_ = r.receipts.record(state.ReceiptSpec{
						idempotency_key: r.steps[idx].idempotency_key
						effect_id:       spec.effect_id
						attempt:         next_attempt
						status:          .failed_permanent
						error_code:      err_retry_budget_exhausted
						result_payload:  empty_p
					}) or { return map_receipt_err(err) }
					return errors.new_literal(err_retry_budget_exhausted, .limit_exceeded, 'retry budget exhausted')
				}
				acquired_retry_token = true
			}
			delay_ns, next_rng := compute_retry_delay_ns(spec.retry, int(next_attempt),
				cur_rng) or {
				if acquired_retry_token {
					mut q := unsafe { &resources.Quota(budget) }
					q.release(1) or { errors.destroy_error(err) }
				}
				err_code := errors.code_of(err)
				errors.destroy_error(err)
				fail_rec := WfRecord{
					kind:            .step_failed_permanent
					idempotency_key: r.steps[idx].idempotency_key
					attempt:         next_attempt
					error_code:      i32(err_code)
					observed_now_ns: after_now
				}
				_ = r.append_wf_record(fail_rec) or {
					r.mark_step_uncertain_on_io_err(idx)
					return err
				}
				r.last_observed_now_ns = after_now
				r.steps[idx].status = .failed_permanent
				r.steps[idx].error_code = err_code
				empty_p := []u8{}
				_ = r.receipts.record(state.ReceiptSpec{
					idempotency_key: r.steps[idx].idempotency_key
					effect_id:       spec.effect_id
					attempt:         next_attempt
					status:          .failed_permanent
					error_code:      err_code
					result_payload:  empty_p
				}) or { return map_receipt_err(err) }
				return errors.new_literal(err_invalid_config, .invalid_input, 'invalid retry backoff parameters')
			}
			fire_at_ns := memory.checked_add_u64(after_now, delay_ns) or {
				if acquired_retry_token {
					mut q := unsafe { &resources.Quota(budget) }
					q.release(1) or { errors.destroy_error(err) }
				}
				errors.destroy_error(err)
				fail_rec := WfRecord{
					kind:            .step_failed_permanent
					idempotency_key: r.steps[idx].idempotency_key
					attempt:         next_attempt
					error_code:      i32(err_overflow)
					observed_now_ns: after_now
				}
				_ = r.append_wf_record(fail_rec) or {
					r.mark_step_uncertain_on_io_err(idx)
					return err
				}
				r.last_observed_now_ns = after_now
				r.steps[idx].status = .failed_permanent
				r.steps[idx].error_code = err_overflow
				empty_p := []u8{}
				_ = r.receipts.record(state.ReceiptSpec{
					idempotency_key: r.steps[idx].idempotency_key
					effect_id:       spec.effect_id
					attempt:         next_attempt
					status:          .failed_permanent
					error_code:      err_overflow
					result_payload:  empty_p
				}) or { return map_receipt_err(err) }
				return errors.new_literal(err_overflow, .invalid_input, 'retry timestamp overflow')
			}
			ret_rec := WfRecord{
				kind:             .step_failed_retryable
				idempotency_key:  r.steps[idx].idempotency_key
				attempt:          next_attempt
				error_code:       persisted_cb_code
				rng_state:        next_rng
				next_retry_at_ns: fire_at_ns
				observed_now_ns:  after_now
			}
			_ = r.append_wf_record(ret_rec) or {
				if acquired_retry_token && r.last_append_definitely_unwritten {
					mut q := unsafe { &resources.Quota(budget) }
					q.release(1) or { errors.destroy_error(err) }
				}
				r.mark_step_uncertain_on_io_err(idx)
				return err
			}
			r.last_observed_now_ns = after_now
			r.steps[idx].status = .failed_retryable
			r.steps[idx].error_code = int(persisted_cb_code)
			r.steps[idx].rng_state = next_rng
			r.steps[idx].has_rng_state = true
			r.steps[idx].unbudgeted_retry = false
			r.steps[idx].next_retry_at_ns = fire_at_ns
			empty_p := []u8{}
			_ = r.receipts.record(state.ReceiptSpec{
				idempotency_key: r.steps[idx].idempotency_key
				effect_id:       spec.effect_id
				attempt:         next_attempt
				status:          .failed_retryable
				error_code:      int(persisted_cb_code)
				result_payload:  empty_p
			}) or { return map_receipt_err(err) }
			ckpt := r.evaluate_and_run_checkpoint()
			return StepOutcome{
				disposition:      .scheduled_retry
				attempt:          next_attempt
				replayed:         false
				next_retry_at_ns: fire_at_ns
				checkpoint:       ckpt
			}
		}

		perm_rec := WfRecord{
			kind:            .step_failed_permanent
			idempotency_key: r.steps[idx].idempotency_key
			attempt:         next_attempt
			error_code:      persisted_cb_code
			observed_now_ns: after_now
		}
		_ = r.append_wf_record(perm_rec) or {
			r.mark_step_uncertain_on_io_err(idx)
			return err
		}
		r.last_observed_now_ns = after_now
		r.steps[idx].status = .failed_permanent
		r.steps[idx].error_code = int(persisted_cb_code)
		empty_p := []u8{}
		_ = r.receipts.record(state.ReceiptSpec{
			idempotency_key: r.steps[idx].idempotency_key
			effect_id:       spec.effect_id
			attempt:         next_attempt
			status:          .failed_permanent
			error_code:      int(persisted_cb_code)
			result_payload:  empty_p
		}) or { return map_receipt_err(err) }
		return errors.new_literal(err_step_failed, .unavailable, 'workflow step failed permanently')
	}
}

fn (mut r Run) finish_step_success(idx int, spec StepSpec, next_attempt u32, res StepResult) !StepOutcome {
	after_now := r.clock.now_ns()
	if after_now < r.last_observed_now_ns {
		unsafe {
			if res.payload.cap > 0 {
				res.payload.free()
			}
		}
		r.mark_step_uncertain_on_io_err(idx)
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	if res.payload.len > r.max_payload_bytes {
		unsafe {
			if res.payload.cap > 0 {
				res.payload.free()
			}
		}
		fail_rec := WfRecord{
			kind:            .step_failed_permanent
			idempotency_key: r.steps[idx].idempotency_key
			attempt:         next_attempt
			error_code:      i32(err_limit_exceeded)
			observed_now_ns: after_now
		}
		_ = r.append_wf_record(fail_rec) or {
			r.mark_step_uncertain_on_io_err(idx)
			return err
		}
		r.last_observed_now_ns = after_now
		r.steps[idx].status = .failed_permanent
		r.steps[idx].error_code = err_limit_exceeded
		empty_p := []u8{}
		_ = r.receipts.record(state.ReceiptSpec{
			idempotency_key: r.steps[idx].idempotency_key
			effect_id:       spec.effect_id
			attempt:         next_attempt
			status:          .failed_permanent
			error_code:      err_limit_exceeded
			result_payload:  empty_p
		}) or { return map_receipt_err(err) }
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'step result exceeds max_payload_bytes')
	}
	out_bytes := clone_bytes_wf(res.payload)
	unsafe {
		if res.payload.cap > 0 {
			res.payload.free()
		}
	}
	comp_rec := WfRecord{
		kind:            .step_completed
		idempotency_key: r.steps[idx].idempotency_key
		attempt:         next_attempt
		observed_now_ns: after_now
		result_payload:  out_bytes
	}
	_ = r.append_wf_record(comp_rec) or {
		unsafe {
			if out_bytes.cap > 0 {
				out_bytes.free()
			}
		}
		r.mark_step_uncertain_on_io_err(idx)
		return err
	}
	r.last_observed_now_ns = after_now
	r.update_step_payload_size(r.steps[idx].result_payload, out_bytes)
	unsafe {
		if r.steps[idx].result_payload.cap > 0 {
			r.steps[idx].result_payload.free()
		}
	}
	r.steps[idx].status = .succeeded
	r.steps[idx].error_code = 0
	r.steps[idx].unbudgeted_retry = false
	r.steps[idx].result_payload = clone_bytes_wf(out_bytes)
	_ = r.receipts.record(state.ReceiptSpec{
		idempotency_key: r.steps[idx].idempotency_key
		effect_id:       spec.effect_id
		attempt:         next_attempt
		status:          .succeeded
		result_payload:  out_bytes
	}) or {
		unsafe {
			if out_bytes.cap > 0 {
				out_bytes.free()
			}
		}
		return map_receipt_err(err)
	}
	ckpt := r.evaluate_and_run_checkpoint()
	return StepOutcome{
		disposition: .executed
		attempt:     next_attempt
		replayed:    false
		checkpoint:  ckpt
		payload:     out_bytes
	}
}

fn (mut r Run) mark_step_uncertain_on_io_err(idx int) {
	r.steps[idx].status = .uncertain
	if r.steps[idx].idempotency == .non_idempotent || r.uncertain_policy == .mark_uncertain {
		if r.status_val == .running {
			r.status_val = .awaiting_reconciliation
		}
	}
	empty_p := []u8{}
	if _ := r.receipts.record(state.ReceiptSpec{
		idempotency_key: r.steps[idx].idempotency_key
		effect_id:       r.steps[idx].effect_id
		attempt:         r.steps[idx].attempt
		status:          .uncertain
		error_code:      r.steps[idx].error_code
		result_payload:  empty_p
	}) {
	} else {
		errors.destroy_error(err)
	}
}

// execute_step runs or replays a keyed durable step with explicit StepIdempotency and retry policy.
pub fn (mut r Run) execute_step(mut ctx bctx.Context, spec StepSpec, step_fn StepFn, user_data voidptr) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	return r.execute_step_internal(mut ctx, spec, unsafe { nil }, false, step_fn, user_data)
}

// execute_step_with_budget runs or replays a keyed durable step bounded by a base.resources.Quota retry budget.
pub fn (mut r Run) execute_step_with_budget(mut ctx bctx.Context, spec StepSpec, mut budget resources.Quota, step_fn StepFn, user_data voidptr) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	return r.execute_step_internal(mut ctx, spec, &budget, true, step_fn, user_data)
}

// apply_effect bridges a declarative state.EffectView into a durable step, timer, or compensation.
pub fn (mut r Run) apply_effect(mut ctx bctx.Context, eff state.EffectView, opts EffectApplyOptions) !StepOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	match eff.kind {
		.unset {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unset effect kind')
		}
		.schedule_timer {
			fire_at, ckpt := r.schedule_timer_internal(mut ctx, eff.idempotency_key, eff.delay_ns)!
			return StepOutcome{
				disposition:      .timer_scheduled
				next_retry_at_ns: fire_at
				checkpoint:       ckpt
				timer_id_str:     eff.idempotency_key.clone()
			}
		}
		.compensate {
			ckpt := r.register_compensation_internal(mut ctx, CompensationSpec{
				idempotency_key: eff.idempotency_key
				idempotency:     opts.idempotency
				target:          eff.target
				payload:         eff.payload
			})!
			return StepOutcome{
				disposition: .compensation_registered
				checkpoint:  ckpt
			}
		}
		.command, .emit_event, .custom {
			return r.execute_step_internal(mut ctx, StepSpec{
				step_name:       eff.target
				idempotency_key: eff.idempotency_key
				idempotency:     opts.idempotency
				effect_id:       eff.effect_id
				input:           eff.payload
				retry:           opts.retry
				retry_match:     opts.retry_match
				classify_retry:  opts.classify_retry
				classify_data:   opts.classify_data
			}, unsafe { nil }, false, opts.step_fn, opts.user_data)
		}
	}
}

// reconcile_step explicitly resolves an .uncertain step after inspecting external state.
pub fn (mut r Run) reconcile_step(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int, result_payload []u8) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if !error_code_fits_i32(error_code) {
		return errors.new_literal(err_overflow, .invalid_input, 'step error_code outside i32 range')
	}
	if idempotency_key == '' || idempotency_key.len > r.max_id_bytes {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid step idempotency_key')
	}
	if result_payload.len > r.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'reconcile payload exceeds max_payload_bytes')
	}
	if resolved != .succeeded && resolved != .failed_permanent && resolved != .failed_retryable {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid reconcile target status')
	}
	idx := r.find_step_idx(idempotency_key)
	if idx < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'step not found for reconciliation')
	}
	if r.steps[idx].status != .uncertain {
		return errors.new_literal(err_invalid_state, .conflict, 'step is not uncertain')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .step_reconciled
		idempotency_key: idempotency_key
		resolved_status: resolved
		attempt:         r.steps[idx].attempt
		error_code:      i32(error_code)
		observed_now_ns: now_ns
		result_payload:  result_payload
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	new_payload := clone_bytes_wf(result_payload)
	r.update_step_payload_size(r.steps[idx].result_payload, new_payload)
	unsafe {
		if r.steps[idx].result_payload.cap > 0 {
			r.steps[idx].result_payload.free()
		}
	}
	r.steps[idx].status = resolved
	r.steps[idx].error_code = error_code
	r.steps[idx].unbudgeted_retry = (resolved == .failed_retryable)
	r.steps[idx].result_payload = new_payload
	r.receipts.reconcile(idempotency_key, resolved, r.steps[idx].attempt, error_code,
		new_payload) or { return map_receipt_err(err) }
	r.resolve_reconciliation_status()
	_ = r.evaluate_and_run_checkpoint()
}

// complete durably transitions r to .completed with output payload.
pub fn (mut r Run) complete(mut ctx bctx.Context, output []u8) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if output.len > r.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'output payload exceeds max_payload_bytes')
	}
	if r.has_uncertain_items() {
		return errors.new_literal(err_uncertain_step, .conflict, 'cannot complete workflow with uncertain items')
	}
	if r.status_val != .running {
		return errors.new_literal(err_invalid_state, .conflict, 'cannot complete workflow in current state')
	}
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .pending {
			return errors.new_literal(err_invalid_state, .conflict, 'cannot complete workflow with pending steps')
		}
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .run_completed
		observed_now_ns: now_ns
		output:          output
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	new_output := clone_bytes_wf(output)
	unsafe {
		if r.output_bytes.cap > 0 {
			r.output_bytes.free()
		}
	}
	r.output_bytes = new_output
	r.status_val = .completed
	_ = r.evaluate_and_run_checkpoint()
}

// fail durably transitions r to .failed with error_code.
pub fn (mut r Run) fail(mut ctx bctx.Context, error_code int) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if !error_code_fits_i32(error_code) {
		return errors.new_literal(err_overflow, .invalid_input, 'run error_code outside i32 range')
	}
	if r.status_val != .running && r.status_val != .awaiting_reconciliation {
		return errors.new_literal(err_invalid_state, .conflict, 'cannot fail workflow in current state')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .run_failed
		error_code:      i32(error_code)
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	r.run_error_code = error_code
	r.had_run_failed = true
	r.status_val = .failed
	_ = r.evaluate_and_run_checkpoint()
}

// cancel durably transitions r to .canceled.
pub fn (mut r Run) cancel(mut ctx bctx.Context) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if r.status_val != .running && r.status_val != .awaiting_reconciliation {
		return errors.new_literal(err_invalid_state, .conflict, 'cannot cancel workflow in current state')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .run_canceled
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	r.status_val = .canceled
	_ = r.evaluate_and_run_checkpoint()
}

// sync flushes the underlying storage.journal according to its DurabilityMode.
pub fn (mut r Run) sync() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	r.j.sync() or {
		r.record_journal_io_err(err, true)
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'workflow journal sync failed')
	}
}

// close closes the underlying journal idempotently and marks r closed.
pub fn (mut r Run) close() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	if r.closed {
		return
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	r.j.close() or {
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'workflow journal close failed')
	}
	r.closed = true
}

// destroy closes the journal and frees all owned memory idempotently under -gc none.
pub fn (mut r Run) destroy() {
	if !r.initialized || r.in_callback {
		return
	}
	r.j.destroy()
	r.receipts.destroy()
	r.step_index.destroy()
	r.timer_index.destroy()
	r.comp_index.destroy()
	for i in 0 .. r.steps.len {
		r.steps[i].destroy()
	}
	for i in 0 .. r.timers.len {
		r.timers[i].destroy()
	}
	for i in 0 .. r.compensations.len {
		r.compensations[i].destroy()
	}
	unsafe {
		if r.steps.cap > 0 {
			r.steps.free()
		}
		if r.timers.cap > 0 {
			r.timers.free()
		}
		if r.compensations.cap > 0 {
			r.compensations.free()
		}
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
