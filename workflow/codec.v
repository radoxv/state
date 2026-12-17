// Binary framing helpers (WFJ1 journal records and WFS1 workflow snapshots)
// reusing codec.Writer and codec.Reader (little-endian, bounded).
module workflow

import base.errors
import codec
import memory
import state

// Binary layout constants for WFJ1 records and WFS1 snapshots.
pub const workflow_record_magic = [u8(`W`), `F`, `J`, `1`]!
pub const workflow_snapshot_magic = [u8(`W`), `F`, `S`, `1`]!
pub const workflow_format_version = u16(1)
const workflow_snapshot_version_v2 = u16(2)
const wfs_flag_had_comp_started = u8(1)
const wfs_flag_had_run_failed = u8(2)
const wfs_flag_valid_mask = u8(3)
const wfs_step_flag_has_rng = u8(1)
const wfs_step_flag_unbudgeted_retry = u8(2)
const wfs_step_flag_valid_mask = u8(3)
const min_wfs1_step_v1_bytes = u64(40)
const min_wfs1_step_v2_bytes = u64(41)
const min_wfs1_timer_bytes = u64(27)
const min_wfs1_comp_bytes = u64(23)

fn workflow_codec_limits(cfg RunConfig) !codec.Limits {
	total_elems_a := memory.checked_add_u64(u64(cfg.max_steps), u64(cfg.max_timers)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	total_elems_b := memory.checked_add_u64(total_elems_a, u64(cfg.max_compensations)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	total_elems := memory.checked_add_u64(total_elems_b, 64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	if total_elems > u64(max_int) {
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit exceeds int')
	}
	return codec.Limits{
		max_frame_bytes:   cfg.journal.max_record_bytes
		max_nesting_depth: 8
		max_elements:      int(total_elems)
		max_string_bytes:  u64(cfg.max_id_bytes)
	}
}

fn map_codec_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == codec.err_buffer_too_small || code == codec.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'workflow binary limit exceeded')
	}
	return errors.new_literal(err_corrupt_history, .corrupt, 'corrupt workflow binary record')
}

enum WfRecordKind {
	unset                 = 0
	run_started           = 1
	step_dispatched       = 2
	step_completed        = 3
	step_failed_retryable = 4
	step_failed_permanent = 5
	step_reconciled       = 6
	timer_scheduled       = 7
	timer_fired           = 8
	timer_canceled        = 9
	comp_registered       = 10
	comp_dispatched       = 11
	comp_completed        = 12
	comp_failed           = 13
	comp_reconciled       = 14
	run_completed         = 15
	run_failed            = 16
	run_canceled          = 17
	run_compensated       = 18
}

struct StepEntry {
mut:
	step_name        string
	idempotency_key  string
	key_hash         u64
	idempotency      StepIdempotency
	effect_id        u64
	input            []u8
	attempt          u32
	status           state.ReceiptStatus
	error_code       int
	has_rng_state    bool
	unbudgeted_retry bool
	rng_state        u64
	next_retry_at_ns u64
	result_payload   []u8
}

fn (mut e StepEntry) destroy() {
	unsafe {
		if e.step_name.len > 0 {
			e.step_name.free()
		}
		if e.idempotency_key.len > 0 {
			e.idempotency_key.free()
		}
		if e.input.cap > 0 {
			e.input.free()
		}
		if e.result_payload.cap > 0 {
			e.result_payload.free()
		}
	}
	e = StepEntry{}
}

struct TimerEntry {
mut:
	timer_id   string
	id_hash    u64
	timer_seq  u64
	delay_ns   u64
	fire_at_ns u64
	status     TimerStatus
}

fn (mut t TimerEntry) destroy() {
	unsafe {
		if t.timer_id.len > 0 {
			t.timer_id.free()
		}
	}
	t = TimerEntry{}
}

struct CompEntry {
mut:
	comp_seq        u64
	idempotency_key string
	key_hash        u64
	idempotency     StepIdempotency
	target          string
	payload         []u8
	status          CompensationStatus
	attempts        u32
	error_code      int
}

fn (mut c CompEntry) destroy() {
	unsafe {
		if c.idempotency_key.len > 0 {
			c.idempotency_key.free()
		}
		if c.target.len > 0 {
			c.target.free()
		}
		if c.payload.cap > 0 {
			c.payload.free()
		}
	}
	c = CompEntry{}
}

struct WfRecord {
mut:
	kind             WfRecordKind
	run_id           string
	workflow_name    string
	schema_version   u32
	clock_domain_id  u64
	clock_epoch      u64
	observed_now_ns  u64
	step_name        string
	idempotency_key  string
	idempotency      StepIdempotency
	effect_id        u64
	attempt          u32
	input            []u8
	result_payload   []u8
	error_code       i32
	rng_state        u64
	next_retry_at_ns u64
	resolved_status  state.ReceiptStatus
	timer_id         string
	timer_seq        u64
	delay_ns         u64
	fire_at_ns       u64
	comp_seq         u64
	target           string
	payload          []u8
	output           []u8
}

fn (mut r WfRecord) destroy() {
	unsafe {
		if r.run_id.len > 0 {
			r.run_id.free()
		}
		if r.workflow_name.len > 0 {
			r.workflow_name.free()
		}
		if r.step_name.len > 0 {
			r.step_name.free()
		}
		if r.idempotency_key.len > 0 {
			r.idempotency_key.free()
		}
		if r.input.cap > 0 {
			r.input.free()
		}
		if r.result_payload.cap > 0 {
			r.result_payload.free()
		}
		if r.timer_id.len > 0 {
			r.timer_id.free()
		}
		if r.target.len > 0 {
			r.target.free()
		}
		if r.payload.cap > 0 {
			r.payload.free()
		}
		if r.output.cap > 0 {
			r.output.free()
		}
	}
	r = WfRecord{}
}

struct WfSnapshot {
mut:
	run_id               string
	workflow_name        string
	schema_version       u32
	clock_domain_id      u64
	clock_epoch          u64
	last_observed_now_ns u64
	status               RunStatus
	had_comp_started     bool
	had_run_failed       bool
	next_timer_seq       u64
	next_comp_seq        u64
	run_error_code       i32
	output               []u8
	steps                []StepEntry
	timers               []TimerEntry
	compensations        []CompEntry
}

fn (mut s WfSnapshot) destroy() {
	for i in 0 .. s.steps.len {
		s.steps[i].destroy()
	}
	for i in 0 .. s.timers.len {
		s.timers[i].destroy()
	}
	for i in 0 .. s.compensations.len {
		s.compensations[i].destroy()
	}
	unsafe {
		if s.steps.cap > 0 {
			s.steps.free()
		}
		if s.timers.cap > 0 {
			s.timers.free()
		}
		if s.compensations.cap > 0 {
			s.compensations.free()
		}
		if s.run_id.len > 0 {
			s.run_id.free()
		}
		if s.workflow_name.len > 0 {
			s.workflow_name.free()
		}
		if s.output.cap > 0 {
			s.output.free()
		}
	}
	s = WfSnapshot{}
}

fn clone_bytes_wf(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn bytes_equal_wf(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

fn write_wf_str(mut w codec.Writer, s string) ! {
	w.write_uvarint(u64(s.len))!
	w.write_utf8(s)!
}

fn read_wf_str_owned(mut r codec.Reader, max_id_bytes int) !string {
	slen := r.read_uvarint()!
	if slen > u64(max_id_bytes) {
		return errors.new_literal(err_corrupt_history, .corrupt, 'workflow string exceeds max_id_bytes')
	}
	sv := r.read_utf8_view(int(slen))!
	if sv == '' {
		return ''
	}
	return sv.clone()
}

fn read_wf_payload_owned(mut r codec.Reader, max_payload_bytes int) ![]u8 {
	pv := r.read_length_prefixed_view()!
	if pv.len > max_payload_bytes {
		return errors.new_literal(err_corrupt_history, .corrupt, 'workflow payload exceeds max_payload_bytes')
	}
	return clone_bytes_wf(pv)
}

fn decode_step_idempotency(v u8) !StepIdempotency {
	return match v {
		1 { StepIdempotency.non_idempotent }
		2 { StepIdempotency.idempotent_only }
		3 { StepIdempotency.deduplicated_key }
		else { errors.new_literal(err_corrupt_history, .corrupt, 'invalid step idempotency tag') }
	}
}

fn decode_receipt_status(v u8) !state.ReceiptStatus {
	return match v {
		1 { state.ReceiptStatus.pending }
		2 { state.ReceiptStatus.succeeded }
		3 { state.ReceiptStatus.failed_retryable }
		4 { state.ReceiptStatus.failed_permanent }
		5 { state.ReceiptStatus.uncertain }
		else { errors.new_literal(err_corrupt_history, .corrupt, 'invalid receipt status tag') }
	}
}

fn decode_timer_status(v u8) !TimerStatus {
	return match v {
		1 { TimerStatus.pending }
		2 { TimerStatus.fired }
		3 { TimerStatus.canceled }
		else { errors.new_literal(err_corrupt_history, .corrupt, 'invalid timer status tag') }
	}
}

fn decode_comp_status(v u8) !CompensationStatus {
	return match v {
		1 { CompensationStatus.registered }
		2 { CompensationStatus.in_flight }
		3 { CompensationStatus.completed }
		4 { CompensationStatus.failed }
		5 { CompensationStatus.uncertain }
		else {
			errors.new_literal(err_corrupt_history, .corrupt, 'invalid compensation status tag')
		}
	}
}

fn decode_run_status(v u8) !RunStatus {
	return match v {
		1 { RunStatus.running }
		2 { RunStatus.awaiting_reconciliation }
		3 { RunStatus.compensating }
		4 { RunStatus.completed }
		5 { RunStatus.failed }
		6 { RunStatus.compensated }
		7 { RunStatus.canceled }
		else { errors.new_literal(err_corrupt_history, .corrupt, 'invalid run status tag') }
	}
}

fn encode_wfj1_into(mut buf []u8, cfg RunConfig, rec WfRecord) !int {
	lim := workflow_codec_limits(cfg)!
	mut w := codec.new_writer_into(mut buf, .little, lim) or { return map_codec_err(err) }
	w.write_u8(workflow_record_magic[0]) or { return map_codec_err(err) }
	w.write_u8(workflow_record_magic[1]) or { return map_codec_err(err) }
	w.write_u8(workflow_record_magic[2]) or { return map_codec_err(err) }
	w.write_u8(workflow_record_magic[3]) or { return map_codec_err(err) }
	w.write_u16_le(workflow_format_version) or { return map_codec_err(err) }
	w.write_u8(u8(rec.kind)) or { return map_codec_err(err) }
	w.write_u8(u8(0)) or { return map_codec_err(err) }
	match rec.kind {
		.run_started {
			write_wf_str(mut w, rec.run_id) or { return map_codec_err(err) }
			write_wf_str(mut w, rec.workflow_name) or { return map_codec_err(err) }
			w.write_u32_le(rec.schema_version) or { return map_codec_err(err) }
			w.write_u64_le(rec.clock_domain_id) or { return map_codec_err(err) }
			w.write_u64_le(rec.clock_epoch) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.step_dispatched {
			write_wf_str(mut w, rec.step_name) or { return map_codec_err(err) }
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u8(u8(rec.idempotency)) or { return map_codec_err(err) }
			w.write_u64_le(rec.effect_id) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
			w.write_length_prefixed(rec.input) or { return map_codec_err(err) }
		}
		.step_completed {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
			w.write_length_prefixed(rec.result_payload) or { return map_codec_err(err) }
		}
		.step_failed_retryable {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.rng_state) or { return map_codec_err(err) }
			w.write_u64_le(rec.next_retry_at_ns) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.step_failed_permanent {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.step_reconciled {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u8(u8(rec.resolved_status)) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
			w.write_length_prefixed(rec.result_payload) or { return map_codec_err(err) }
		}
		.timer_scheduled {
			write_wf_str(mut w, rec.timer_id) or { return map_codec_err(err) }
			w.write_u64_le(rec.timer_seq) or { return map_codec_err(err) }
			w.write_u64_le(rec.delay_ns) or { return map_codec_err(err) }
			w.write_u64_le(rec.fire_at_ns) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.timer_fired, .timer_canceled {
			write_wf_str(mut w, rec.timer_id) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.comp_registered {
			w.write_u64_le(rec.comp_seq) or { return map_codec_err(err) }
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u8(u8(rec.idempotency)) or { return map_codec_err(err) }
			write_wf_str(mut w, rec.target) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
			w.write_length_prefixed(rec.payload) or { return map_codec_err(err) }
		}
		.comp_dispatched, .comp_completed {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.comp_failed {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u32_le(rec.attempt) or { return map_codec_err(err) }
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.comp_reconciled {
			write_wf_str(mut w, rec.idempotency_key) or { return map_codec_err(err) }
			w.write_u8(u8(rec.resolved_status)) or { return map_codec_err(err) }
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.run_completed {
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
			w.write_length_prefixed(rec.output) or { return map_codec_err(err) }
		}
		.run_failed {
			w.write_i32(rec.error_code) or { return map_codec_err(err) }
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.run_canceled, .run_compensated {
			w.write_u64_le(rec.observed_now_ns) or { return map_codec_err(err) }
		}
		.unset {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unset workflow record kind')
		}
	}
	return w.written_len()
}

struct Wfj1Header {
	magic_ok bool
	version  u16
	kind_raw u8
	flags    u8
}

fn read_wfj1_header(mut r codec.Reader) !Wfj1Header {
	m0 := r.read_u8()!
	m1 := r.read_u8()!
	m2 := r.read_u8()!
	m3 := r.read_u8()!
	ver := r.read_u16_le()!
	kind_raw := r.read_u8()!
	flags := r.read_u8()!
	return Wfj1Header{
		magic_ok: m0 == workflow_record_magic[0] && m1 == workflow_record_magic[1]
			&& m2 == workflow_record_magic[2] && m3 == workflow_record_magic[3]
		version:  ver
		kind_raw: kind_raw
		flags:    flags
	}
}

fn decode_wfj1_body(mut r codec.Reader, cfg RunConfig, mut rec WfRecord) ! {
	match rec.kind {
		.run_started {
			rec.run_id = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.workflow_name = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.schema_version = r.read_u32_le() or { return map_codec_err(err) }
			rec.clock_domain_id = r.read_u64_le() or { return map_codec_err(err) }
			rec.clock_epoch = r.read_u64_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.run_id == '' || rec.workflow_name == '' || rec.schema_version == 0
				|| rec.clock_epoch == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid run_started fields')
			}
		}
		.step_dispatched {
			rec.step_name = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			idem_raw := r.read_u8() or { return map_codec_err(err) }
			rec.idempotency = decode_step_idempotency(idem_raw)!
			rec.effect_id = r.read_u64_le() or { return map_codec_err(err) }
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.input = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
				return map_codec_err(err)
			}
			if rec.step_name == '' || rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_dispatched fields')
			}
		}
		.step_completed {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.result_payload = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
				return map_codec_err(err)
			}
			if rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_completed fields')
			}
		}
		.step_failed_retryable {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.rng_state = r.read_u64_le() or { return map_codec_err(err) }
			rec.next_retry_at_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.idempotency_key == '' || rec.attempt == 0
				|| rec.next_retry_at_ns < rec.observed_now_ns {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_failed_retryable fields')
			}
		}
		.step_failed_permanent {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_failed_permanent fields')
			}
		}
		.step_reconciled {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			st_raw := r.read_u8() or { return map_codec_err(err) }
			rec.resolved_status = decode_receipt_status(st_raw)!
			if rec.resolved_status != .succeeded && rec.resolved_status != .failed_permanent
				&& rec.resolved_status != .failed_retryable {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_reconciled status')
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.result_payload = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
				return map_codec_err(err)
			}
			if rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid step_reconciled fields')
			}
		}
		.timer_scheduled {
			rec.timer_id = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.timer_seq = r.read_u64_le() or { return map_codec_err(err) }
			rec.delay_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.fire_at_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.timer_id == '' || rec.timer_seq == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid timer_scheduled fields')
			}
			expected_fire := memory.checked_add_u64(rec.observed_now_ns, rec.delay_ns) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_scheduled fire_at_ns overflow')
			}
			if rec.fire_at_ns != expected_fire {
				return errors.new_literal(err_corrupt_history, .corrupt, 'timer_scheduled fire_at_ns mismatch')
			}
		}
		.timer_fired, .timer_canceled {
			rec.timer_id = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.timer_id == '' {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid timer event fields')
			}
		}
		.comp_registered {
			rec.comp_seq = r.read_u64_le() or { return map_codec_err(err) }
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			idem_raw := r.read_u8() or { return map_codec_err(err) }
			rec.idempotency = decode_step_idempotency(idem_raw)!
			rec.target = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.payload = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
				return map_codec_err(err)
			}
			if rec.comp_seq == 0 || rec.idempotency_key == '' || rec.target == '' {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_registered fields')
			}
		}
		.comp_dispatched, .comp_completed {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp event fields')
			}
		}
		.comp_failed {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			rec.attempt = r.read_u32_le() or { return map_codec_err(err) }
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.idempotency_key == '' || rec.attempt == 0 {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_failed fields')
			}
		}
		.comp_reconciled {
			rec.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
				return map_codec_err(err)
			}
			st_raw := r.read_u8() or { return map_codec_err(err) }
			rec.resolved_status = decode_receipt_status(st_raw)!
			if rec.resolved_status != .succeeded && rec.resolved_status != .failed_permanent
				&& rec.resolved_status != .failed_retryable {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_reconciled status')
			}
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			if rec.idempotency_key == '' {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid comp_reconciled fields')
			}
		}
		.run_completed {
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
			rec.output = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
				return map_codec_err(err)
			}
		}
		.run_failed {
			rec.error_code = r.read_i32() or { return map_codec_err(err) }
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
		}
		.run_canceled, .run_compensated {
			rec.observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
		}
		.unset {
			return errors.new_literal(err_corrupt_history, .corrupt, 'unset WFJ1 record kind')
		}
	}
	if r.remaining() != 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'trailing bytes in WFJ1 record')
	}
}

fn decode_wfj1(raw []u8, cfg RunConfig) !WfRecord {
	lim := workflow_codec_limits(cfg)!
	mut r := codec.new_reader(raw, .little, lim) or { return map_codec_err(err) }
	hdr := read_wfj1_header(mut r) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_history, .corrupt, 'truncated WFJ1 header')
	}
	if !hdr.magic_ok || hdr.version != workflow_format_version || hdr.flags != 0
		|| hdr.kind_raw < 1 || hdr.kind_raw > 18 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFJ1 header')
	}
	mut rec := WfRecord{
		kind: unsafe { WfRecordKind(hdr.kind_raw) }
	}
	decode_wfj1_body(mut r, cfg, mut rec) or {
		rec.destroy()
		return err
	}
	return rec
}

fn encode_wfs1_into(mut buf []u8, cfg RunConfig, r &Run) !int {
	lim := workflow_codec_limits(cfg)!
	mut w := codec.new_writer_into(mut buf, .little, lim) or { return map_codec_err(err) }
	w.write_u8(workflow_snapshot_magic[0]) or { return map_codec_err(err) }
	w.write_u8(workflow_snapshot_magic[1]) or { return map_codec_err(err) }
	w.write_u8(workflow_snapshot_magic[2]) or { return map_codec_err(err) }
	w.write_u8(workflow_snapshot_magic[3]) or { return map_codec_err(err) }
	w.write_u16_le(workflow_snapshot_version_v2) or { return map_codec_err(err) }

	write_wf_str(mut w, r.run_id_str) or { return map_codec_err(err) }
	write_wf_str(mut w, r.workflow_name_str) or { return map_codec_err(err) }
	w.write_u32_le(r.schema_ver) or { return map_codec_err(err) }
	w.write_u64_le(r.clock_domain_id) or { return map_codec_err(err) }
	w.write_u64_le(r.clock_epoch_val) or { return map_codec_err(err) }
	w.write_u64_le(r.last_observed_now_ns) or { return map_codec_err(err) }
	w.write_u8(u8(r.status_val)) or { return map_codec_err(err) }
	mut run_flags := u8(0)
	if r.had_comp_started {
		run_flags |= wfs_flag_had_comp_started
	}
	if r.had_run_failed {
		run_flags |= wfs_flag_had_run_failed
	}
	w.write_u8(run_flags) or { return map_codec_err(err) }
	w.write_u64_le(r.next_timer_seq) or { return map_codec_err(err) }
	w.write_u64_le(r.next_comp_seq) or { return map_codec_err(err) }
	w.write_i32(i32(r.run_error_code)) or { return map_codec_err(err) }
	w.write_length_prefixed(r.output_bytes) or { return map_codec_err(err) }

	w.write_u32_le(u32(r.steps.len)) or { return map_codec_err(err) }
	for i in 0 .. r.steps.len {
		st := &r.steps[i]
		write_wf_str(mut w, st.step_name) or { return map_codec_err(err) }
		write_wf_str(mut w, st.idempotency_key) or { return map_codec_err(err) }
		w.write_u8(u8(st.idempotency)) or { return map_codec_err(err) }
		w.write_u64_le(st.effect_id) or { return map_codec_err(err) }
		w.write_length_prefixed(st.input) or { return map_codec_err(err) }
		w.write_u32_le(st.attempt) or { return map_codec_err(err) }
		w.write_u8(u8(st.status)) or { return map_codec_err(err) }
		w.write_i32(i32(st.error_code)) or { return map_codec_err(err) }
		mut step_flags := u8(0)
		if st.has_rng_state {
			step_flags |= wfs_step_flag_has_rng
		}
		if st.unbudgeted_retry {
			step_flags |= wfs_step_flag_unbudgeted_retry
		}
		w.write_u8(step_flags) or { return map_codec_err(err) }
		w.write_u64_le(st.rng_state) or { return map_codec_err(err) }
		w.write_u64_le(st.next_retry_at_ns) or { return map_codec_err(err) }
		w.write_length_prefixed(st.result_payload) or { return map_codec_err(err) }
	}

	w.write_u32_le(u32(r.timers.len)) or { return map_codec_err(err) }
	for i in 0 .. r.timers.len {
		tm := &r.timers[i]
		write_wf_str(mut w, tm.timer_id) or { return map_codec_err(err) }
		w.write_u64_le(tm.timer_seq) or { return map_codec_err(err) }
		w.write_u64_le(tm.delay_ns) or { return map_codec_err(err) }
		w.write_u64_le(tm.fire_at_ns) or { return map_codec_err(err) }
		w.write_u8(u8(tm.status)) or { return map_codec_err(err) }
	}

	w.write_u32_le(u32(r.compensations.len)) or { return map_codec_err(err) }
	for i in 0 .. r.compensations.len {
		cp := &r.compensations[i]
		w.write_u64_le(cp.comp_seq) or { return map_codec_err(err) }
		write_wf_str(mut w, cp.idempotency_key) or { return map_codec_err(err) }
		w.write_u8(u8(cp.idempotency)) or { return map_codec_err(err) }
		write_wf_str(mut w, cp.target) or { return map_codec_err(err) }
		w.write_length_prefixed(cp.payload) or { return map_codec_err(err) }
		w.write_u8(u8(cp.status)) or { return map_codec_err(err) }
		w.write_u32_le(cp.attempts) or { return map_codec_err(err) }
		w.write_i32(i32(cp.error_code)) or { return map_codec_err(err) }
	}

	return w.written_len()
}

struct Wfs1Header {
	magic_ok bool
	version  u16
}

fn read_wfs1_header(mut r codec.Reader) !Wfs1Header {
	m0 := r.read_u8()!
	m1 := r.read_u8()!
	m2 := r.read_u8()!
	m3 := r.read_u8()!
	ver := r.read_u16_le()!
	return Wfs1Header{
		magic_ok: m0 == workflow_snapshot_magic[0] && m1 == workflow_snapshot_magic[1]
			&& m2 == workflow_snapshot_magic[2] && m3 == workflow_snapshot_magic[3]
		version:  ver
	}
}

fn decode_wfs1_step_body(mut r codec.Reader, cfg RunConfig, snap_ver u16, mut se StepEntry) ! {
	se.step_name = read_wf_str_owned(mut r, cfg.max_id_bytes) or { return map_codec_err(err) }
	se.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
		return map_codec_err(err)
	}
	idem_raw := r.read_u8() or { return map_codec_err(err) }
	se.idempotency = decode_step_idempotency(idem_raw)!
	se.effect_id = r.read_u64_le() or { return map_codec_err(err) }
	se.input = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or { return map_codec_err(err) }
	se.attempt = r.read_u32_le() or { return map_codec_err(err) }
	rs_raw := r.read_u8() or { return map_codec_err(err) }
	se.status = decode_receipt_status(rs_raw)!
	se.error_code = int(r.read_i32() or { return map_codec_err(err) })
	if snap_ver >= workflow_snapshot_version_v2 {
		step_flags_raw := r.read_u8() or { return map_codec_err(err) }
		if (step_flags_raw & ~wfs_step_flag_valid_mask) != 0 {
			return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 step flags')
		}
		se.has_rng_state = (step_flags_raw & wfs_step_flag_has_rng) != 0
		se.unbudgeted_retry = ((step_flags_raw & wfs_step_flag_unbudgeted_retry) != 0)
			|| (se.status == .failed_retryable && !se.has_rng_state)
		se.rng_state = r.read_u64_le() or { return map_codec_err(err) }
	} else {
		se.rng_state = r.read_u64_le() or { return map_codec_err(err) }
		se.has_rng_state = (se.status == .failed_retryable && se.idempotency != .non_idempotent)
		se.unbudgeted_retry = (se.status == .failed_retryable && se.idempotency == .non_idempotent)
	}
	se.next_retry_at_ns = r.read_u64_le() or { return map_codec_err(err) }
	se.result_payload = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
		return map_codec_err(err)
	}
	if se.step_name == '' || se.idempotency_key == '' || se.attempt == 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 step entry')
	}
	if se.idempotency == .non_idempotent {
		if se.attempt > 1 {
			return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 non_idempotent step attempt')
		}
		if snap_ver >= workflow_snapshot_version_v2 && se.has_rng_state {
			// Tolerate 0.2.0 snapshots migrated from v1 where a reconciled non_idempotent
			// .failed_retryable step carried has_rng_state = true on attempt 1.
			if se.status == .failed_retryable {
				se.has_rng_state = false
				se.unbudgeted_retry = true
			} else {
				return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 non_idempotent step rng flag')
			}
		}
	}
	se.key_hash = wf_hash_str(se.idempotency_key)
}

fn decode_wfs1_step(mut r codec.Reader, cfg RunConfig, snap_ver u16) !StepEntry {
	mut se := StepEntry{}
	decode_wfs1_step_body(mut r, cfg, snap_ver, mut se) or {
		se.destroy()
		return err
	}
	return se
}

fn decode_wfs1_timer_body(mut r codec.Reader, cfg RunConfig, mut te TimerEntry) ! {
	te.timer_id = read_wf_str_owned(mut r, cfg.max_id_bytes) or { return map_codec_err(err) }
	te.timer_seq = r.read_u64_le() or { return map_codec_err(err) }
	te.delay_ns = r.read_u64_le() or { return map_codec_err(err) }
	te.fire_at_ns = r.read_u64_le() or { return map_codec_err(err) }
	ts_raw := r.read_u8() or { return map_codec_err(err) }
	te.status = decode_timer_status(ts_raw)!
	if te.timer_id == '' || te.timer_seq == 0 || te.fire_at_ns < te.delay_ns {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 timer entry')
	}
	te.id_hash = wf_hash_str(te.timer_id)
}

fn decode_wfs1_timer(mut r codec.Reader, cfg RunConfig) !TimerEntry {
	mut te := TimerEntry{}
	decode_wfs1_timer_body(mut r, cfg, mut te) or {
		te.destroy()
		return err
	}
	return te
}

fn decode_wfs1_comp_body(mut r codec.Reader, cfg RunConfig, mut ce CompEntry) ! {
	ce.comp_seq = r.read_u64_le() or { return map_codec_err(err) }
	ce.idempotency_key = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
		return map_codec_err(err)
	}
	idem_raw := r.read_u8() or { return map_codec_err(err) }
	ce.idempotency = decode_step_idempotency(idem_raw)!
	ce.target = read_wf_str_owned(mut r, cfg.max_id_bytes) or { return map_codec_err(err) }
	ce.payload = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
		return map_codec_err(err)
	}
	cs_raw := r.read_u8() or { return map_codec_err(err) }
	ce.status = decode_comp_status(cs_raw)!
	ce.attempts = r.read_u32_le() or { return map_codec_err(err) }
	ce.error_code = int(r.read_i32() or { return map_codec_err(err) })
	if ce.comp_seq == 0 || ce.idempotency_key == '' || ce.target == ''
		|| (ce.status != .registered && ce.attempts == 0) {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 comp entry')
	}
	ce.key_hash = wf_hash_str(ce.idempotency_key)
}

fn decode_wfs1_comp(mut r codec.Reader, cfg RunConfig) !CompEntry {
	mut ce := CompEntry{}
	decode_wfs1_comp_body(mut r, cfg, mut ce) or {
		ce.destroy()
		return err
	}
	return ce
}

fn decode_wfs1_steps(mut r codec.Reader, cfg RunConfig, snap_ver u16, mut snap WfSnapshot, step_count int) ! {
	if step_count == 0 {
		return
	}
	step_cap := wf_next_index_cap(step_count, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 step index capacity overflow')
	}
	mut buckets := []int{len: step_cap, cap: step_cap, init: -1}
	defer {
		unsafe {
			if buckets.cap > 0 {
				buckets.free()
			}
		}
	}
	for _ in 0 .. step_count {
		se := decode_wfs1_step(mut r, cfg, snap_ver)!
		if wf_find_step_in_buckets(buckets, snap.steps, se.idempotency_key, se.key_hash) >= 0 {
			mut bad := se
			bad.destroy()
			return errors.new_literal(err_corrupt_history, .corrupt, 'duplicate step key in WFS1')
		}
		last_idx := snap.steps.len
		snap.steps << se
		wf_insert_bucket(mut buckets, se.key_hash, last_idx)
	}
}

fn decode_wfs1_timers(mut r codec.Reader, cfg RunConfig, mut snap WfSnapshot, timer_count int) !u64 {
	if timer_count == 0 {
		return 0
	}
	t_cap := wf_next_index_cap(timer_count, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 timer index capacity overflow')
	}
	mut id_buckets := []int{len: t_cap, cap: t_cap, init: -1}
	defer {
		unsafe {
			if id_buckets.cap > 0 {
				id_buckets.free()
			}
		}
	}
	mut max_timer_seq := u64(0)
	for _ in 0 .. timer_count {
		te := decode_wfs1_timer(mut r, cfg)!
		expected_seq := u64(snap.timers.len) + 1
		if te.timer_seq != expected_seq
			|| (te.status == .fired && te.fire_at_ns > snap.last_observed_now_ns)
			|| wf_find_timer_in_buckets(id_buckets, snap.timers, te.timer_id, te.id_hash) >= 0 {
			mut bad := te
			bad.destroy()
			return errors.new_literal(err_corrupt_history, .corrupt, 'invalid or duplicate timer in WFS1')
		}
		max_timer_seq = te.timer_seq
		last_idx := snap.timers.len
		snap.timers << te
		wf_insert_bucket(mut id_buckets, te.id_hash, last_idx)
	}
	return max_timer_seq
}

fn decode_wfs1_comps(mut r codec.Reader, cfg RunConfig, mut snap WfSnapshot, comp_count int) !u64 {
	if comp_count == 0 {
		return 0
	}
	c_cap := wf_next_index_cap(comp_count, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 comp index capacity overflow')
	}
	mut key_buckets := []int{len: c_cap, cap: c_cap, init: -1}
	defer {
		unsafe {
			if key_buckets.cap > 0 {
				key_buckets.free()
			}
		}
	}
	mut max_comp_seq := u64(0)
	for _ in 0 .. comp_count {
		ce := decode_wfs1_comp(mut r, cfg)!
		expected_seq := u64(snap.compensations.len) + 1
		if ce.comp_seq != expected_seq
			|| wf_find_comp_in_buckets(key_buckets, snap.compensations, ce.idempotency_key, ce.key_hash) >= 0 {
			mut bad := ce
			bad.destroy()
			return errors.new_literal(err_corrupt_history, .corrupt, 'invalid or duplicate comp in WFS1')
		}
		max_comp_seq = ce.comp_seq
		last_idx := snap.compensations.len
		snap.compensations << ce
		wf_insert_bucket(mut key_buckets, ce.key_hash, last_idx)
	}
	return max_comp_seq
}

fn decode_wfs1_body(mut r codec.Reader, cfg RunConfig, snap_ver u16, mut snap WfSnapshot) ! {
	snap.run_id = read_wf_str_owned(mut r, cfg.max_id_bytes) or { return map_codec_err(err) }
	snap.workflow_name = read_wf_str_owned(mut r, cfg.max_id_bytes) or {
		return map_codec_err(err)
	}
	snap.schema_version = r.read_u32_le() or { return map_codec_err(err) }
	snap.clock_domain_id = r.read_u64_le() or { return map_codec_err(err) }
	snap.clock_epoch = r.read_u64_le() or { return map_codec_err(err) }
	snap.last_observed_now_ns = r.read_u64_le() or { return map_codec_err(err) }
	st_raw := r.read_u8() or { return map_codec_err(err) }
	snap.status = decode_run_status(st_raw)!
	if snap_ver >= workflow_snapshot_version_v2 {
		flags_raw := r.read_u8() or { return map_codec_err(err) }
		if (flags_raw & ~wfs_flag_valid_mask) != 0 {
			return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 run flags')
		}
		snap.had_comp_started = (flags_raw & wfs_flag_had_comp_started) != 0
		snap.had_run_failed = (flags_raw & wfs_flag_had_run_failed) != 0
	} else {
		snap.had_comp_started = (snap.status == .compensating)
		snap.had_run_failed = (snap.status == .failed)
	}
	snap.next_timer_seq = r.read_u64_le() or { return map_codec_err(err) }
	snap.next_comp_seq = r.read_u64_le() or { return map_codec_err(err) }
	snap.run_error_code = r.read_i32() or { return map_codec_err(err) }
	snap.output = read_wf_payload_owned(mut r, cfg.max_payload_bytes) or {
		return map_codec_err(err)
	}
	if snap.run_id == '' || snap.workflow_name == '' || snap.schema_version == 0
		|| snap.clock_epoch == 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 header fields')
	}

	step_count := r.read_u32_le() or { return map_codec_err(err) }
	min_step_b := if snap_ver >= workflow_snapshot_version_v2 {
		min_wfs1_step_v2_bytes
	} else {
		min_wfs1_step_v1_bytes
	}
	if u64(step_count) > u64(cfg.max_steps) || u64(step_count) > u64(r.remaining()) / min_step_b {
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 step count exceeds limit or remaining bytes')
	}
	snap.steps = []StepEntry{cap: int(step_count)}
	decode_wfs1_steps(mut r, cfg, snap_ver, mut snap, int(step_count))!

	timer_count := r.read_u32_le() or { return map_codec_err(err) }
	if u64(timer_count) > u64(cfg.max_timers)
		|| u64(timer_count) > u64(r.remaining()) / min_wfs1_timer_bytes {
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 timer count exceeds limit or remaining bytes')
	}
	snap.timers = []TimerEntry{cap: int(timer_count)}
	max_timer_seq := decode_wfs1_timers(mut r, cfg, mut snap, int(timer_count))!
	if snap.next_timer_seq != max_timer_seq + 1 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid next_timer_seq in WFS1')
	}

	comp_count := r.read_u32_le() or { return map_codec_err(err) }
	if u64(comp_count) > u64(cfg.max_compensations)
		|| u64(comp_count) > u64(r.remaining()) / min_wfs1_comp_bytes {
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 comp count exceeds limit or remaining bytes')
	}
	snap.compensations = []CompEntry{cap: int(comp_count)}
	max_comp_seq := decode_wfs1_comps(mut r, cfg, mut snap, int(comp_count))!
	if snap.next_comp_seq != max_comp_seq + 1 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid next_comp_seq in WFS1')
	}

	if r.remaining() != 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'trailing bytes in WFS1 snapshot')
	}
	// Normalize v1 snapshots and 0.2.0 snapshots migrated from v1 where compensation execution
	// evidence exists in compensations[] without the v2 had_comp_started flag set.
	mut has_started_comp := false
	for i in 0 .. snap.compensations.len {
		if snap.compensations[i].attempts > 0 || snap.compensations[i].status != .registered {
			has_started_comp = true
			break
		}
	}
	if !snap.had_comp_started && has_started_comp && snap.status !in [.running, .completed] {
		snap.had_comp_started = true
	}
	if snap.had_comp_started && !has_started_comp {
		return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 snapshot asserts had_comp_started without started compensation')
	}
	// Verify LIFO compensation partition: suffix [k+1..len) must be .completed,
	// at most one pivot k may be unfinished/active, and prefix [0..k) must be untouched (.registered, attempts == 0).
	mut saw_unfinished_comp := false
	for i := snap.compensations.len - 1; i >= 0; i-- {
		cp := &snap.compensations[i]
		if !saw_unfinished_comp {
			if cp.status != .completed {
				saw_unfinished_comp = true
			}
		} else {
			if cp.attempts > 0 || cp.status != .registered {
				return errors.new_literal(err_corrupt_history, .corrupt, 'WFS1 compensations violate LIFO execution order')
			}
		}
	}
	if snap.status != .completed && snap.output.len > 0 {
		return errors.new_literal(err_corrupt_history, .corrupt, 'non-completed WFS1 snapshot carries completion output')
	}
	if snap.status == .running {
		if snap.had_run_failed || snap.had_comp_started {
			return errors.new_literal(err_corrupt_history, .corrupt, 'running WFS1 snapshot has failure or compensation history')
		}
		for i in 0 .. snap.compensations.len {
			if snap.compensations[i].attempts > 0 || snap.compensations[i].status != .registered {
				return errors.new_literal(err_corrupt_history, .corrupt, 'running WFS1 snapshot has executed compensation')
			}
		}
	} else if snap.status == .completed {
		if snap.had_run_failed || snap.had_comp_started {
			return errors.new_literal(err_corrupt_history, .corrupt, 'completed WFS1 snapshot has failure or compensation history')
		}
		for i in 0 .. snap.steps.len {
			if snap.steps[i].status in [.pending, .uncertain] {
				return errors.new_literal(err_corrupt_history, .corrupt, 'completed WFS1 snapshot has incomplete step')
			}
		}
		for i in 0 .. snap.compensations.len {
			if snap.compensations[i].attempts > 0 || snap.compensations[i].status != .registered {
				return errors.new_literal(err_corrupt_history, .corrupt, 'completed WFS1 snapshot has executed compensation')
			}
		}
	} else if snap.status == .failed {
		if !snap.had_run_failed {
			return errors.new_literal(err_corrupt_history, .corrupt, 'failed WFS1 snapshot missing had_run_failed flag')
		}
	} else if snap.status == .compensating {
		if !snap.had_comp_started {
			return errors.new_literal(err_corrupt_history, .corrupt, 'compensating WFS1 snapshot missing had_comp_started flag')
		}
	} else if snap.status == .awaiting_reconciliation {
		mut has_unresolved := false
		for i in 0 .. snap.steps.len {
			if snap.steps[i].status in [.pending, .uncertain] {
				has_unresolved = true
				break
			}
		}
		if !has_unresolved {
			for i in 0 .. snap.compensations.len {
				if snap.compensations[i].status in [.in_flight, .uncertain] {
					has_unresolved = true
					break
				}
			}
		}
		if !has_unresolved {
			return errors.new_literal(err_corrupt_history, .corrupt, 'awaiting_reconciliation WFS1 snapshot has no unresolved item')
		}
	} else if snap.status == .compensated {
		for i in 0 .. snap.compensations.len {
			if snap.compensations[i].status != .completed {
				return errors.new_literal(err_corrupt_history, .corrupt, 'compensated WFS1 snapshot has uncompleted compensation')
			}
		}
	}
}

fn decode_wfs1(raw []u8, cfg RunConfig) !WfSnapshot {
	lim := workflow_codec_limits(cfg)!
	mut r := codec.new_reader(raw, .little, lim) or { return map_codec_err(err) }
	hdr := read_wfs1_header(mut r) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_history, .corrupt, 'truncated WFS1 header')
	}
	if !hdr.magic_ok
		|| (hdr.version != workflow_format_version && hdr.version != workflow_snapshot_version_v2) {
		return errors.new_literal(err_corrupt_history, .corrupt, 'invalid WFS1 header')
	}
	mut snap := WfSnapshot{}
	decode_wfs1_body(mut r, cfg, hdr.version, mut snap) or {
		snap.destroy()
		return err
	}
	return snap
}
