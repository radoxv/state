// Opt-in post-commit checkpoint maintenance policies (fixed-interval and
// adaptive replay-cost / Young-Daly), exact WFS1 size accounting, and O(1)
// append-only key indexes for workflow.Run.
module workflow

import base.errors
import memory
import storage.journal

// CheckpointPolicy governs automatic post-commit checkpoint maintenance on workflow.Run.
// Zero value .unset fails closed in CheckpointConfig.validate().
// RunConfig defaults CheckpointConfig.policy to .manual for zero drift on existing callers.
pub enum CheckpointPolicy {
	unset
	manual
	fixed_interval
	adaptive_cost
}

// CheckpointStatus classifies the explicit outcome of checkpoint maintenance,
// strictly separated from committed step durability.
pub enum CheckpointStatus {
	unset
	not_needed
	checkpointed
	checkpointed_and_compacted
	failed
	compact_failed
}

// CheckpointConfig configures automatic post-commit checkpoint maintenance.
// Existing callers omitting RunConfig.checkpoint inherit policy = .manual (zero drift).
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

// validate verifies that all CheckpointConfig policy fields are explicitly set
// and mutually consistent, failing closed on .unset or invalid knobs.
pub fn (c CheckpointConfig) validate() ! {
	match c.policy {
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'checkpoint policy must not be unset')
		}
		.manual {
			if c.compact_after_checkpoint || c.interval_records != 0 || c.cost_ratio_bps != 0
				|| c.record_overhead_bytes != 0 || c.min_records_between != 0
				|| c.mtbf_cost_bytes != 0 || c.max_records_between != 0
				|| c.max_replay_bytes_between != 0 {
				return errors.new_literal(err_invalid_config, .invalid_input, 'manual checkpoint policy forbids automatic policy parameters')
			}
		}
		.fixed_interval {
			if c.interval_records == 0 || c.cost_ratio_bps != 0 || c.record_overhead_bytes != 0
				|| c.min_records_between != 0 || c.mtbf_cost_bytes != 0
				|| c.max_records_between != 0 || c.max_replay_bytes_between != 0 {
				return errors.new_literal(err_invalid_config, .invalid_input, 'invalid fixed_interval checkpoint config')
			}
		}
		.adaptive_cost {
			if c.interval_records != 0 || c.cost_ratio_bps == 0 || c.record_overhead_bytes == 0
				|| c.min_records_between == 0 {
				return errors.new_literal(err_invalid_config, .invalid_input, 'invalid adaptive_cost checkpoint config')
			}
			if c.max_records_between > 0 && c.max_records_between < c.min_records_between {
				return errors.new_literal(err_invalid_config, .invalid_input, 'max_records_between must be >= min_records_between')
			}
		}
	}
}

// CheckpointOutcome reports the explicit result of an automatic post-commit or
// on-demand maybe_checkpoint() maintenance check. Pure value struct (0 heap).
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

// CheckpointStats exposes cumulative checkpoint maintenance counters and current
// uncheckpointed replay debt on a workflow.Run. Pure value struct (0 heap).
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

const bps_scale = u64(10_000)
const wf_index_min_cap = 8
const wf_fnv1a_offset_64 = u64(14695981039346656037)
const wf_fnv1a_prime_64 = u64(1099511628211)
const wf_splitmix64_mul1 = u64(0xbf58476d1ce4e5b9)
const wf_splitmix64_mul2 = u64(0x94d049bb133111eb)

fn sat_add_u64(a u64, b u64) u64 {
	return memory.checked_add_u64(a, b) or {
		errors.destroy_error(err)
		return max_u64
	}
}

fn sat_mul_u64(a u64, b u64) u64 {
	return memory.checked_mul_u64(a, b) or {
		errors.destroy_error(err)
		return max_u64
	}
}

struct WideU128 {
	hi u64
	lo u64
}

fn mul_u64_wide(a u64, b u64) WideU128 {
	a_lo := a & u64(0xffffffff)
	a_hi := a >> 32
	b_lo := b & u64(0xffffffff)
	b_hi := b >> 32
	p0 := a_lo * b_lo
	p1 := a_lo * b_hi
	p2 := a_hi * b_lo
	p3 := a_hi * b_hi
	mid_a := (p0 >> 32) + (p1 & u64(0xffffffff))
	mid := mid_a + (p2 & u64(0xffffffff))
	lo := (p0 & u64(0xffffffff)) | (mid << 32)
	hi_a := p3 + (p1 >> 32)
	hi_b := hi_a + (p2 >> 32)
	hi := hi_b + (mid >> 32)
	return WideU128{
		hi: hi
		lo: lo
	}
}

fn wide_le(a WideU128, b WideU128) bool {
	if a.hi != b.hi {
		return a.hi < b.hi
	}
	return a.lo <= b.lo
}

// isqrt_two_prod_u64 computes floor(sqrt(2 * a * b)) without 64-bit overflow or floats.
// Saturates at max_u64 when 2 * a * b >= 2^128.
fn isqrt_two_prod_u64(a u64, b u64) u64 {
	if a == 0 || b == 0 {
		return 0
	}
	prod := mul_u64_wide(a, b)
	if (prod.hi & (u64(1) << 63)) != 0 {
		return max_u64
	}
	target := WideU128{
		hi: (prod.hi << 1) | (prod.lo >> 63)
		lo: prod.lo << 1
	}
	mut lo := u64(1)
	mut hi := max_u64
	for lo < hi {
		diff := hi - lo
		half := (diff >> 1) + (diff & u64(1))
		mid := lo + half
		sq := mul_u64_wide(mid, mid)
		if wide_le(sq, target) {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

// mul_div_ceil_bps computes ceil(val * bps / 10_000) without 64-bit intermediate overflow.
// Saturates at max_u64 when the true result exceeds max_u64.
fn mul_div_ceil_bps(val u64, bps u64) u64 {
	if val == 0 || bps == 0 {
		return 0
	}
	q := val / bps_scale
	r := val % bps_scale
	hi_part := sat_mul_u64(q, bps)
	if hi_part == max_u64 {
		return max_u64
	}
	// Compute ceil(r * bps / bps_scale) safely via WideU128 or quotient decomposition.
	bq := bps / bps_scale
	br := bps % bps_scale
	mid_a := sat_mul_u64(r, bq)
	// r < 10_000 and br < 10_000, so r * br < 100_000_000 (cannot overflow u64).
	rem_prod := r * br
	rem_ceil := if rem_prod == 0 { u64(0) } else { (rem_prod - 1) / bps_scale + 1 }
	return sat_add_u64(sat_add_u64(hi_part, mid_a), rem_ceil)
}

fn uvarint_encoded_len(v u64) u64 {
	mut x := v
	mut n := u64(1)
	for x >= u64(0x80) {
		x >>= 7
		n++
	}
	return n
}

fn wf_str_encoded_len(s string) u64 {
	return sat_add_u64(uvarint_encoded_len(u64(s.len)), u64(s.len))
}

fn wf_bytes_encoded_len(b []u8) u64 {
	return sat_add_u64(uvarint_encoded_len(u64(b.len)), u64(b.len))
}

fn wfs1_step_entry_len(st &StepEntry) u64 {
	// step_name + idempotency_key + idempotency(1) + effect_id(8) + input +
	// attempt(4) + status(1) + error_code(4) + has_rng_state(1) + rng_state(8) +
	// next_retry_at_ns(8) + result_payload
	fixed := u64(1 + 8 + 4 + 1 + 4 + 1 + 8 + 8)
	a := sat_add_u64(wf_str_encoded_len(st.step_name), wf_str_encoded_len(st.idempotency_key))
	b := sat_add_u64(wf_bytes_encoded_len(st.input), wf_bytes_encoded_len(st.result_payload))
	return sat_add_u64(fixed, sat_add_u64(a, b))
}

fn wfs1_timer_entry_len(tm &TimerEntry) u64 {
	// timer_id + timer_seq(8) + delay_ns(8) + fire_at_ns(8) + status(1)
	return sat_add_u64(u64(8 + 8 + 8 + 1), wf_str_encoded_len(tm.timer_id))
}

fn wfs1_comp_entry_len(cp &CompEntry) u64 {
	// comp_seq(8) + idempotency_key + idempotency(1) + target + payload +
	// status(1) + attempts(4) + error_code(4)
	fixed := u64(8 + 1 + 1 + 4 + 4)
	a := sat_add_u64(wf_str_encoded_len(cp.idempotency_key), wf_str_encoded_len(cp.target))
	return sat_add_u64(fixed, sat_add_u64(a, wf_bytes_encoded_len(cp.payload)))
}

fn wfs1_header_len(run_id string, wf_name string, output []u8) u64 {
	// magic(4) + ver(2) + run_id + wf_name + schema(4) + dom(8) + epoch(8) +
	// last_obs(8) + status(1) + run_flags(1) + next_timer(8) + next_comp(8) +
	// run_err(4) + output + step_count(4) + timer_count(4) + comp_count(4)
	fixed := u64(4 + 2 + 4 + 8 + 8 + 8 + 1 + 1 + 8 + 8 + 4 + 4 + 4 + 4)
	a := sat_add_u64(wf_str_encoded_len(run_id), wf_str_encoded_len(wf_name))
	return sat_add_u64(fixed, sat_add_u64(a, wf_bytes_encoded_len(output)))
}

fn wfj1_max_record_bytes(cfg RunConfig) u64 {
	id_pair := sat_mul_u64(u64(cfg.max_id_bytes), 2)
	with_payload := sat_add_u64(id_pair, u64(cfg.max_payload_bytes))
	upper := sat_add_u64(with_payload, 128)
	if upper < cfg.journal.max_record_bytes {
		return upper
	}
	return cfg.journal.max_record_bytes
}

// Append-only open-addressing hash index (FNV-1a + SplitMix64 avalanche) for
// O(1) key lookup in Run and O(N) duplicate detection in decode_wfs1_body.
// Keys remain owned by the parallel entry slice; WfKeyIndex owns only buckets.
struct WfKeyIndex {
mut:
	buckets []int
}

fn wf_hash_str(s string) u64 {
	mut h := wf_fnv1a_offset_64
	for i in 0 .. s.len {
		h ^= u64(s[i])
		h *= wf_fnv1a_prime_64
	}
	h ^= h >> 30
	h *= wf_splitmix64_mul1
	h ^= h >> 27
	h *= wf_splitmix64_mul2
	h ^= h >> 31
	return h
}

fn wf_hash_u64(x u64) u64 {
	mut h := x ^ wf_fnv1a_offset_64
	h ^= h >> 30
	h *= wf_splitmix64_mul1
	h ^= h >> 27
	h *= wf_splitmix64_mul2
	h ^= h >> 31
	return h
}

fn wf_index_max_load(cap int) u64 {
	if cap <= 0 {
		return 0
	}
	c := u64(cap)
	return (c / 10) * 7 + ((c % 10) * 7) / 10
}

fn wf_index_needs_grow(next_len int, cur_cap int) bool {
	if cur_cap <= 0 || next_len < 0 {
		return true
	}
	return u64(next_len) > wf_index_max_load(cur_cap)
}

fn wf_next_index_cap(next_len int, cur_cap int) !int {
	if next_len < 0 {
		return errors.new_literal(err_overflow, .invalid_input, 'invalid workflow index length')
	}
	mut new_cap := if cur_cap < wf_index_min_cap { wf_index_min_cap } else { cur_cap }
	for wf_index_needs_grow(next_len, new_cap) {
		if new_cap > max_int / 2 {
			return errors.new_literal(err_overflow, .invalid_input, 'workflow index capacity overflow')
		}
		cand := new_cap * 2
		if !memory.check_array_metadata_cap(cand, u64(sizeof(int))) {
			return errors.new_literal(err_overflow, .invalid_input, 'workflow index capacity exceeds representable array size')
		}
		new_cap = cand
	}
	if !memory.check_array_metadata_cap(new_cap, u64(sizeof(int))) {
		return errors.new_literal(err_overflow, .invalid_input, 'workflow index capacity exceeds representable array size')
	}
	return new_cap
}

fn wf_insert_bucket(mut buckets []int, h u64, idx int) {
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		if buckets[slot] < 0 {
			buckets[slot] = idx
			return
		}
		slot = int((u64(slot) + 1) & mask)
	}
}

fn (mut ix WfKeyIndex) destroy() {
	unsafe {
		if ix.buckets.cap > 0 {
			ix.buckets.free()
		}
	}
	ix = WfKeyIndex{}
}

fn (mut ix WfKeyIndex) ensure_step_cap(steps []StepEntry, next_len int) ! {
	if !wf_index_needs_grow(next_len, ix.buckets.len) {
		return
	}
	new_cap := wf_next_index_cap(next_len, ix.buckets.len)!
	mut nb := []int{len: new_cap, cap: new_cap, init: -1}
	for i in 0 .. steps.len {
		wf_insert_bucket(mut nb, steps[i].key_hash, i)
	}
	unsafe {
		if ix.buckets.cap > 0 {
			ix.buckets.free()
		}
	}
	ix.buckets = nb
}

fn wf_find_step_in_buckets(buckets []int, steps []StepEntry, key string, h u64) int {
	if buckets.len == 0 {
		return -1
	}
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		e_idx := buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if steps[e_idx].key_hash == h && steps[e_idx].idempotency_key == key {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn (ix &WfKeyIndex) find_step(steps []StepEntry, key string, h u64) int {
	return wf_find_step_in_buckets(ix.buckets, steps, key, h)
}

fn (mut ix WfKeyIndex) ensure_timer_cap(timers []TimerEntry, next_len int) ! {
	if !wf_index_needs_grow(next_len, ix.buckets.len) {
		return
	}
	new_cap := wf_next_index_cap(next_len, ix.buckets.len)!
	mut nb := []int{len: new_cap, cap: new_cap, init: -1}
	for i in 0 .. timers.len {
		wf_insert_bucket(mut nb, timers[i].id_hash, i)
	}
	unsafe {
		if ix.buckets.cap > 0 {
			ix.buckets.free()
		}
	}
	ix.buckets = nb
}

fn wf_find_timer_in_buckets(buckets []int, timers []TimerEntry, timer_id string, h u64) int {
	if buckets.len == 0 {
		return -1
	}
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		e_idx := buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if timers[e_idx].id_hash == h && timers[e_idx].timer_id == timer_id {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn (ix &WfKeyIndex) find_timer(timers []TimerEntry, timer_id string, h u64) int {
	return wf_find_timer_in_buckets(ix.buckets, timers, timer_id, h)
}

fn (mut ix WfKeyIndex) ensure_comp_cap(comps []CompEntry, next_len int) ! {
	if !wf_index_needs_grow(next_len, ix.buckets.len) {
		return
	}
	new_cap := wf_next_index_cap(next_len, ix.buckets.len)!
	mut nb := []int{len: new_cap, cap: new_cap, init: -1}
	for i in 0 .. comps.len {
		wf_insert_bucket(mut nb, comps[i].key_hash, i)
	}
	unsafe {
		if ix.buckets.cap > 0 {
			ix.buckets.free()
		}
	}
	ix.buckets = nb
}

fn wf_find_comp_in_buckets(buckets []int, comps []CompEntry, key string, h u64) int {
	if buckets.len == 0 {
		return -1
	}
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		e_idx := buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if comps[e_idx].key_hash == h && comps[e_idx].idempotency_key == key {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn (ix &WfKeyIndex) find_comp(comps []CompEntry, key string, h u64) int {
	return wf_find_comp_in_buckets(ix.buckets, comps, key, h)
}

fn wf_find_timer_seq_in_buckets(buckets []int, timers []TimerEntry, seq u64, h u64) int {
	if buckets.len == 0 {
		return -1
	}
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		e_idx := buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if timers[e_idx].timer_seq == seq {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn wf_find_comp_seq_in_buckets(buckets []int, comps []CompEntry, seq u64, h u64) int {
	if buckets.len == 0 {
		return -1
	}
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		e_idx := buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if comps[e_idx].comp_seq == seq {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn (r &Run) wfs1_encoded_size() u64 {
	hdr := wfs1_header_len(r.run_id_str, r.workflow_name_str, r.output_bytes)
	body := sat_add_u64(sat_add_u64(r.wfs1_steps_bytes, r.wfs1_timers_bytes), r.wfs1_comps_bytes)
	return sat_add_u64(hdr, body)
}

fn (mut r Run) recompute_wfs1_body_sizes() {
	mut sb := u64(0)
	for i in 0 .. r.steps.len {
		sb = sat_add_u64(sb, wfs1_step_entry_len(&r.steps[i]))
	}
	mut tb := u64(0)
	for i in 0 .. r.timers.len {
		tb = sat_add_u64(tb, wfs1_timer_entry_len(&r.timers[i]))
	}
	mut cb := u64(0)
	for i in 0 .. r.compensations.len {
		cb = sat_add_u64(cb, wfs1_comp_entry_len(&r.compensations[i]))
	}
	r.wfs1_steps_bytes = sb
	r.wfs1_timers_bytes = tb
	r.wfs1_comps_bytes = cb
}

fn (mut r Run) update_step_payload_size(old_payload []u8, new_payload []u8) {
	old_len := wf_bytes_encoded_len(old_payload)
	new_len := wf_bytes_encoded_len(new_payload)
	if new_len >= old_len {
		r.wfs1_steps_bytes = sat_add_u64(r.wfs1_steps_bytes, new_len - old_len)
	} else {
		diff := old_len - new_len
		r.wfs1_steps_bytes = if r.wfs1_steps_bytes >= diff {
			r.wfs1_steps_bytes - diff
		} else {
			u64(0)
		}
	}
}

fn snapshot_write_cost_for_payload(snap_payload_bytes u64, compact bool) u64 {
	// storage.journal.snapshot writes JRNL overhead (36B) + JSNP overhead (36B) + WFS1 payload.
	snap_frame := sat_add_u64(sat_mul_u64(u64(journal.record_overhead_bytes), 2), snap_payload_bytes)
	if !compact {
		return snap_frame
	}
	// storage.journal.compact_before rewrites JRHD (40B) + JSNP overhead (36B) + WFS1 payload.
	compact_frame := sat_add_u64(u64(journal.journal_file_header_bytes +
		journal.record_overhead_bytes), snap_payload_bytes)
	return sat_add_u64(snap_frame, compact_frame)
}

fn (r &Run) current_replay_cost() u64 {
	if r.checkpoint_cfg.policy != .adaptive_cost {
		return r.replay_bytes_since_checkpoint
	}
	rec_cost := sat_mul_u64(r.records_since_checkpoint, r.checkpoint_cfg.record_overhead_bytes)
	return sat_add_u64(r.replay_bytes_since_checkpoint, rec_cost)
}

fn (r &Run) adaptive_threshold_for_snap_cost(snap_cost u64) u64 {
	cfg := r.checkpoint_cfg
	if cfg.policy != .adaptive_cost {
		return 0
	}
	base := if cfg.mtbf_cost_bytes > 0 {
		isqrt_two_prod_u64(snap_cost, cfg.mtbf_cost_bytes)
	} else {
		snap_cost
	}
	th := mul_div_ceil_bps(base, cfg.cost_ratio_bps)
	return if th == 0 { u64(1) } else { th }
}

fn (r &Run) effective_adaptive_snap_cost() u64 {
	cur_snap_cost := snapshot_write_cost_for_payload(r.wfs1_encoded_size(), r.checkpoint_cfg.compact_after_checkpoint)
	if r.interval_ref_snap_cost == 0 {
		return cur_snap_cost
	}
	return if cur_snap_cost < r.interval_ref_snap_cost {
		cur_snap_cost
	} else {
		r.interval_ref_snap_cost
	}
}

fn (r &Run) current_checkpoint_threshold() u64 {
	match r.checkpoint_cfg.policy {
		.manual, .unset {
			return 0
		}
		.fixed_interval {
			return r.checkpoint_cfg.interval_records
		}
		.adaptive_cost {
			return r.adaptive_threshold_for_snap_cost(r.effective_adaptive_snap_cost())
		}
	}
}

// checkpoint_internal persists a WFS1 snapshot and updates Run's checkpoint
// counters atomically ONLY upon success. Returns (snap_seq, wfs1_bytes, elapsed_ns).
fn (mut r Run) checkpoint_internal() !(u64, u64, u64) {
	exact_sz := r.wfs1_encoded_size()
	if exact_sz > r.journal_cfg.max_record_bytes || exact_sz > u64(max_int) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'workflow snapshot exceeds max_record_bytes')
	}
	measure_clock := r.checkpoint_cfg.policy != .manual
	t0 := if measure_clock { r.clock.now_ns() } else { u64(0) }
	mut buf := []u8{len: int(exact_sz), cap: int(exact_sz)}
	defer {
		unsafe {
			if buf.cap > 0 {
				buf.free()
			}
		}
	}
	n := encode_wfs1_into(mut buf, r.as_config(), r)!
	mut snap := r.j.snapshot(buf[..n]) or { return map_journal_err(err) }
	snap_seq := snap.at_seq()
	snap.destroy()
	t1 := if measure_clock { r.clock.now_ns() } else { u64(0) }
	elapsed_ns := if measure_clock && t1 >= t0 { t1 - t0 } else { u64(0) }
	snap_bytes := u64(n)
	frame_bytes := sat_add_u64(sat_mul_u64(u64(journal.record_overhead_bytes), 2), snap_bytes)

	r.last_checkpoint_seq = snap_seq
	r.records_since_checkpoint = 0
	r.replay_bytes_since_checkpoint = 0
	r.checkpoints_completed = sat_add_u64(r.checkpoints_completed, 1)
	r.total_snapshot_bytes_written = sat_add_u64(r.total_snapshot_bytes_written, frame_bytes)
	r.last_snapshot_bytes = snap_bytes
	r.last_snapshot_duration_ns = elapsed_ns
	r.interval_ref_snap_cost = snapshot_write_cost_for_payload(snap_bytes, r.checkpoint_cfg.compact_after_checkpoint)
	return snap_seq, snap_bytes, elapsed_ns
}

// compact_internal compacts records prior to last_checkpoint_seq + 1.
// Returns (reclaimed_bytes, rewritten_bytes).
fn (mut r Run) compact_internal() !(u64, u64) {
	if r.last_checkpoint_seq == 0 {
		return errors.new_literal(err_invalid_state, .conflict, 'cannot compact workflow without checkpoint')
	}
	floor_seq := memory.checked_add_u64(r.last_checkpoint_seq, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'compact sequence overflow')
	}
	reclaimed := r.j.compact_before(floor_seq) or { return map_journal_err(err) }
	rewritten := r.j.size_bytes()
	r.compactions_completed = sat_add_u64(r.compactions_completed, 1)
	r.total_compaction_bytes_written = sat_add_u64(r.total_compaction_bytes_written, rewritten)
	return reclaimed, rewritten
}

fn (mut r Run) evaluate_and_run_checkpoint() CheckpointOutcome {
	cfg := r.checkpoint_cfg
	if cfg.policy == .manual || cfg.policy == .unset {
		out := CheckpointOutcome{
			status: .not_needed
		}
		r.last_ckpt_outcome = out
		return out
	}

	records_before := r.records_since_checkpoint
	replay_before := r.current_replay_cost()

	mut triggered := false
	mut threshold := u64(0)
	match cfg.policy {
		.fixed_interval {
			threshold = cfg.interval_records
			triggered = records_before >= cfg.interval_records
		}
		.adaptive_cost {
			if records_before == 0 {
				threshold = r.current_checkpoint_threshold()
				out := CheckpointOutcome{
					status:             .not_needed
					replay_cost_before: replay_before
					threshold_cost:     threshold
					records_before:     records_before
				}
				r.last_ckpt_outcome = out
				return out
			}
			// Hard byte ceiling and compaction headroom guard override min_records_between
			// so uncheckpointed journal growth never starves compaction or violates byte caps.
			if cfg.max_replay_bytes_between > 0
				&& r.replay_bytes_since_checkpoint >= cfg.max_replay_bytes_between {
				threshold = r.current_checkpoint_threshold()
				triggered = true
			} else if cfg.compact_after_checkpoint {
				snap_frame := sat_add_u64(sat_mul_u64(u64(journal.record_overhead_bytes),
					2), r.wfs1_encoded_size())
				with_snap := sat_add_u64(r.j.size_bytes(), snap_frame)
				rec_headroom := sat_add_u64(u64(journal.record_overhead_bytes), wfj1_max_record_bytes(r.as_config()))
				if with_snap <= r.journal_cfg.max_total_bytes
					&& sat_add_u64(with_snap, rec_headroom) > r.journal_cfg.max_total_bytes {
					threshold = r.current_checkpoint_threshold()
					triggered = true
				}
			}
			if !triggered {
				if records_before < cfg.min_records_between {
					threshold = r.current_checkpoint_threshold()
					out := CheckpointOutcome{
						status:             .not_needed
						replay_cost_before: replay_before
						threshold_cost:     threshold
						records_before:     records_before
					}
					r.last_ckpt_outcome = out
					return out
				}
				// Anchor interval_ref_snap_cost once on the first eligible check of an
				// uncheckpointed interval so the threshold is constant within the interval
				// and guaranteed to terminate for any cost_ratio_bps / payload growth rate.
				if r.interval_ref_snap_cost == 0 {
					r.interval_ref_snap_cost = snapshot_write_cost_for_payload(r.wfs1_encoded_size(),
						cfg.compact_after_checkpoint)
				}
				threshold = r.adaptive_threshold_for_snap_cost(r.effective_adaptive_snap_cost())
				if cfg.max_records_between > 0 && records_before >= cfg.max_records_between {
					triggered = true
				} else if replay_before >= threshold {
					triggered = true
				}
			}
		}
		else {}
	}

	if !triggered {
		out := CheckpointOutcome{
			status:             .not_needed
			replay_cost_before: replay_before
			threshold_cost:     threshold
			records_before:     records_before
		}
		r.last_ckpt_outcome = out
		return out
	}

	t_all_0 := r.clock.now_ns()
	snap_seq, snap_bytes, snap_ns := r.checkpoint_internal() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		r.checkpoints_failed = sat_add_u64(r.checkpoints_failed, 1)
		out := CheckpointOutcome{
			status:             .failed
			replay_cost_before: replay_before
			threshold_cost:     threshold
			records_before:     records_before
			error_code:         code
		}
		r.last_ckpt_outcome = out
		return out
	}

	if !cfg.compact_after_checkpoint {
		out := CheckpointOutcome{
			status:             .checkpointed
			checkpoint_seq:     snap_seq
			snapshot_bytes:     snap_bytes
			replay_cost_before: replay_before
			threshold_cost:     threshold
			records_before:     records_before
			duration_ns:        snap_ns
		}
		r.last_ckpt_outcome = out
		return out
	}

	reclaimed, _ := r.compact_internal() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		r.compactions_failed = sat_add_u64(r.compactions_failed, 1)
		t_all_1 := r.clock.now_ns()
		dur := if t_all_1 >= t_all_0 { t_all_1 - t_all_0 } else { snap_ns }
		out := CheckpointOutcome{
			status:             .compact_failed
			checkpoint_seq:     snap_seq
			snapshot_bytes:     snap_bytes
			replay_cost_before: replay_before
			threshold_cost:     threshold
			records_before:     records_before
			duration_ns:        dur
			error_code:         code
		}
		r.last_ckpt_outcome = out
		return out
	}

	t_all_1 := r.clock.now_ns()
	dur := if t_all_1 >= t_all_0 { t_all_1 - t_all_0 } else { snap_ns }
	out := CheckpointOutcome{
		status:             .checkpointed_and_compacted
		checkpoint_seq:     snap_seq
		snapshot_bytes:     snap_bytes
		compacted_bytes:    reclaimed
		replay_cost_before: replay_before
		threshold_cost:     threshold
		records_before:     records_before
		duration_ns:        dur
	}
	r.last_ckpt_outcome = out
	return out
}

// maybe_checkpoint evaluates the configured CheckpointPolicy on demand and executes
// checkpoint (and optional compaction) when due. Returns Err ONLY for uninitialized
// or closed runs; snapshot/compaction storage or limit errors are reported explicitly
// in CheckpointOutcome without altering committed workflow state.
pub fn (mut r Run) maybe_checkpoint() !CheckpointOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	return r.evaluate_and_run_checkpoint()
}

// last_checkpoint_outcome returns the most recent post-commit or on-demand
// CheckpointOutcome observed on r.
pub fn (r &Run) last_checkpoint_outcome() CheckpointOutcome {
	if !r.initialized {
		return CheckpointOutcome{}
	}
	return r.last_ckpt_outcome
}

// checkpoint_stats returns cumulative checkpoint telemetry and uncheckpointed replay
// debt counters for r.
pub fn (r &Run) checkpoint_stats() CheckpointStats {
	if !r.initialized {
		return CheckpointStats{}
	}
	return CheckpointStats{
		policy:                         r.checkpoint_cfg.policy
		last_checkpoint_seq:            r.last_checkpoint_seq
		records_since_checkpoint:       r.records_since_checkpoint
		replay_bytes_since_checkpoint:  r.replay_bytes_since_checkpoint
		current_replay_cost:            r.current_replay_cost()
		estimated_snapshot_bytes:       r.wfs1_encoded_size()
		current_threshold_cost:         r.current_checkpoint_threshold()
		checkpoints_completed:          r.checkpoints_completed
		checkpoints_failed:             r.checkpoints_failed
		compactions_completed:          r.compactions_completed
		compactions_failed:             r.compactions_failed
		total_event_bytes_written:      r.total_event_bytes_written
		total_snapshot_bytes_written:   r.total_snapshot_bytes_written
		total_compaction_bytes_written: r.total_compaction_bytes_written
		last_snapshot_bytes:            r.last_snapshot_bytes
		last_snapshot_duration_ns:      r.last_snapshot_duration_ns
	}
}
