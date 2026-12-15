module main

import base.errors
import state

struct LawState {
	val i64
	tag u64
}

struct LawCmd {
	delta     i64
	emit_n    int
	fail_code int
}

fn law_invariant(s &LawState, _ voidptr) ! {
	if s.val < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative law state')
	}
}

fn fmt_law_fx_key(seq u64, i int) string {
	return 'law-fx-${seq}-${i}'
}

fn fmt_pure_id(i int) string {
	return 'pure-${i}'
}

fn fmt_seq_id(i int) string {
	return 'seq-${i}'
}

fn fmt_seed_step_id(seed_i int, step_idx int) string {
	return 's-${seed_i}-${step_idx}'
}

fn law_reducer(cur &LawState, ev &state.Event[LawCmd], mut fx state.EffectCollector, _ voidptr) !LawState {
	for i in 0 .. ev.payload.emit_n {
		mut k := fmt_law_fx_key(ev.meta.seq, i)
		mut b := []u8{len: 1, cap: 1}
		b[0] = u8(ev.meta.seq & 0xff)
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          'sink'
			idempotency_key: k
			payload:         b
		}) or {
			unsafe {
				b.free()
				k.free()
			}
			return err
		}
		unsafe {
			b.free()
			k.free()
		}
	}
	if ev.payload.fail_code != 0 {
		return errors.new_literal(ev.payload.fail_code, .conflict, 'law reducer rejected')
	}
	return LawState{
		val: cur.val + ev.payload.delta
		tag: cur.tag ^ ev.meta.seq
	}
}

struct LcgRng {
mut:
	s u64
}

fn (mut r LcgRng) next_u64() u64 {
	r.s = r.s * 6364136223846793005 + 1442695040888963407
	return r.s
}

fn (mut r LcgRng) next_int(bound int) int {
	if bound <= 0 {
		return 0
	}
	return int((r.next_u64() >> 16) % u64(bound))
}

// Independent flat reference oracle (never shares Machine's dedup or transition logic).
struct RefModel {
	schema_ver   u32
	contiguous   bool
	ignore_dup   bool
	evict_oldest bool
	max_dedup    int
	max_effects  int
mut:
	val       i64
	tag       u64
	rev       u64
	last_seq  u64
	applied   u64
	ignored   u64
	emitted   u64
	evictions u64
	seen_ids  []string
	seen_seqs []u64
}

fn new_ref_model(init LawState, cfg state.MachineConfig) RefModel {
	return RefModel{
		schema_ver:   cfg.schema_version
		contiguous:   cfg.sequence_policy == .strict_contiguous
		ignore_dup:   cfg.duplicate_policy == .ignore_idempotent
		evict_oldest: cfg.dedup_capacity_policy == .evict_oldest
		max_dedup:    cfg.max_dedup_ids
		max_effects:  cfg.max_effects_per_transition
		val:          init.val
		tag:          init.tag
		seen_ids:     []string{cap: cfg.max_dedup_ids}
		seen_seqs:    []u64{cap: cfg.max_dedup_ids}
	}
}

fn (mut rm RefModel) destroy() {
	unsafe {
		if rm.seen_ids.cap > 0 {
			rm.seen_ids.free()
		}
		if rm.seen_seqs.cap > 0 {
			rm.seen_seqs.free()
		}
	}
	rm.seen_ids = []string{}
	rm.seen_seqs = []u64{}
}

// Returns expected error code (0 on success).
fn (mut rm RefModel) step(ev state.Event[LawCmd]) int {
	if ev.meta.seq == 0 || ev.meta.schema_version == 0 || ev.meta.event_id == ''
		|| ev.meta.event_id.len > 64 {
		return state.err_invalid_event
	}
	if ev.meta.schema_version != rm.schema_ver {
		return state.err_schema_mismatch
	}
	mut found := -1
	for i in 0 .. rm.seen_ids.len {
		if rm.seen_ids[i] == ev.meta.event_id {
			found = i
			break
		}
	}
	if found >= 0 {
		if rm.seen_seqs[found] != ev.meta.seq {
			return state.err_duplicate_event
		}
		if !rm.ignore_dup {
			return state.err_duplicate_event
		}
		rm.ignored++
		return 0
	}
	if rm.contiguous {
		if rm.last_seq == max_u64 || ev.meta.seq != rm.last_seq + 1 {
			return state.err_sequence_gap
		}
	} else {
		if ev.meta.seq <= rm.last_seq {
			return state.err_sequence_gap
		}
	}
	if rm.rev == max_u64 {
		return state.err_overflow
	}
	if rm.seen_ids.len >= rm.max_dedup && !rm.evict_oldest {
		return state.err_limit_exceeded
	}
	if ev.payload.emit_n > rm.max_effects {
		return state.err_limit_exceeded
	}
	if ev.payload.fail_code != 0 {
		return ev.payload.fail_code
	}
	next_val := rm.val + ev.payload.delta
	if next_val < 0 {
		return state.err_invariant_violated
	}
	if rm.seen_ids.len >= rm.max_dedup {
		unsafe {
			if rm.seen_ids[0].len > 0 {
				rm.seen_ids[0].free()
			}
		}
		for i := 0; i + 1 < rm.seen_ids.len; i++ {
			rm.seen_ids[i] = rm.seen_ids[i + 1]
			rm.seen_seqs[i] = rm.seen_seqs[i + 1]
		}
		rm.seen_ids[rm.seen_ids.len - 1] = ev.meta.event_id.clone()
		rm.seen_seqs[rm.seen_seqs.len - 1] = ev.meta.seq
		rm.evictions++
	} else {
		rm.seen_ids << ev.meta.event_id.clone()
		rm.seen_seqs << ev.meta.seq
	}
	rm.val = next_val
	rm.tag = rm.tag ^ ev.meta.seq
	rm.rev++
	rm.last_seq = ev.meta.seq
	rm.applied++
	rm.emitted += u64(ev.payload.emit_n)
	return 0
}

fn test_law_pure_transition_determinism_and_non_aliasing() ! {
	cfg := state.TransitionConfig{
		schema_version:             1
		invariant_policy:           .required
		max_effects_per_transition: 4
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	mut rng := LcgRng{
		s: 0x123456789abcdef0
	}
	for step_i in 0 .. 40 {
		init := LawState{
			val: i64(100 + step_i)
			tag: u64(step_i)
		}
		mut eid := fmt_pure_id(step_i)
		ev := state.Event[LawCmd]{
			meta:    state.EventMeta{
				seq:            u64(step_i + 1)
				schema_version: 1
				event_id:       eid
			}
			payload: LawCmd{
				delta:  i64(rng.next_int(25)) - 5
				emit_n: rng.next_int(4)
			}
		}
		mut t1 := state.transition[LawState, LawCmd](init, state.new_revision(u64(step_i)),
			ev, cfg, law_reducer, law_invariant, unsafe { nil })!
		mut t2 := state.transition[LawState, LawCmd](init, state.new_revision(u64(step_i)),
			ev, cfg, law_reducer, law_invariant, unsafe { nil })!
		assert init.val == i64(100 + step_i)
		assert t1.state.val == t2.state.val
		assert t1.state.tag == t2.state.tag
		assert t1.next_revision.value() == t2.next_revision.value()
		assert t1.effect_count() == t2.effect_count()
		for k in 0 .. t1.effect_count() {
			v1 := t1.effect_at(k)!
			v2 := t2.effect_at(k)!
			assert v1.effect_id == v2.effect_id
			assert v1.idempotency_key == v2.idempotency_key
		}
		t1.destroy()
		t2.destroy()
		unsafe {
			eid.free()
		}
	}
}

fn check_snapshot_split(init LawState, cfg state.MachineConfig, evs []state.Event[LawCmd], total state.ReplayResult[LawState], k int) ! {
	n := evs.len
	mut m := state.new_machine[LawState, LawCmd](init, cfg, law_reducer, law_invariant,
		unsafe { nil })!
	defer {
		m.destroy()
	}
	mut pre_applied := u64(0)
	for i in 0 .. k {
		mut tr := m.step(evs[i])!
		if tr.applied {
			pre_applied++
		}
		tr.destroy()
	}
	mut snap_k := m.snapshot()!
	defer {
		snap_k.destroy()
	}
	extra_dup := if k > 0 { 1 } else { 0 }
	mut suffix := []state.Event[LawCmd]{cap: (n - k) + extra_dup}
	defer {
		unsafe {
			suffix.free()
		}
	}
	if k > 0 {
		suffix << evs[k - 1]
	}
	for i in k .. n {
		suffix << evs[i]
	}
	suf_res := state.replay[LawState, LawCmd](&snap_k, suffix, cfg, law_reducer, law_invariant,
		unsafe { nil })!
	assert suf_res.state.val == total.state.val
	assert suf_res.state.tag == total.state.tag
	assert suf_res.revision.value() == total.revision.value()
	assert suf_res.last_seq == total.last_seq
	assert pre_applied + suf_res.applied_events == total.applied_events
	assert suf_res.ignored_events == u64(extra_dup)

	for i in k .. n {
		mut tr2 := m.step(evs[i])!
		tr2.destroy()
	}
	m.restore(&snap_k)!
	rw_res := m.replay(suffix)!
	assert rw_res.state.val == total.state.val
	assert rw_res.revision.value() == total.revision.value()
	assert rw_res.ignored_events == u64(extra_dup)
}

fn check_snapshot_replay_for_mode(seq_mode state.SequencePolicy) ! {
	cfg := state.MachineConfig{
		schema_version:             1
		sequence_policy:            seq_mode
		duplicate_policy:           .ignore_idempotent
		dedup_capacity_policy:      .evict_oldest
		invariant_policy:           .required
		max_dedup_ids:              8
		max_effects_per_transition: 3
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	init := LawState{
		val: 50
		tag: 0
	}
	n := 6
	mut evs := []state.Event[LawCmd]{cap: n}
	defer {
		for i in 0 .. evs.len {
			unsafe {
				evs[i].meta.event_id.free()
			}
		}
		unsafe {
			evs.free()
		}
	}
	for i in 0 .. n {
		seq_v := if seq_mode == .strict_contiguous { u64(i + 1) } else { u64((i + 1) * 3) }
		evs << state.Event[LawCmd]{
			meta:    state.EventMeta{
				seq:            seq_v
				schema_version: 1
				event_id:       fmt_seq_id(i)
			}
			payload: LawCmd{
				delta:  i64(i + 2)
				emit_n: i % 3
			}
		}
	}
	mut base_snap := state.new_snapshot[LawState](init, state.new_revision(0), 0, 1)!
	defer {
		base_snap.destroy()
	}
	total := state.replay[LawState, LawCmd](&base_snap, evs, cfg, law_reducer, law_invariant,
		unsafe { nil })!
	for k in 0 .. n + 1 {
		check_snapshot_split(init, cfg, evs, total, k)!
	}
}

fn test_law_snapshot_replay_equivalence_and_rewind() ! {
	check_snapshot_replay_for_mode(.strict_contiguous)!
	check_snapshot_replay_for_mode(.strict_monotonic)!
}

fn run_seeded_step(mut m state.Machine[LawState, LawCmd], mut rm RefModel, mut rng LcgRng, seed u64, seed_i int, step_idx int, cap_n int, cap_pol state.CapacityPolicy) ! {
	kind := rng.next_int(10)
	mut seq_v := rm.last_seq + 1
	mut schema_v := u32(1)
	mut delta_v := i64(rng.next_int(7) + 1)
	mut emit_v := rng.next_int(3)
	mut fail_v := 0
	mut ev_id := fmt_seed_step_id(seed_i, step_idx)
	defer {
		unsafe {
			ev_id.free()
		}
	}

	if kind == 1 {
		seq_v = rm.last_seq + 3
	} else if kind == 2 {
		schema_v = 2
	} else if kind == 3 && rm.seen_ids.len > 0 {
		pick := rng.next_int(rm.seen_ids.len)
		unsafe {
			ev_id.free()
		}
		ev_id = rm.seen_ids[pick].clone()
		seq_v = rm.seen_seqs[pick]
	} else if kind == 4 && rm.seen_ids.len > 0 {
		pick := rng.next_int(rm.seen_ids.len)
		unsafe {
			ev_id.free()
		}
		ev_id = rm.seen_ids[pick].clone()
		seq_v = rm.seen_seqs[pick] + 1
	} else if kind == 5 {
		emit_v = 2
		delta_v = -1000
	} else if kind == 6 {
		emit_v = 2
		fail_v = state.err_transition_rejected
	} else if kind == 7 {
		emit_v = 4
	}

	ev := state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            seq_v
			schema_version: schema_v
			event_id:       ev_id
		}
		payload: LawCmd{
			delta:     delta_v
			emit_n:    emit_v
			fail_code: fail_v
		}
	}
	exp_code := rm.step(ev)
	if mut tr := m.step(ev) {
		if exp_code != 0 {
			eprintln('failing seed=${seed} step=${step_idx} expected err=${exp_code} got ok')
			assert false
		}
		tr.destroy()
	} else {
		got_code := errors.code_of(err)
		errors.destroy_error(err)
		if got_code != exp_code {
			eprintln('failing seed=${seed} step=${step_idx} expected err=${exp_code} got=${got_code}')
			assert false
		}
	}

	st := m.stats()
	if st.revision != rm.rev || st.last_seq != rm.last_seq || st.applied_events != rm.applied
		|| st.ignored_events != rm.ignored || st.emitted_effects != rm.emitted
		|| st.dedup_entries != rm.seen_ids.len || st.dedup_evictions != rm.evictions {
		eprintln('failing seed=${seed} step=${step_idx} stats mismatch')
		assert false
	}
	assert st.dedup_entries <= cap_n
	cur := m.state()!
	assert cur.val == rm.val
	assert cur.tag == rm.tag

	if cap_pol == .reject_when_full && rm.seen_ids.len >= cap_n && rm.last_seq > 1 {
		floor := rm.last_seq
		got_pruned := m.prune_dedup_before(floor)!
		mut write_i := 0
		mut exp_pruned := 0
		for j in 0 .. rm.seen_ids.len {
			if rm.seen_seqs[j] < floor {
				unsafe {
					rm.seen_ids[j].free()
				}
				exp_pruned++
			} else {
				if write_i != j {
					rm.seen_ids[write_i] = rm.seen_ids[j]
					rm.seen_seqs[write_i] = rm.seen_seqs[j]
				}
				write_i++
			}
		}
		if exp_pruned > 0 {
			rm.seen_ids.trim(write_i)
			rm.seen_seqs.trim(write_i)
		}
		assert got_pruned == exp_pruned
	}
}

fn test_law_seeded_oracle_conservation_and_error_atomicity() ! {
	capacities := [1, 2, 4, 8]
	defer {
		unsafe {
			capacities.free()
		}
	}
	for cap_idx in 0 .. capacities.len {
		cap_n := capacities[cap_idx]
		for seed_i in 0 .. 16 {
			seed := u64(0x9e3779b97f4a7c15) ^ (u64(cap_idx) << 16) ^ u64(seed_i + 1)
			mut rng := LcgRng{
				s: seed
			}
			dup_pol := if seed_i % 2 == 0 {
				state.DuplicatePolicy.reject
			} else {
				state.DuplicatePolicy.ignore_idempotent
			}
			cap_pol := if (seed_i / 2) % 2 == 0 {
				state.CapacityPolicy.reject_when_full
			} else {
				state.CapacityPolicy.evict_oldest
			}
			seq_pol := if (seed_i / 4) % 2 == 0 {
				state.SequencePolicy.strict_contiguous
			} else {
				state.SequencePolicy.strict_monotonic
			}
			cfg := state.MachineConfig{
				schema_version:             1
				sequence_policy:            seq_pol
				duplicate_policy:           dup_pol
				dedup_capacity_policy:      cap_pol
				invariant_policy:           .required
				max_dedup_ids:              cap_n
				max_effects_per_transition: 3
				max_id_bytes:               64
				max_effect_payload_bytes:   32
			}
			init := LawState{
				val: 40
				tag: 1
			}
			mut m := state.new_machine[LawState, LawCmd](init, cfg, law_reducer, law_invariant,
				unsafe { nil })!
			defer {
				m.destroy()
			}
			mut rm := new_ref_model(init, cfg)
			defer {
				rm.destroy()
			}
			for step_idx in 0 .. 30 {
				run_seeded_step(mut m, mut rm, mut rng, seed, seed_i, step_idx, cap_n,
					cap_pol)!
			}
		}
	}
}

fn test_law_receipt_transition_matrix_and_eviction_safety() ! {
	mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       3
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
	}
	empty_p := []u8{}
	mut p1 := []u8{len: 1, cap: 1}
	p1[0] = 0x11
	defer {
		unsafe {
			p1.free()
		}
	}

	assert l.record(state.ReceiptSpec{
		idempotency_key: 'a'
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  p1
	})! == .recorded
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'b'
		effect_id:       2
		attempt:         1
		status:          .uncertain
		result_payload:  empty_p
	})! == .recorded
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'c'
		effect_id:       3
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	})! == .recorded

	// Evicts 'a' (oldest terminal), preserves 'b' (.uncertain) and 'c' (.pending).
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'd'
		effect_id:       4
		attempt:         1
		status:          .failed_retryable
		error_code:      429
		result_payload:  empty_p
	})! == .recorded
	assert l.evictions() == 1
	assert !l.contains('a')
	assert l.contains('b') && l.contains('c') && l.contains('d')

	// Now all 3 entries are non-terminal -> inserting 'e' fails 70008 atomically.
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'e'
		effect_id:       5
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_limit_exceeded
		errors.destroy_error(err)
	}
	assert l.len() == 3

	// Absent reconcile -> 70013; invalid target -> 70012; valid reconcile -> .succeeded.
	if _ := l.reconcile('missing', .succeeded, 1, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_not_found
		errors.destroy_error(err)
	}
	if _ := l.reconcile('b', .uncertain, 1, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	l.reconcile('b', .succeeded, 2, 0, p1)!
	assert (l.get('b') or {
		assert false
		return
	}).status == .succeeded

	// Explicit receipt transition matrix rejections (all 70012):
	mut p2 := []u8{len: 1, cap: 1}
	p2[0] = 0x22
	defer {
		unsafe {
			p2.free()
		}
	}
	// 1. Terminal divergence by attempt, error_code, effect_id, and payload on 'b' (.succeeded, effect_id=2, attempt=2, error_code=0, payload=p1).
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'b'
		effect_id:       2
		attempt:         3
		status:          .succeeded
		error_code:      0
		result_payload:  p1
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'b'
		effect_id:       2
		attempt:         2
		status:          .succeeded
		error_code:      1
		result_payload:  p1
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'b'
		effect_id:       99
		attempt:         2
		status:          .succeeded
		error_code:      0
		result_payload:  p1
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'b'
		effect_id:       2
		attempt:         2
		status:          .succeeded
		error_code:      0
		result_payload:  p2
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	// 2. pending -> pending (70012) and pending attempt mismatch (70012) on 'c' (.pending, attempt=1).
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'c'
		effect_id:       3
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'c'
		effect_id:       3
		attempt:         2
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	// 3. failed_retryable non-+1 attempt (70012) on 'd' (.failed_retryable, attempt=1).
	mut bad_atts := []u32{len: 2, cap: 2}
	bad_atts[0] = 1
	bad_atts[1] = 3
	defer {
		unsafe {
			bad_atts.free()
		}
	}
	for bad_att in bad_atts {
		if _ := l.record(state.ReceiptSpec{
			idempotency_key: 'd'
			effect_id:       4
			attempt:         bad_att
			status:          .succeeded
			result_payload:  empty_p
		}) {
			assert false
		} else {
			assert errors.code_of(err) == state.err_receipt_conflict
			errors.destroy_error(err)
		}
	}

	// 4. reconcile on non-uncertain (.pending='c', .succeeded='b', .failed_retryable='d', .failed_permanent='f') -> 70012.
	if _ := l.reconcile('c', .succeeded, 2, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.reconcile('b', .succeeded, 2, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.reconcile('d', .succeeded, 2, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	// Evict 'b' (.succeeded) by inserting 'f' (.failed_permanent), then check reconcile on .failed_permanent -> 70012,
	// and reconcile attempt regression on 'u' (.uncertain, attempt=2) -> 70012.
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'f'
		effect_id:       6
		attempt:         1
		status:          .failed_permanent
		error_code:      400
		result_payload:  empty_p
	})! == .recorded
	if _ := l.reconcile('f', .succeeded, 1, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
	// Evict 'f' with 'u' (.uncertain, attempt=2).
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'u'
		effect_id:       7
		attempt:         2
		status:          .uncertain
		result_payload:  empty_p
	})! == .recorded
	if _ := l.reconcile('u', .succeeded, 1, 0, empty_p) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}
}

fn test_law_state_atomicity_overflow_and_replay_dedup_order() ! {
	// 1. max_u64 revision overflow in Machine.step -> err_overflow (70011).
	cfg_ov := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .evict_oldest
		invariant_policy:           .required
		max_dedup_ids:              2
		max_effects_per_transition: 2
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	mut ov_snap := state.new_snapshot[LawState](LawState{ val: 10, tag: 1 }, state.new_revision(max_u64),
		max_u64, 1)!
	defer {
		ov_snap.destroy()
	}
	mut m_ov := state.new_machine[LawState, LawCmd](LawState{ val: 0, tag: 0 }, cfg_ov,
		law_reducer, law_invariant, unsafe { nil })!
	defer {
		m_ov.destroy()
	}
	m_ov.restore(&ov_snap)!
	if mut tr_ov := m_ov.step(state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ov-1'
		}
		payload: LawCmd{
			delta: 1
		}
	}) {
		tr_ov.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_overflow
		errors.destroy_error(err)
	}

	// 2. Failed Machine.replay preserves full MachineStats AND full ordered dedup window content.
	cfg_rep := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .ignore_idempotent
		dedup_capacity_policy:      .evict_oldest
		invariant_policy:           .required
		max_dedup_ids:              3
		max_effects_per_transition: 2
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	mut m := state.new_machine[LawState, LawCmd](LawState{ val: 10, tag: 0 }, cfg_rep,
		law_reducer, law_invariant, unsafe { nil })!
	defer {
		m.destroy()
	}
	for i in 1 .. 4 {
		mut eid := fmt_seq_id(i)
		mut tr := m.step(state.Event[LawCmd]{
			meta:    state.EventMeta{
				seq:            u64(i)
				schema_version: 1
				event_id:       eid
			}
			payload: LawCmd{
				delta:  5
				emit_n: 1
			}
		})!
		tr.destroy()
		unsafe {
			eid.free()
		}
	}
	before_stats := m.stats()
	mut bad_batch := []state.Event[LawCmd]{cap: 2}
	defer {
		unsafe {
			bad_batch.free()
		}
	}
	bad_batch << state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            4
			schema_version: 1
			event_id:       'rep-ok'
		}
		payload: LawCmd{
			delta:  5
			emit_n: 1
		}
	}
	bad_batch << state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            5
			schema_version: 1
			event_id:       'rep-fail'
		}
		payload: LawCmd{
			delta:  -999
			emit_n: 1
		}
	}
	if _ := m.replay(bad_batch) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invariant_violated
		errors.destroy_error(err)
	}
	after_stats := m.stats()
	assert after_stats == before_stats
	assert m.has_seen_event('seq-1')
	assert m.has_seen_event('seq-2')
	assert m.has_seen_event('seq-3')
	assert !m.has_seen_event('rep-ok')
	assert !m.has_seen_event('rep-fail')

	// Verify FIFO order of dedup window is preserved by evicting seq-1 first, then seq-2.
	mut tr4 := m.step(state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            4
			schema_version: 1
			event_id:       'seq-4'
		}
		payload: LawCmd{
			delta: 1
		}
	})!
	tr4.destroy()
	assert !m.has_seen_event('seq-1')
	assert m.has_seen_event('seq-2')
	assert m.has_seen_event('seq-3')
	assert m.has_seen_event('seq-4')

	mut tr5 := m.step(state.Event[LawCmd]{
		meta:    state.EventMeta{
			seq:            5
			schema_version: 1
			event_id:       'seq-5'
		}
		payload: LawCmd{
			delta: 1
		}
	})!
	tr5.destroy()
	assert !m.has_seen_event('seq-2')
	assert m.has_seen_event('seq-3')
	assert m.has_seen_event('seq-4')
	assert m.has_seen_event('seq-5')
}

struct RefReceiptEntry {
mut:
	key        string
	effect_id  u64
	attempt    u32
	status     state.ReceiptStatus
	error_code int
	payload    []u8
}

// Independent flat linear-scan oracle for ReceiptLedger (zero hashing, zero shared code).
struct RefReceiptOracle {
	max_entries       int
	max_id_bytes      int
	max_payload_bytes int
	evict_oldest      bool
mut:
	entries     []RefReceiptEntry
	evict_count u64
}

fn new_ref_receipt_oracle(cfg state.ReceiptLedgerConfig) RefReceiptOracle {
	return RefReceiptOracle{
		max_entries:       cfg.max_entries
		max_id_bytes:      cfg.max_id_bytes
		max_payload_bytes: cfg.max_payload_bytes
		evict_oldest:      cfg.capacity_policy == .evict_oldest
		entries:           []RefReceiptEntry{cap: cfg.max_entries}
	}
}

fn (mut o RefReceiptOracle) destroy() {
	for i in 0 .. o.entries.len {
		unsafe {
			if o.entries[i].key.len > 0 {
				o.entries[i].key.free()
			}
			if o.entries[i].payload.cap > 0 {
				o.entries[i].payload.free()
			}
		}
	}
	unsafe {
		if o.entries.cap > 0 {
			o.entries.free()
		}
	}
	o.entries = []RefReceiptEntry{}
}

fn ref_clone_bytes(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut dst := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		dst[i] = src[i]
	}
	return dst
}

fn ref_bytes_eq(a []u8, b []u8) bool {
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

fn (o &RefReceiptOracle) find(key string) int {
	for i in 0 .. o.entries.len {
		if o.entries[i].key == key {
			return i
		}
	}
	return -1
}

fn (mut o RefReceiptOracle) record(spec state.ReceiptSpec) (int, state.RecordOutcome) {
	if spec.idempotency_key == '' || spec.idempotency_key.len > o.max_id_bytes || spec.attempt == 0
		|| spec.status == .unset {
		return state.err_receipt_conflict, .unset
	}
	if spec.result_payload.len > o.max_payload_bytes {
		return state.err_limit_exceeded, .unset
	}
	idx := o.find(spec.idempotency_key)
	if idx >= 0 {
		if spec.effect_id != o.entries[idx].effect_id {
			return state.err_receipt_conflict, .unset
		}
		if o.entries[idx].status.is_terminal() {
			if spec.status == o.entries[idx].status && spec.attempt == o.entries[idx].attempt
				&& spec.error_code == o.entries[idx].error_code
				&& ref_bytes_eq(spec.result_payload, o.entries[idx].payload) {
				return 0, .idempotent_hit
			}
			return state.err_receipt_conflict, .unset
		}
		if o.entries[idx].status == .uncertain {
			return state.err_receipt_conflict, .unset
		}
		if o.entries[idx].status == .pending {
			if spec.status == .pending || spec.attempt != o.entries[idx].attempt {
				return state.err_receipt_conflict, .unset
			}
			np := ref_clone_bytes(spec.result_payload)
			unsafe {
				if o.entries[idx].payload.cap > 0 {
					o.entries[idx].payload.free()
				}
			}
			o.entries[idx].payload = np
			o.entries[idx].status = spec.status
			o.entries[idx].error_code = spec.error_code
			return 0, .recorded
		}
		if o.entries[idx].attempt == max_u32 {
			return state.err_overflow, .unset
		}
		if spec.attempt != o.entries[idx].attempt + 1 {
			return state.err_receipt_conflict, .unset
		}
		np := ref_clone_bytes(spec.result_payload)
		unsafe {
			if o.entries[idx].payload.cap > 0 {
				o.entries[idx].payload.free()
			}
		}
		o.entries[idx].payload = np
		o.entries[idx].attempt = spec.attempt
		o.entries[idx].status = spec.status
		o.entries[idx].error_code = spec.error_code
		return 0, .recorded
	}
	mut victim := -1
	if o.entries.len >= o.max_entries {
		if !o.evict_oldest {
			return state.err_limit_exceeded, .unset
		}
		for i in 0 .. o.entries.len {
			if o.entries[i].status.is_terminal() {
				victim = i
				break
			}
		}
		if victim < 0 {
			return state.err_limit_exceeded, .unset
		}
	}
	nk := spec.idempotency_key.clone()
	np := ref_clone_bytes(spec.result_payload)
	if victim >= 0 {
		unsafe {
			if o.entries[victim].key.len > 0 {
				o.entries[victim].key.free()
			}
			if o.entries[victim].payload.cap > 0 {
				o.entries[victim].payload.free()
			}
		}
		for j := victim; j + 1 < o.entries.len; j++ {
			o.entries[j] = o.entries[j + 1]
		}
		o.entries.trim(o.entries.len - 1)
		o.evict_count++
	}
	o.entries << RefReceiptEntry{
		key:        nk
		effect_id:  spec.effect_id
		attempt:    spec.attempt
		status:     spec.status
		error_code: spec.error_code
		payload:    np
	}
	return 0, .recorded
}

fn (mut o RefReceiptOracle) reconcile(key string, resolved state.ReceiptStatus, attempt u32, error_code int, payload []u8) int {
	if key == '' || key.len > o.max_id_bytes {
		return state.err_receipt_conflict
	}
	if payload.len > o.max_payload_bytes {
		return state.err_limit_exceeded
	}
	idx := o.find(key)
	if idx < 0 {
		return state.err_receipt_not_found
	}
	if o.entries[idx].status != .uncertain {
		return state.err_receipt_conflict
	}
	if resolved != .succeeded && resolved != .failed_permanent && resolved != .failed_retryable {
		return state.err_receipt_conflict
	}
	if attempt < o.entries[idx].attempt {
		return state.err_receipt_conflict
	}
	np := ref_clone_bytes(payload)
	unsafe {
		if o.entries[idx].payload.cap > 0 {
			o.entries[idx].payload.free()
		}
	}
	o.entries[idx].payload = np
	o.entries[idx].status = resolved
	o.entries[idx].attempt = attempt
	o.entries[idx].error_code = error_code
	return 0
}

fn pick_receipt_status(v int) state.ReceiptStatus {
	return match v {
		0 { .unset }
		1 { .pending }
		2 { .succeeded }
		3 { .failed_retryable }
		4 { .failed_permanent }
		else { .uncertain }
	}
}

fn fmt_rk_key(i int) string {
	return 'rk-${i}'
}

fn log_receipt_oracle_fail(msg string, k string, seed u64, step_i int) {
	eprintln('${msg} key=${k} seed=${seed} step=${step_i}')
}

fn assert_receipt_oracle_parity(l &state.ReceiptLedger, o &RefReceiptOracle, universe []string, seed u64, step_i int) {
	if l.len() != o.entries.len || l.evictions() != o.evict_count {
		eprintln('receipt oracle len/evict mismatch seed=${seed} step=${step_i}')
		assert false
	}
	for u in 0 .. universe.len {
		k := universe[u]
		ref_idx := o.find(k)
		got_contains := l.contains(k)
		if ref_idx < 0 {
			if got_contains {
				log_receipt_oracle_fail('receipt oracle unexpected', k, seed, step_i)
				assert false
			}
			if _ := l.get(k) {
				assert false
			}
		} else {
			if !got_contains {
				log_receipt_oracle_fail('receipt oracle missing', k, seed, step_i)
				assert false
			}
			v := l.get(k) or {
				assert false
				return
			}
			ref_e := &o.entries[ref_idx]
			if v.idempotency_key != ref_e.key || v.effect_id != ref_e.effect_id
				|| v.attempt != ref_e.attempt || v.status != ref_e.status
				|| v.error_code != ref_e.error_code
				|| !ref_bytes_eq(v.result_payload, ref_e.payload) {
				log_receipt_oracle_fail('receipt oracle view mismatch', k, seed, step_i)
				assert false
			}
		}
	}
}

fn run_receipt_oracle_step(mut l state.ReceiptLedger, mut o RefReceiptOracle, mut rng LcgRng, universe []string, seed u64, step_i int) ! {
	op := rng.next_int(12)
	k_idx := rng.next_int(universe.len)
	key := universe[k_idx]

	mut p_len := rng.next_int(5)
	if op == 11 {
		p_len = 20 // exceeds max_payload_bytes=16
	}
	mut p := []u8{len: p_len, cap: p_len}
	for b in 0 .. p_len {
		p[b] = u8((step_i + b * 17 + k_idx) & 0xff)
	}
	defer {
		unsafe {
			if p.cap > 0 {
				p.free()
			}
		}
	}

	if op <= 7 {
		// record() path: mix fresh inserts, valid transitions, idempotent hits, conflicts,
		// borrowed victim payload aliasing, and invalid specs (empty/oversized key,
		// oversized payload, attempt == 0, .unset status, and key-vs-payload precedence).
		mut rec_key := key
		ref_idx := o.find(key)
		mut eff_id := u64(k_idx + 1)
		mut att := u32(1)
		mut st := pick_receipt_status(rng.next_int(5) + 1)
		mut ec := rng.next_int(3) * 100
		mut use_victim_payload := false
		mut vic_key := ''

		if op == 7 {
			bad_mode := rng.next_int(5)
			if bad_mode == 0 {
				st = .unset
			} else if bad_mode == 1 {
				att = 0
			} else if bad_mode == 2 {
				rec_key = ''
			} else if bad_mode == 3 {
				// Exceeds max_id_bytes=32 AND oversized payload to verify precedence (70012 before 70008).
				rec_key = 'oversized-receipt-key-exceeding-32-bytes-limit'
				unsafe {
					if p.cap > 0 {
						p.free()
					}
				}
				p = []u8{len: 20, cap: 20, init: u8(0x55)}
			} else {
				// Valid key with oversized payload -> 70008.
				unsafe {
					if p.cap > 0 {
						p.free()
					}
				}
				p = []u8{len: 20, cap: 20, init: u8(0x66)}
			}
		} else if ref_idx >= 0 {
			cur := &o.entries[ref_idx]
			eff_id = if op == 6 { cur.effect_id + 999 } else { cur.effect_id }
			if cur.status.is_terminal() {
				if op <= 2 {
					// Exact idempotent hit.
					st = cur.status
					att = cur.attempt
					ec = cur.error_code
					unsafe {
						if p.cap > 0 {
							p.free()
						}
					}
					p = ref_clone_bytes(cur.payload)
				} else {
					// Divergent terminal overwrite attempt.
					st = cur.status
					att = cur.attempt + u32(op % 2)
					ec = cur.error_code + 1
				}
			} else if cur.status == .pending {
				att = if op == 5 { cur.attempt + 1 } else { cur.attempt }
				st = if op == 4 {
					state.ReceiptStatus.pending
				} else {
					pick_receipt_status(rng.next_int(4) + 2)
				}
			} else if cur.status == .failed_retryable {
				att = if op == 5 {
					cur.attempt
				} else if cur.attempt < max_u32 {
					cur.attempt + 1
				} else {
					max_u32
				}
				st = pick_receipt_status(rng.next_int(5) + 1)
			} else {
				// .uncertain: blind record must always fail 70012.
				att = cur.attempt
				st = .succeeded
			}
		} else {
			// Fresh key: sometimes give a brand-new effect_id after prior eviction,
			// and when evicting sometimes alias the first terminal entry's borrowed payload.
			eff_id = u64(step_i + 1000)
			if o.evict_oldest && o.entries.len >= o.max_entries && op == 0 {
				for j in 0 .. o.entries.len {
					if o.entries[j].status.is_terminal() {
						use_victim_payload = true
						vic_key = o.entries[j].key
						break
					}
				}
			}
		}

		mut payload_arg := p
		if use_victim_payload {
			if vv := l.get(vic_key) {
				payload_arg = vv.result_payload
			}
		}
		spec := state.ReceiptSpec{
			idempotency_key: rec_key
			effect_id:       eff_id
			attempt:         att
			status:          st
			error_code:      ec
			result_payload:  payload_arg
		}
		exp_code, exp_out := o.record(spec)
		if got_out := l.record(spec) {
			if exp_code != 0 || got_out != exp_out {
				eprintln('receipt record mismatch seed=${seed} step=${step_i} exp=${exp_code}/${exp_out} got=ok/${got_out}')
				assert false
			}
		} else {
			got_code := errors.code_of(err)
			errors.destroy_error(err)
			if got_code != exp_code {
				eprintln('receipt record err mismatch seed=${seed} step=${step_i} exp=${exp_code} got=${got_code}')
				assert false
			}
		}
	} else {
		// reconcile() path: valid, absent, empty/oversized key, non-uncertain, regressive attempt,
		// invalid target, oversized payload, and self-aliasing.
		mut recon_key := key
		if op == 11 && rng.next_int(3) == 0 {
			recon_key = if rng.next_int(2) == 0 {
				''
			} else {
				'oversized-receipt-key-exceeding-32-bytes-limit'
			}
		}
		ref_idx := o.find(recon_key)
		mut att := u32(1)
		mut target := pick_receipt_status(rng.next_int(6))
		mut use_self_payload := false
		if ref_idx >= 0 {
			cur := &o.entries[ref_idx]
			if cur.status == .uncertain && op <= 9 {
				att = if op == 8 { cur.attempt } else { cur.attempt + 1 }
				rpick := rng.next_int(3)
				target = if rpick == 0 {
					state.ReceiptStatus.succeeded
				} else if rpick == 1 {
					state.ReceiptStatus.failed_permanent
				} else {
					state.ReceiptStatus.failed_retryable
				}
				use_self_payload = (op == 9)
			} else {
				att = if cur.attempt > 1 { cur.attempt - 1 } else { u32(1) }
			}
		}
		mut payload_arg := p
		if use_self_payload {
			if vv := l.get(recon_key) {
				payload_arg = vv.result_payload
			}
		}
		ec := rng.next_int(3) * 50
		exp_code := o.reconcile(recon_key, target, att, ec, payload_arg)
		if _ := l.reconcile(recon_key, target, att, ec, payload_arg) {
			if exp_code != 0 {
				eprintln('receipt reconcile mismatch seed=${seed} step=${step_i} exp=${exp_code} got=ok')
				assert false
			}
		} else {
			got_code := errors.code_of(err)
			errors.destroy_error(err)
			if got_code != exp_code {
				eprintln('receipt reconcile err mismatch seed=${seed} step=${step_i} exp=${exp_code} got=${got_code}')
				assert false
			}
		}
	}
	assert_receipt_oracle_parity(&l, &o, universe, seed, step_i)
}

fn test_law_receipt_differential_linear_oracle_and_max_u32() ! {
	capacities := [1, 2, 3, 5, 8, 12, 24]
	defer {
		unsafe {
			capacities.free()
		}
	}
	mut universe := []string{cap: 36}
	for i in 0 .. 36 {
		universe << fmt_rk_key(i)
	}
	defer {
		unsafe {
			universe.free()
		}
	}

	for cap_idx in 0 .. capacities.len {
		cap_n := capacities[cap_idx]
		for seed_i in 0 .. 10 {
			seed := u64(0xa5a55a5a01234567) ^ (u64(cap_idx) << 16) ^ u64(seed_i + 1)
			mut rng := LcgRng{
				s: seed
			}
			cap_pol := if seed_i % 2 == 0 {
				state.CapacityPolicy.evict_oldest
			} else {
				state.CapacityPolicy.reject_when_full
			}
			cfg := state.ReceiptLedgerConfig{
				max_entries:       cap_n
				max_id_bytes:      32
				max_payload_bytes: 16
				capacity_policy:   cap_pol
			}
			mut l := state.new_receipt_ledger(cfg)!
			defer {
				l.destroy()
			}
			mut o := new_ref_receipt_oracle(cfg)
			defer {
				o.destroy()
			}
			for step_i in 0 .. 120 {
				run_receipt_oracle_step(mut l, mut o, mut rng, universe, seed, step_i)!
			}
		}
	}

	// Explicit max_u32 attempt overflow on .failed_retryable preserves entry and index atomically.
	mut lm := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       4
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .reject_when_full
	})!
	defer {
		lm.destroy()
	}
	empty_p := []u8{}
	assert lm.record(state.ReceiptSpec{
		idempotency_key: 'max-att'
		effect_id:       77
		attempt:         max_u32
		status:          .failed_retryable
		error_code:      503
		result_payload:  empty_p
	})! == .recorded
	if _ := lm.record(state.ReceiptSpec{
		idempotency_key: 'max-att'
		effect_id:       77
		attempt:         max_u32
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_overflow
		errors.destroy_error(err)
	}
	vm := lm.get('max-att') or {
		assert false
		return
	}
	assert vm.status == .failed_retryable && vm.attempt == max_u32 && vm.effect_id == 77
}
