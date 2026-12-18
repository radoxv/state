module main

import base.errors
import state

struct AccountState {
	balance i64
	tier    int
	active  bool
}

struct AccountCmd {
	delta     i64
	new_tier  int
	emit_n    int
	fail_code int
	bad_fx    int
}

fn account_invariant(s &AccountState, _ voidptr) ! {
	if s.balance < 0 || !s.active {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative balance or inactive')
	}
}

fn fmt_fx_key(seq u64, i int) string {
	return 'fx-${seq}-${i}'
}

fn fmt_fx_target(i int) string {
	return 'tgt-${i}'
}

fn fmt_dyn_ev(i int) string {
	return 'dyn-ev-${i}'
}

fn account_reducer(cur &AccountState, ev &state.Event[AccountCmd], mut fx state.EffectCollector, _ voidptr) !AccountState {
	if ev.payload.bad_fx == 1 {
		empty_p := []u8{}
		_ = fx.emit(state.EffectSpec{
			kind:            .unset
			target:          't'
			idempotency_key: 'k'
			payload:         empty_p
		})!
	} else if ev.payload.bad_fx == 2 {
		empty_p := []u8{}
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'k'
			payload:         empty_p
			delay_ns:        10
		})!
	} else if ev.payload.bad_fx == 3 {
		empty_p := []u8{}
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'dup-k'
			payload:         empty_p
		})!
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'dup-k'
			payload:         empty_p
		})!
	}
	for i in 0 .. ev.payload.emit_n {
		mut kbuf := fmt_fx_key(ev.meta.seq, i)
		mut tbuf := fmt_fx_target(i)
		mut p := []u8{len: 2, cap: 2}
		p[0] = u8(i + 1)
		p[1] = u8(ev.meta.seq)
		kind := if i % 2 == 0 { state.EffectKind.command } else { state.EffectKind.schedule_timer }
		delay := if kind == .schedule_timer { u64(1000) } else { u64(0) }
		_ = fx.emit(state.EffectSpec{
			kind:            kind
			target:          tbuf
			idempotency_key: kbuf
			payload:         p
			delay_ns:        delay
		}) or {
			unsafe {
				p.free()
				tbuf.free()
				kbuf.free()
			}
			return err
		}
		unsafe {
			p.free()
			tbuf.free()
			kbuf.free()
		}
	}
	if ev.payload.fail_code != 0 {
		return errors.new_literal(ev.payload.fail_code, .conflict, 'reducer rejected')
	}
	return AccountState{
		balance: cur.balance + ev.payload.delta
		tier:    if ev.payload.new_tier > 0 { ev.payload.new_tier } else { cur.tier }
		active:  cur.active
	}
}

fn default_machine_cfg() state.MachineConfig {
	return state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              4
		max_effects_per_transition: 3
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
}

fn test_pure_transition_effects_and_ownership() ! {
	cfg := state.TransitionConfig{
		schema_version:             1
		invariant_policy:           .required
		max_effects_per_transition: 3
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	init := AccountState{
		balance: 100
		tier:    1
		active:  true
	}
	ev := state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-1'
		}
		payload: AccountCmd{
			delta:  25
			emit_n: 2
		}
	}
	mut tr := state.transition[AccountState, AccountCmd](init, state.new_revision(0),
		ev, cfg, account_reducer, account_invariant, unsafe { nil })!
	defer {
		tr.destroy()
		tr.destroy() // idempotent double destroy
	}
	assert init.balance == 100
	assert tr.applied
	assert !tr.duplicate
	assert tr.prev_revision.value() == 0
	assert tr.next_revision.value() == 1
	assert tr.state.balance == 125
	assert tr.effect_count() == 2

	v0 := tr.effect_at(0)!
	assert v0.effect_id == 1
	assert v0.origin_revision == 1
	assert v0.kind == .command
	assert v0.target == 'tgt-0'
	assert v0.idempotency_key == 'fx-1-0'
	assert v0.delay_ns == 0
	assert v0.payload.len == 2

	v1 := tr.effect_at(1)!
	assert v1.effect_id == 2
	assert v1.kind == .schedule_timer
	assert v1.delay_ns == 1000

	if _ := tr.effect_at(-1) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invalid_effect
		errors.destroy_error(err)
	}
	if _ := tr.effect_at(2) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invalid_effect
		errors.destroy_error(err)
	}

	mut cloned_fx := tr.clone_effect_at(0)!
	assert cloned_fx.is_valid()
	assert cloned_fx.target() == 'tgt-0'
	mut cloned2 := cloned_fx.clone()
	cloned_fx.destroy()
	cloned_fx.destroy()
	assert cloned2.is_valid()
	assert cloned2.idempotency_key() == 'fx-1-0'
	cloned2.destroy()

	mut taken := tr.take_effects()
	assert tr.effect_count() == 0
	assert taken.len == 2
	for i in 0 .. taken.len {
		taken[i].destroy()
		taken[i].destroy()
	}
	unsafe {
		taken.free()
	}
}

fn test_transition_errors_and_overflow() ! {
	cfg := state.TransitionConfig{
		schema_version:             1
		invariant_policy:           .required
		max_effects_per_transition: 2
		max_id_bytes:               16
		max_effect_payload_bytes:   8
	}
	init := AccountState{
		balance: 10
		tier:    1
		active:  true
	}
	// Reducer error after emitting 1 effect must free staged effects cleanly.
	ev_err := state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-err'
		}
		payload: AccountCmd{
			emit_n:    1
			fail_code: state.err_transition_rejected
		}
	}
	if mut t := state.transition[AccountState, AccountCmd](init, state.new_revision(0),
		ev_err, cfg, account_reducer, account_invariant, unsafe { nil }) {
		t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_transition_rejected
		errors.destroy_error(err)
	}
	// Invariant violation after emitting 2 effects must free staged effects cleanly.
	ev_inv := state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-inv'
		}
		payload: AccountCmd{
			delta:  -50
			emit_n: 2
		}
	}
	if mut t := state.transition[AccountState, AccountCmd](init, state.new_revision(0),
		ev_inv, cfg, account_reducer, account_invariant, unsafe { nil }) {
		t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_invariant_violated
		errors.destroy_error(err)
	}
	// Revision overflow at max_u64.
	ev_ok := state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-ok'
		}
		payload: AccountCmd{
			delta: 1
		}
	}
	if mut t := state.transition[AccountState, AccountCmd](init, state.new_revision(max_u64),
		ev_ok, cfg, account_reducer, account_invariant, unsafe { nil }) {
		t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_overflow
		errors.destroy_error(err)
	}
}

fn test_effect_collector_validation_and_limits() ! {
	mut zcol := state.EffectCollector{}
	empty_p := []u8{}
	if _ := zcol.emit(state.EffectSpec{
		kind:            .command
		target:          't'
		idempotency_key: 'k'
		payload:         empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_uninitialized
		errors.destroy_error(err)
	}

	cfg := state.TransitionConfig{
		schema_version:             1
		invariant_policy:           .none
		max_effects_per_transition: 2
		max_id_bytes:               16
		max_effect_payload_bytes:   4
	}
	init := AccountState{
		balance: 10
		tier:    1
		active:  true
	}
	for bad_kind in [1, 2, 3] {
		ev := state.Event[AccountCmd]{
			meta:    state.EventMeta{
				seq:            1
				schema_version: 1
				event_id:       'ev-bad'
			}
			payload: AccountCmd{
				bad_fx: bad_kind
			}
		}
		if mut t := state.transition[AccountState, AccountCmd](init, state.new_revision(0),
			ev, cfg, account_reducer, unsafe { nil }, unsafe { nil }) {
			t.destroy()
			assert false
		} else {
			assert errors.code_of(err) == state.err_invalid_effect
			errors.destroy_error(err)
		}
	}
	// Exceed max_effects_per_transition (3 > 2).
	ev_lim := state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-lim'
		}
		payload: AccountCmd{
			emit_n: 3
		}
	}
	if mut t := state.transition[AccountState, AccountCmd](init, state.new_revision(0),
		ev_lim, cfg, account_reducer, unsafe { nil }, unsafe { nil }) {
		t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_limit_exceeded
		errors.destroy_error(err)
	}
}

fn test_machine_policies_prune_restore_and_replay() ! {
	// Zero-value Machine fails closed.
	mut zm := state.Machine[AccountState, AccountCmd]{}
	defer {
		zm.destroy()
	}
	if _ := zm.state() {
		assert false
	} else {
		assert errors.code_of(err) == state.err_uninitialized
		errors.destroy_error(err)
	}

	// Initial invariant breach fails new_machine.
	if mut bad_m := state.new_machine[AccountState, AccountCmd](AccountState{
		balance: -1
		active:  true
	}, default_machine_cfg(), account_reducer, account_invariant, unsafe { nil }) {
		bad_m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_invariant_violated
		errors.destroy_error(err)
	}

	// Evict-oldest + ignore_idempotent + strict_monotonic with dynamic heap IDs.
	cfg_evict := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_monotonic
		duplicate_policy:           .ignore_idempotent
		dedup_capacity_policy:      .evict_oldest
		invariant_policy:           .required
		max_dedup_ids:              2
		max_effects_per_transition: 2
		max_id_bytes:               64
		max_effect_payload_bytes:   32
	}
	mut m := state.new_machine[AccountState, AccountCmd](AccountState{
		balance: 10
		tier:    1
		active:  true
	}, cfg_evict, account_reducer, account_invariant, unsafe { nil })!
	defer {
		m.destroy()
		m.destroy()
	}

	for i in 1 .. 5 {
		mut id := fmt_dyn_ev(i)
		mut tr := m.step(state.Event[AccountCmd]{
			meta:    state.EventMeta{
				seq:            u64(i * 2)
				schema_version: 1
				event_id:       id
			}
			payload: AccountCmd{
				delta:  5
				emit_n: 1
			}
		})!
		tr.destroy()
		unsafe {
			id.free()
		}
	}
	st := m.stats()
	assert st.revision == 4
	assert st.last_seq == 8
	assert st.dedup_entries == 2
	assert st.dedup_evictions == 2
	assert !m.has_seen_event('dyn-ev-1')
	assert m.has_seen_event('dyn-ev-3')
	assert m.has_seen_event('dyn-ev-4')

	// Duplicate with same seq -> ignored no-op.
	mut dup_tr := m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            8
			schema_version: 1
			event_id:       'dyn-ev-4'
		}
		payload: AccountCmd{
			delta:  999
			emit_n: 2
		}
	})!
	assert !dup_tr.applied
	assert dup_tr.duplicate
	assert dup_tr.effect_count() == 0
	assert dup_tr.next_revision.value() == 4
	dup_tr.destroy()

	// Duplicate event_id with DIFFERENT seq -> always err_duplicate_event.
	if mut bad_dup := m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            10
			schema_version: 1
			event_id:       'dyn-ev-4'
		}
		payload: AccountCmd{
			delta: 1
		}
	}) {
		bad_dup.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_duplicate_event
		errors.destroy_error(err)
	}

	// Prune before seq 8 removes dyn-ev-3 (seq 6) and leaves dyn-ev-4 (seq 8).
	pruned := m.prune_dedup_before(8)!
	assert pruned == 1
	assert !m.has_seen_event('dyn-ev-3')
	assert m.has_seen_event('dyn-ev-4')

	// Snapshot + replay atomicity on error.
	mut snap := m.snapshot()!
	defer {
		snap.destroy()
		snap.destroy()
	}
	mut snap_clone := snap.clone()
	defer {
		snap_clone.destroy()
	}
	assert snap_clone.revision().value() == 4
	assert snap_clone.dedup_len() == 1

	mut bad_batch := []state.Event[AccountCmd]{cap: 2}
	bad_batch << state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            9
			schema_version: 1
			event_id:       'batch-1'
		}
		payload: AccountCmd{
			delta:  10
			emit_n: 1
		}
	}
	bad_batch << state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            10
			schema_version: 1
			event_id:       'batch-2-fail'
		}
		payload: AccountCmd{
			delta:  -999
			emit_n: 1
		}
	}
	defer {
		unsafe {
			bad_batch.free()
		}
	}
	if _ := m.replay(bad_batch) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invariant_violated
		errors.destroy_error(err)
	}
	// Machine remains 100% untouched after failed replay.
	assert m.revision().value() == 4
	assert m.last_seq() == 8
	assert !m.has_seen_event('batch-1')
	assert (m.state()!).balance == 30
}

fn test_receipt_ledger_matrix_and_eviction() ! {
	mut zl := state.ReceiptLedger{}
	defer {
		zl.destroy()
	}
	empty_p := []u8{}
	if _ := zl.record(state.ReceiptSpec{
		idempotency_key: 'k'
		effect_id:       1
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_uninitialized
		errors.destroy_error(err)
	}

	mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       2
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
		l.destroy()
	}

	// k1: pending -> failed_retryable (attempt 1) -> succeeded (attempt 2)
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	})! == .recorded

	// pending -> pending is rejected
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         1
		status:          .failed_retryable
		error_code:      503
		result_payload:  empty_p
	})! == .recorded

	mut ok_p := []u8{len: 2, cap: 2}
	ok_p[0] = `o`
	ok_p[1] = `k`
	defer {
		unsafe {
			ok_p.free()
		}
	}
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         2
		status:          .succeeded
		result_payload:  ok_p
	})! == .recorded

	// Terminal idempotent hit vs effect_id mismatch
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         2
		status:          .succeeded
		result_payload:  ok_p
	})! == .idempotent_hit

	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       99
		attempt:         2
		status:          .succeeded
		result_payload:  ok_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	// k2: uncertain -> blocks record -> reconcile to failed_permanent
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k2'
		effect_id:       2
		attempt:         1
		status:          .uncertain
		result_payload:  empty_p
	})! == .recorded

	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'k2'
		effect_id:       2
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_receipt_conflict
		errors.destroy_error(err)
	}

	// k3 evicts k1 (oldest terminal), keeping k2 (.uncertain)
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k3'
		effect_id:       3
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	})! == .recorded
	assert l.evictions() == 1
	assert !l.contains('k1')
	assert l.contains('k2')
	assert l.contains('k3')

	// Now k2 (.uncertain) and k3 (.pending) are both non-terminal -> k4 fails 70008
	if _ := l.record(state.ReceiptSpec{
		idempotency_key: 'k4'
		effect_id:       4
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_limit_exceeded
		errors.destroy_error(err)
	}
	assert l.len() == 2

	l.reconcile('k2', .failed_permanent, 1, 500, empty_p)!
	v2 := l.get('k2') or {
		assert false
		return
	}
	assert v2.status == .failed_permanent
	assert v2.error_code == 500
}

fn test_receipt_stage_before_evict_and_reconcile_self_aliasing() ! {
	mut hello := 'hello'.bytes()
	defer {
		unsafe {
			hello.free()
		}
	}
	mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       1
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
	}
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k1'
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  hello
	})! == .recorded
	v1 := l.get('k1') or {
		assert false
		return
	}
	// Borrowed v1.result_payload must be cloned before k1 is evicted and freed.
	assert l.record(state.ReceiptSpec{
		idempotency_key: 'k2'
		effect_id:       2
		attempt:         1
		status:          .succeeded
		result_payload:  v1.result_payload
	})! == .recorded
	assert l.evictions() == 1
	assert !l.contains('k1')
	v2 := l.get('k2') or {
		assert false
		return
	}
	assert v2.result_payload == hello

	// Self-aliasing reconcile passing v.result_payload.
	mut l2 := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       2
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .reject_when_full
	})!
	defer {
		l2.destroy()
	}
	assert l2.record(state.ReceiptSpec{
		idempotency_key: 'u1'
		effect_id:       10
		attempt:         1
		status:          .uncertain
		result_payload:  hello
	})! == .recorded
	vu := l2.get('u1') or {
		assert false
		return
	}
	l2.reconcile('u1', .succeeded, 1, 0, vu.result_payload)!
	vu2 := l2.get('u1') or {
		assert false
		return
	}
	assert vu2.status == .succeeded
	assert vu2.result_payload == hello
}

fn test_machine_restore_id_ceiling_atomic() ! {
	src_cfg := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              4
		max_effects_per_transition: 2
		max_id_bytes:               32
		max_effect_payload_bytes:   16
	}
	mut src_m := state.new_machine[AccountState, AccountCmd](AccountState{
		balance: 100
		tier:    1
		active:  true
	}, src_cfg, account_reducer, account_invariant, unsafe { nil })!
	defer {
		src_m.destroy()
	}
	mut tr_src := src_m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'long-event-id-123'
		}
		payload: AccountCmd{
			delta: 50
		}
	})!
	tr_src.destroy()
	mut snap := src_m.snapshot()!
	defer {
		snap.destroy()
	}

	dst_cfg := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              4
		max_effects_per_transition: 2
		max_id_bytes:               4
		max_effect_payload_bytes:   16
	}
	mut dst_m := state.new_machine[AccountState, AccountCmd](AccountState{
		balance: 10
		tier:    1
		active:  true
	}, dst_cfg, account_reducer, account_invariant, unsafe { nil })!
	defer {
		dst_m.destroy()
	}
	mut tr_dst := dst_m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ok1'
		}
		payload: AccountCmd{
			delta: 5
		}
	})!
	tr_dst.destroy()

	if _ := dst_m.restore(&snap) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_limit_exceeded
		errors.destroy_error(err)
	}
	assert dst_m.revision().value() == 1
	assert dst_m.last_seq() == 1
	assert (dst_m.state()!).balance == 15
	assert dst_m.has_seen_event('ok1')
	assert !dst_m.has_seen_event('long-event-id-123')
}

struct ReentrantCtx {
mut:
	m                  state.Machine[AccountState, AccountCmd]
	snap               state.Snapshot[AccountState]
	has_m              bool
	has_snap           bool
	step_err_code      int
	prune_err_code     int
	restore_err_code   int
	replay_err_code    int
	fail_outer         bool
	try_destroy        bool
	in_invariant_check bool
}

fn reentrant_reducer(cur &AccountState, ev &state.Event[AccountCmd], mut fx state.EffectCollector, ud voidptr) !AccountState {
	_ = fx
	if ud != unsafe { nil } {
		mut rc := unsafe { &ReentrantCtx(ud) }
		if rc.has_m && !rc.in_invariant_check {
			nested_ev := state.Event[AccountCmd]{
				meta:    state.EventMeta{
					seq:            ev.meta.seq + 10
					schema_version: 1
					event_id:       'nested-ev'
				}
				payload: AccountCmd{
					delta: 99
				}
			}
			if mut ntr := rc.m.step(nested_ev) {
				ntr.destroy()
			} else {
				rc.step_err_code = errors.code_of(err)
				errors.destroy_error(err)
			}
			if _ := rc.m.prune_dedup_before(100) {
			} else {
				rc.prune_err_code = errors.code_of(err)
				errors.destroy_error(err)
			}
			if rc.has_snap {
				if _ := rc.m.restore(&rc.snap) {
				} else {
					rc.restore_err_code = errors.code_of(err)
					errors.destroy_error(err)
				}
			}
			empty_evs := []state.Event[AccountCmd]{}
			if _ := rc.m.replay(empty_evs) {
			} else {
				rc.replay_err_code = errors.code_of(err)
				errors.destroy_error(err)
			}
			if rc.try_destroy {
				rc.m.destroy()
			}
		}
		if rc.fail_outer {
			return errors.new_literal(state.err_transition_rejected, .conflict, 'outer fail after reentrant attempt')
		}
	}
	return AccountState{
		balance: cur.balance + ev.payload.delta
		tier:    cur.tier
		active:  cur.active
	}
}

fn reentrant_invariant(s &AccountState, ud voidptr) ! {
	if s.balance < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative')
	}
	if ud != unsafe { nil } {
		mut rc := unsafe { &ReentrantCtx(ud) }
		if rc.has_m && rc.in_invariant_check {
			nested_ev := state.Event[AccountCmd]{
				meta:    state.EventMeta{
					seq:            99
					schema_version: 1
					event_id:       'inv-nested'
				}
				payload: AccountCmd{
					delta: 77
				}
			}
			if mut ntr := rc.m.step(nested_ev) {
				ntr.destroy()
			} else {
				rc.step_err_code = errors.code_of(err)
				errors.destroy_error(err)
			}
			if rc.try_destroy {
				rc.m.destroy()
			}
		}
	}
}

fn test_config_capacity_representability_rejected() ! {
	bad_tcfg := state.TransitionConfig{
		schema_version:             1
		invariant_policy:           .none
		max_effects_per_transition: max_int
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}
	if _ := bad_tcfg.validate() {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invalid_config
		errors.destroy_error(err)
	}

	bad_mcfg_dedup := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .none
		max_dedup_ids:              max_int
		max_effects_per_transition: 4
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}
	if _ := bad_mcfg_dedup.validate() {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invalid_config
		errors.destroy_error(err)
	}

	bad_mcfg_fx := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .none
		max_dedup_ids:              8
		max_effects_per_transition: max_int
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}
	if _ := bad_mcfg_fx.validate() {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_machine_reentrant_callback_rejected_atomically() ! {
	cfg := state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_monotonic
		duplicate_policy:           .reject
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              4
		max_effects_per_transition: 4
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}
	mut rc := &ReentrantCtx{
		fail_outer:  true
		try_destroy: true
	}
	defer {
		rc.snap.destroy()
		rc.m.destroy()
		unsafe { free(rc) }
	}
	rc.m = state.new_machine[AccountState, AccountCmd](AccountState{
		balance: 100
		tier:    1
		active:  true
	}, cfg, reentrant_reducer, reentrant_invariant, voidptr(rc))!
	rc.has_m = true
	rc.snap = rc.m.snapshot()!
	rc.has_snap = true

	// 1. Re-entrant step/prune/restore/replay/destroy inside reducer that fails outer step:
	// all re-entrant calls must fail closed and m must remain 100% unchanged and initialized.
	if mut tr := rc.m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-1'
		}
		payload: AccountCmd{
			delta: 10
		}
	}) {
		tr.destroy()
		assert false
	} else {
		assert errors.code_of(err) == state.err_transition_rejected
		errors.destroy_error(err)
	}
	assert rc.step_err_code == state.err_transition_rejected
	assert rc.prune_err_code == state.err_transition_rejected
	assert rc.restore_err_code == state.err_transition_rejected
	assert rc.replay_err_code == state.err_transition_rejected
	assert rc.m.is_initialized()
	assert rc.m.revision().value() == 0 && rc.m.last_seq() == 0
	assert (rc.m.state()!).balance == 100
	assert !rc.m.has_seen_event('nested-ev')

	// 2. Re-entrant attempt inside reducer when outer step succeeds leaves clean committed state.
	rc.fail_outer = false
	rc.step_err_code = 0
	mut tr_ok := rc.m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-1'
		}
		payload: AccountCmd{
			delta: 10
		}
	})!
	defer {
		tr_ok.destroy()
	}
	assert rc.step_err_code == state.err_transition_rejected
	assert rc.m.is_initialized()
	assert rc.m.revision().value() == 1 && rc.m.last_seq() == 1
	assert (rc.m.state()!).balance == 110

	// 3. Re-entrant attempt inside invariant during step() and restore() is rejected.
	rc.in_invariant_check = true
	rc.step_err_code = 0
	mut tr_inv := rc.m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            2
			schema_version: 1
			event_id:       'ev-2'
		}
		payload: AccountCmd{
			delta: 5
		}
	})!
	defer {
		tr_inv.destroy()
	}
	assert rc.step_err_code == state.err_transition_rejected
	assert rc.m.revision().value() == 2 && (rc.m.state()!).balance == 115

	rc.step_err_code = 0
	rc.m.restore(&rc.snap)!
	assert rc.step_err_code == state.err_transition_rejected
	assert rc.m.is_initialized() && rc.m.revision().value() == 0 && (rc.m.state()!).balance == 100

	// 4. Re-entrant attempt targeting m from inside m.replay() is rejected.
	rc.in_invariant_check = false
	rc.step_err_code = 0
	mut evs := [
		state.Event[AccountCmd]{
			meta:    state.EventMeta{
				seq:            1
				schema_version: 1
				event_id:       'rep-1'
			}
			payload: AccountCmd{
				delta: 20
			}
		},
	]
	defer {
		unsafe { evs.free() }
	}
	res := rc.m.replay(evs)!
	assert rc.step_err_code == state.err_transition_rejected
	assert res.state.balance == 120 && rc.m.revision().value() == 1

	// 5. Failed restore invariant and failed replay must always reset in_callback guard so subsequent step() succeeds.
	mut bad_snap := state.new_snapshot[AccountState](AccountState{
		balance: -1
		tier:    1
		active:  true
	}, state.new_revision(1), 1, 1)!
	defer {
		bad_snap.destroy()
	}
	if _ := rc.m.restore(&bad_snap) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_invariant_violated
		errors.destroy_error(err)
	}
	rc.fail_outer = true
	mut bad_evs := [
		state.Event[AccountCmd]{
			meta:    state.EventMeta{
				seq:            2
				schema_version: 1
				event_id:       'rep-fail'
			}
			payload: AccountCmd{
				delta: 1
			}
		},
	]
	defer {
		unsafe { bad_evs.free() }
	}
	if _ := rc.m.replay(bad_evs) {
		assert false
	} else {
		assert errors.code_of(err) == state.err_transition_rejected
		errors.destroy_error(err)
	}
	rc.fail_outer = false
	mut tr_after := rc.m.step(state.Event[AccountCmd]{
		meta:    state.EventMeta{
			seq:            2
			schema_version: 1
			event_id:       'after-err'
		}
		payload: AccountCmd{
			delta: 3
		}
	})!
	defer {
		tr_after.destroy()
	}
	assert tr_after.state.balance == 123 && rc.m.revision().value() == 2
}

struct StateTsanArg {
mut:
	worker_id int
	final_bal i64
	ok        bool
}

fn state_tsan_worker(raw voidptr) bool {
	mut arg := unsafe { &StateTsanArg(raw) }
	cfg := state.MachineConfig{
		...default_machine_cfg()
		max_dedup_ids: 32
	}
	mut m := state.new_machine[AccountState, AccountCmd](AccountState{
		balance: 100
		tier:    1
		active:  true
	}, cfg, account_reducer, account_invariant, unsafe { nil }) or {
		errors.destroy_error(err)
		return false
	}
	defer {
		m.destroy()
	}
	for i := 1; i <= 16; i++ {
		mut ev_id := fmt_dyn_ev(arg.worker_id * 100 + i)
		mut tr := m.step(state.Event[AccountCmd]{
			meta:    state.EventMeta{
				seq:            u64(i)
				schema_version: 1
				event_id:       ev_id
			}
			payload: AccountCmd{
				delta: i64(arg.worker_id + 1)
			}
		}) or {
			unsafe { ev_id.free() }
			errors.destroy_error(err)
			return false
		}
		unsafe { ev_id.free() }
		arg.final_bal = tr.state.balance
		tr.destroy()
	}
	if m.revision().value() != 16 {
		return false
	}
	arg.ok = true
	return true
}

fn test_concurrent_independent_machines_tsan() {
	worker_count := 4
	mut args := []StateTsanArg{len: worker_count, cap: worker_count}
	defer {
		unsafe { args.free() }
	}
	for i := 0; i < worker_count; i++ {
		args[i] = StateTsanArg{
			worker_id: i
		}
	}
	mut threads := []thread bool{cap: worker_count}
	for i := 0; i < worker_count; i++ {
		threads << spawn state_tsan_worker(voidptr(unsafe { &args[i] }))
	}
	mut results := threads.wait()
	defer {
		unsafe {
			threads.free()
			results.free()
		}
	}
	assert results.len == worker_count
	for i := 0; i < worker_count; i++ {
		assert results[i] && args[i].ok && args[i].final_bal == 100 + i64(16 * (i + 1))
	}
}
