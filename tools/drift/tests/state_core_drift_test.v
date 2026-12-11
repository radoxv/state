module main

import base.errors
import drift_v
import state
import x.json2

struct DriftState {
	val i64
}

struct DriftCmd {
	delta     i64
	emit_mode int
	emit_n    int
	fail_code int
	targets   []string
}

fn drift_invariant(s &DriftState, _ voidptr) ! {
	if s.val < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative drift state')
	}
}

fn drift_reducer(cur &DriftState, ev &state.Event[DriftCmd], mut fx state.EffectCollector, _ voidptr) !DriftState {
	empty_p := []u8{}
	if ev.payload.emit_mode == 1 {
		for i in 0 .. ev.payload.targets.len {
			_ = fx.emit(state.EffectSpec{
				kind:            .command
				target:          ev.payload.targets[i]
				idempotency_key: ev.payload.targets[i]
				payload:         empty_p
			})!
		}
	} else if ev.payload.emit_mode == 2 {
		_ = fx.emit(state.EffectSpec{
			kind:            .unset
			target:          't'
			idempotency_key: 'k'
			payload:         empty_p
		})!
	} else if ev.payload.emit_mode == 3 {
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          ''
			idempotency_key: ''
			payload:         empty_p
		})!
	} else if ev.payload.emit_mode == 4 {
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'k'
			payload:         empty_p
			delay_ns:        5
		})!
	} else if ev.payload.emit_mode == 5 {
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'dup'
			payload:         empty_p
		})!
		_ = fx.emit(state.EffectSpec{
			kind:            .command
			target:          't'
			idempotency_key: 'dup'
			payload:         empty_p
		})!
	} else if ev.payload.emit_n > 0 {
		for i in 0 .. ev.payload.emit_n {
			mut k := 'fx-${ev.meta.seq}-${i}'
			_ = fx.emit(state.EffectSpec{
				kind:            .command
				target:          't'
				idempotency_key: k
				payload:         empty_p
			}) or {
				unsafe {
					k.free()
				}
				return err
			}
			unsafe {
				k.free()
			}
		}
	}
	if ev.payload.fail_code != 0 {
		return errors.new_literal(ev.payload.fail_code, .conflict, 'reducer rejected')
	}
	return DriftState{
		val: cur.val + ev.payload.delta
	}
}

fn c_when_str_list(ctx &drift_v.DriftContext, case_id string, key string) ![]string {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []string{cap: arr.len}
	for item in arr {
		out << item.str()
	}
	return out
}

fn c_machine_cfg(seq_p state.SequencePolicy, dup_p state.DuplicatePolicy, cap_p state.CapacityPolicy, inv_p state.InvariantPolicy, max_dedup int, max_fx int) state.MachineConfig {
	return state.MachineConfig{
		schema_version:             1
		sequence_policy:            seq_p
		duplicate_policy:           dup_p
		dedup_capacity_policy:      cap_p
		invariant_policy:           inv_p
		max_dedup_ids:              max_dedup
		max_effects_per_transition: max_fx
		max_id_bytes:               64
		max_effect_payload_bytes:   64
	}
}

fn run_state_core_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'transition_pure_effects' {
			delta := ctx.when_int(case_id, 'int_input')!
			samples := c_when_str_list(&ctx, case_id, 'samples')!
			defer {
				unsafe {
					samples.free()
				}
			}
			init := DriftState{
				val: 5
			}
			cfg := state.TransitionConfig{
				schema_version:             1
				invariant_policy:           .none
				max_effects_per_transition: 4
				max_id_bytes:               64
				max_effect_payload_bytes:   64
			}
			ev := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-pure-1'
				}
				payload: DriftCmd{
					delta:     delta
					emit_mode: 1
					targets:   samples
				}
			}
			mut tr := state.transition[DriftState, DriftCmd](init, state.new_revision(0),
				ev, cfg, drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				tr.destroy()
			}
			mut tr2 := state.transition[DriftState, DriftCmd](init, state.new_revision(0),
				ev, cfg, drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				tr2.destroy()
			}
			int_out = tr.state.val
			int_sec = i64(tr.next_revision.value())
			bool_out = init.val == 5 && tr.state == tr2.state
				&& tr.next_revision == tr2.next_revision
				&& tr.effect_count() == tr2.effect_count()
			items_out = []json2.Any{cap: tr.effect_count()}
			for i in 0 .. tr.effect_count() {
				v := tr.effect_at(i)!
				items_out << json2.Any(v.target.clone())
			}
		}
		'machine_snapshot_replay' {
			samples := c_when_str_list(&ctx, case_id, 'samples')!
			defer {
				unsafe {
					samples.free()
				}
			}
			cfg := c_machine_cfg(.strict_contiguous, .ignore_idempotent, .evict_oldest,
				.none, 8, 2)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut evs := []state.Event[DriftCmd]{cap: samples.len}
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
			for i in 0 .. samples.len {
				evs << state.Event[DriftCmd]{
					meta:    state.EventMeta{
						seq:            u64(i + 1)
						schema_version: 1
						event_id:       'snap-ev-${i + 1}'
					}
					payload: DriftCmd{
						delta: samples[i].i64()
					}
				}
			}
			mut tr1 := m.step(evs[0])!
			tr1.destroy()
			mut tr2 := m.step(evs[1])!
			tr2.destroy()
			mut snap2 := m.snapshot()!
			defer {
				snap2.destroy()
			}
			mut tr3 := m.step(evs[2])!
			tr3.destroy()

			mut suffix := []state.Event[DriftCmd]{cap: 2}
			defer {
				unsafe {
					suffix.free()
				}
			}
			suffix << evs[1]
			suffix << evs[2]
			rep := state.replay[DriftState, DriftCmd](&snap2, suffix, cfg, drift_reducer,
				unsafe { nil }, unsafe { nil })!
			int_out = rep.state.val
			int_sec = i64(rep.revision.value())
			int_tert = i64(rep.ignored_events)
			bool_out = rep.state.val == (m.state()!).val
				&& rep.revision.value() == rep.last_seq
		}
		'machine_restore_prune' {
			floor := u64(ctx.when_int(case_id, 'int_arg')!)
			cfg := c_machine_cfg(.strict_contiguous, .ignore_idempotent, .reject_when_full,
				.none, 8, 2)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				m.destroy()
			}
			ev1 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			ev2 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: 1
					event_id:       'ev-2'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			ev3 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            3
					schema_version: 1
					event_id:       'ev-3'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			mut t1 := m.step(ev1)!
			t1.destroy()
			mut t2 := m.step(ev2)!
			t2.destroy()
			mut snap2 := m.snapshot()!
			defer {
				snap2.destroy()
			}
			mut t3 := m.step(ev3)!
			t3.destroy()

			m.restore(&snap2)!
			mut t3_again := m.step(ev3)!
			t3_again.destroy()
			int_out = i64(m.revision().value())
			int_sec = i64(m.prune_dedup_before(floor)!)
			int_tert = i64(m.stats().dedup_entries)
			bool_out = !m.has_seen_event('ev-1') && !m.has_seen_event('ev-2')
				&& m.has_seen_event('ev-3')
		}
		'machine_seq_gap_schema' {
			gap_seq := u64(ctx.when_int(case_id, 'int_arg')!)
			bad_schema := u32(ctx.when_int(case_id, 'int_extra')!)
			cfg := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full, .none,
				8, 2)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut t1 := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{
					delta: 10
				}
			})!
			t1.destroy()

			if mut tg := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            gap_seq
					schema_version: 1
					event_id:       'ev-gap'
				}
				payload: DriftCmd{
					delta: 5
				}
			}) {
				tg.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			if mut ts := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: bad_schema
					event_id:       'ev-schema'
				}
				payload: DriftCmd{
					delta: 5
				}
			}) {
				ts.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			int_out = (m.state()!).val
			int_tert = i64(m.revision().value())
		}
		'machine_duplicate_policies' {
			dup_id := ctx.when_str(case_id, 'text_arg')!
			cfg_rej := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full,
				.none, 8, 2)
			mut mr := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg_rej,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				mr.destroy()
			}
			ev_dup := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       dup_id
				}
				payload: DriftCmd{
					delta: 10
				}
			}
			mut t1 := mr.step(ev_dup)!
			t1.destroy()
			if mut td := mr.step(ev_dup) {
				td.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = (mr.state()!).val

			cfg_ign := c_machine_cfg(.strict_contiguous, .ignore_idempotent, .reject_when_full,
				.none, 8, 2)
			mut mi := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg_ign,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				mi.destroy()
			}
			mut ti1 := mi.step(ev_dup)!
			ti1.destroy()
			mut ti2 := mi.step(ev_dup)!
			bool_out = ti2.applied
			bool_sec = ti2.duplicate
			int_sec = i64(ti2.effect_count())
			ti2.destroy()

			if mut ti3 := mi.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: 1
					event_id:       dup_id
				}
				payload: DriftCmd{
					delta: 1
				}
			}) {
				ti3.destroy()
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'machine_dedup_capacity' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			cfg_rej := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full,
				.none, lim, 2)
			mut mr := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg_rej,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				mr.destroy()
			}
			ev1 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			ev2 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: 1
					event_id:       'ev-2'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			ev3 := state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            3
					schema_version: 1
					event_id:       'ev-3'
				}
				payload: DriftCmd{
					delta: 1
				}
			}
			mut t1 := mr.step(ev1)!
			t1.destroy()
			mut t2 := mr.step(ev2)!
			t2.destroy()
			if mut t3 := mr.step(ev3) {
				t3.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(mr.revision().value())

			cfg_ev := c_machine_cfg(.strict_contiguous, .reject, .evict_oldest, .none,
				lim, 2)
			mut me := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg_ev,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				me.destroy()
			}
			mut te1 := me.step(ev1)!
			te1.destroy()
			mut te2 := me.step(ev2)!
			te2.destroy()
			mut te3 := me.step(ev3)!
			te3.destroy()
			int_sec = i64(me.stats().dedup_evictions)
			bool_out = !me.has_seen_event('ev-1') && me.has_seen_event('ev-3')
		}
		'machine_invariant_rollback' {
			neg_in := ctx.when_int(case_id, 'int_input')!
			cfg := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full, .required,
				8, 4)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, drift_invariant, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut t1 := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{
					delta: 10
				}
			})!
			t1.destroy()
			if mut t2 := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: 1
					event_id:       'ev-2'
				}
				payload: DriftCmd{
					delta:  neg_in - 10
					emit_n: 2
				}
			}) {
				t2.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = (m.state()!).val
			int_sec = i64(m.revision().value())
			bool_out = m.has_seen_event('ev-2')
		}
		'machine_reducer_error_rollback' {
			cfg := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full, .required,
				8, 4)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, drift_invariant, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut t1 := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{
					delta: 10
				}
			})!
			t1.destroy()
			if mut t2 := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            2
					schema_version: 1
					event_id:       'ev-2'
				}
				payload: DriftCmd{
					emit_n:    1
					fail_code: state.err_transition_rejected
				}
			}) {
				t2.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = (m.state()!).val
			int_sec = i64(m.revision().value())
			bool_out = m.has_seen_event('ev-2')
		}
		'effect_invalid_and_limit' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			cfg := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full, .none,
				8, lim)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, unsafe { nil }, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut all_invalid_70007 := true
			for mode in [2, 3, 4, 5] {
				if mut t := m.step(state.Event[DriftCmd]{
					meta:    state.EventMeta{
						seq:            1
						schema_version: 1
						event_id:       'ev-bad'
					}
					payload: DriftCmd{
						emit_mode: mode
					}
				}) {
					t.destroy()
					all_invalid_70007 = false
				} else {
					if mode == 2 {
						ok = false
						err_code = '${errors.code_of(err)}'
						category = errors.code_name(errors.category_of(err))
					}
					if errors.code_of(err) != state.err_invalid_effect {
						all_invalid_70007 = false
					}
					errors.destroy_error(err)
				}
			}
			if mut tl := m.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-lim'
				}
				payload: DriftCmd{
					emit_n: lim + 1
				}
			}) {
				tl.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(m.revision().value())
			bool_out = all_invalid_70007
		}
		'snapshot_restore_validate' {
			rev_v := u64(ctx.when_int(case_id, 'int_arg')!)
			cfg := c_machine_cfg(.strict_contiguous, .reject, .reject_when_full, .required,
				8, 2)
			mut m := state.new_machine[DriftState, DriftCmd](DriftState{ val: 0 }, cfg,
				drift_reducer, drift_invariant, unsafe { nil })!
			defer {
				m.destroy()
			}
			mut good_snap := state.new_snapshot[DriftState](DriftState{ val: 42 }, state.new_revision(rev_v),
				rev_v, 1)!
			defer {
				good_snap.destroy()
			}
			m.restore(&good_snap)!
			int_out = (m.state()!).val

			z_snap := state.Snapshot[DriftState]{}
			if _ := m.restore(&z_snap) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			mut bad_align_ok := false
			if mut bad_snap := state.new_snapshot[DriftState](DriftState{ val: 1 }, state.new_revision(0),
				5, 1) {
				bad_snap.destroy()
			} else {
				bad_align_ok = errors.code_of(err) == state.err_snapshot_invalid
				errors.destroy_error(err)
			}
			mut schema_snap := state.new_snapshot[DriftState](DriftState{ val: 1 }, state.new_revision(1),
				1, 2)!
			defer {
				schema_snap.destroy()
			}
			if _ := m.restore(&schema_snap) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut inv_snap := state.new_snapshot[DriftState](DriftState{ val: -1 }, state.new_revision(1),
				1, 1)!
			defer {
				inv_snap.destroy()
			}
			if _ := m.restore(&inv_snap) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_out = bad_align_ok && (m.state()!).val == 42
		}
		'zero_and_unset_rejected' {
			mut zm := state.Machine[DriftState, DriftCmd]{}
			defer {
				zm.destroy()
			}
			if mut tr := zm.step(state.Event[DriftCmd]{
				meta:    state.EventMeta{
					seq:            1
					schema_version: 1
					event_id:       'ev-1'
				}
				payload: DriftCmd{}
			}) {
				tr.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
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
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if mut bad_m := state.new_machine[DriftState, DriftCmd](DriftState{}, state.MachineConfig{},
				drift_reducer, unsafe { nil }, unsafe { nil }) {
				bad_m.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_state_core_contract() ! {
	cases := [
		'state-transition-pure-and-effect-order',
		'state-machine-monotonic-sequence-and-snapshot-replay',
		'state-restore-replaces-dedup-and-prune-window',
		'state-sequence-gap-and-schema-mismatch-atomic',
		'state-duplicate-event-reject-vs-ignore-idempotent',
		'state-dedup-capacity-reject-vs-evict-oldest',
		'state-invariant-violation-rolls-back-atomically',
		'state-reducer-error-cleans-effects-atomically',
		'state-invalid-effect-and-duplicate-key-rejected',
		'state-snapshot-restore-validation-and-invariant-rejected',
		'state-zero-value-and-unset-policy-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'state-core'
		test:     'tools.drift.tests.state_core_drift_test#test_state_core_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_state_core_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
