module main

import base.clock
import base.context as bctx
import base.errors
import drift_v
import state.workflow
import storage.journal
import storage.pages
import x.json2

struct WfDurableCtx {
mut:
	calls       int
	comp_calls  int
	comp_fail_k string
	comp_log    []string
}

fn wfd_step_cb(mut ctx bctx.Context, att workflow.StepAttempt, ud voidptr) !workflow.StepResult {
	ctx.check()!
	mut wc := unsafe { &WfDurableCtx(ud) }
	wc.calls++
	return workflow.step_result_from_bytes(att.input)
}

fn wfd_comp_cb(mut ctx bctx.Context, key string, target string, payload []u8, ud voidptr) ! {
	ctx.check()!
	_ = target
	_ = payload
	mut wc := unsafe { &WfDurableCtx(ud) }
	if wc.comp_fail_k != '' && key == wc.comp_fail_k {
		wc.comp_fail_k = ''
		return errors.new_literal(9300, .unavailable, 'comp failure')
	}
	wc.comp_calls++
	wc.comp_log << key.clone()
}

fn wfd_cfg(mono bctx.MonotonicClockRef, epoch u64) workflow.RunConfig {
	return workflow.RunConfig{
		run_id:            'drift-dur-1'
		workflow_name:     'drift-dur-wf'
		schema_version:    1
		clock_epoch:       epoch
		uncertain_policy:  .mark_uncertain
		clock:             mono
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 8192
			max_total_bytes:  65536
		}
		max_steps:         16
		max_timers:        16
		max_compensations: 16
		max_id_bytes:      64
		max_payload_bytes: 512
	}
}

fn wfd_regressed_now_cb(ud voidptr) u64 {
	return *unsafe { &u64(ud) }
}

fn wfd_when_str_list(ctx &drift_v.DriftContext, case_id string, key string) ![]string {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []string{cap: arr.len}
	for item in arr {
		out << item.str()
	}
	return out
}

fn run_wf_durable_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
	mut j_before := i64(0)
	mut j_after := i64(0)

	match op {
		'wf_persistent_timers' {
			adv_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			mut bctx_bg := bctx.background()
			_ = r.schedule_timer(mut bctx_bg, 't1', u64(50_000_000))!
			_ = r.schedule_timer(mut bctx_bg, 't2', u64(20_000_000))!
			r.cancel_timer(mut bctx_bg, 't1')!

			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			mut r2 := workflow.resume_memory_from_bytes(raw[..n], cfg)!
			defer {
				r2.destroy()
			}
			clk.advance(adv_ms * u64(1_000_000))!
			mut rep := r2.poll_timers(mut bctx_bg)!
			j_after = i64(r2.journal_size_bytes())
			defer {
				rep.destroy()
			}
			int_out = i64(rep.fired_count)
			items_out = []json2.Any{cap: rep.fired_count}
			for i in 0 .. rep.fired_count {
				fid := rep.fired_id_at(i)!
				items_out << json2.Any(fid.clone())
			}
			bool_out = (r2.timer_status('t1') or { workflow.TimerStatus.unset }) == .canceled
			bool_sec = r2.next_timer_due_ns() != none
		}
		'wf_timer_replay_conflict' {
			delay_v := u64(ctx.when_int(case_id, 'int_arg')!)
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			defer {
				r.destroy()
			}
			mut bctx_bg := bctx.background()
			f1 := r.schedule_timer(mut bctx_bg, 't1', delay_v)!
			clk.advance(500)!
			f1_dup := r.schedule_timer(mut bctx_bg, 't1', delay_v)!
			bool_out = f1 == f1_dup
			int_out = i64(f1_dup)
			j_before = i64(r.journal_size_bytes())

			if _ := r.schedule_timer(mut bctx_bg, 't1', delay_v * 2) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if _ := r.cancel_timer(mut bctx_bg, 'missing') {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(r.journal_size_bytes())
		}
		'wf_clock_epoch_overflow' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 5000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			orig_domain_id := mono.domain_id()
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			mut bctx_bg := bctx.background()
			j_before = i64(r.journal_size_bytes())
			if _ := r.schedule_timer(mut bctx_bg, 'ov', max_u64) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(r.journal_size_bytes())
			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			if mut re := workflow.resume_memory_from_bytes(raw[..n], wfd_cfg(mono, 2)) {
				re.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut regressed_val := u64(1000)
			mono_reg := bctx.new_monotonic_source(wfd_regressed_now_cb, &regressed_val,
				orig_domain_id)!
			if mut rr := workflow.resume_memory_from_bytes(raw[..n], wfd_cfg(mono_reg, 1)) {
				rr.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_out = int_tert == workflow.err_overflow
		}
		'wf_saga_lifo_resume' {
			samples := wfd_when_str_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			mut bctx_bg := bctx.background()
			empty_p := []u8{}
			for s in samples {
				r.register_compensation(mut bctx_bg, workflow.CompensationSpec{
					idempotency_key: s
					idempotency:     .deduplicated_key
					target:          'undo'
					payload:         empty_p
				})!
			}
			mut wc := &WfDurableCtx{
				comp_fail_k: 'c2'
				comp_log:    []string{cap: 4}
			}
			defer {
				unsafe {
					if wc.comp_log.cap > 0 {
						wc.comp_log.free()
					}
					free(wc)
				}
			}
			if _ := r.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc)) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = r.status() == .compensating

			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			mut r2 := workflow.resume_memory_from_bytes(raw[..n], cfg)!
			defer {
				r2.destroy()
			}
			_ = r2.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc))!
			bool_out = r2.status() == .compensated
			_ = r2.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc))!
			j_after = i64(r2.journal_size_bytes())
			int_out = i64(wc.comp_calls)
			items_out = []json2.Any{cap: wc.comp_log.len}
			for item in wc.comp_log {
				items_out << json2.Any(item.clone())
			}
		}
		'wf_comp_crash_reconcile' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			mut bctx_bg := bctx.background()
			empty_p := []u8{}
			r.register_compensation(mut bctx_bg, workflow.CompensationSpec{
				idempotency_key: 'c1'
				idempotency:     .deduplicated_key
				target:          'undo1'
				payload:         empty_p
			})!
			// run_started (1), comp_registered (2); set fault: comp_dispatched (1), comp_completed (2).
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_write_error
				lifetime:  .one_shot
				after_ops: 2
			})!
			mut wc := &WfDurableCtx{
				comp_log: []string{cap: 2}
			}
			defer {
				unsafe {
					if wc.comp_log.cap > 0 {
						wc.comp_log.free()
					}
					free(wc)
				}
			}
			if _ := r.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc)) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			mut r2 := workflow.resume_memory_from_bytes(raw[..n], cfg)!
			defer {
				r2.destroy()
			}
			if _ := r2.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc)) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(wc.comp_calls)
			r2.reconcile_compensation(mut bctx_bg, 'c1', .succeeded, 0)!
			j_after = i64(r2.journal_size_bytes())
			bool_out = r2.status() == .compensating

			mut r_done := workflow.start_memory(cfg)!
			defer {
				r_done.destroy()
			}
			r_done.complete(mut bctx_bg, empty_p)!
			if _ := r_done.compensate(mut bctx_bg, wfd_comp_cb, voidptr(wc)) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'wf_checkpoint_compact' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			if _ := r.compact() {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut bctx_bg := bctx.background()
			mut wc := &WfDurableCtx{}
			defer {
				unsafe { free(wc) }
			}
			inp := [u8(`a`)]
			defer {
				unsafe { inp.free() }
			}
			s1 := workflow.StepSpec{
				step_name:       's1'
				idempotency_key: 'k1'
				idempotency:     .deduplicated_key
				input:           inp
				retry_match:     .never_retry
			}
			mut o1 := r.execute_step(mut bctx_bg, s1, wfd_step_cb, voidptr(wc))!
			o1.destroy()
			before_sz := r.journal_size_bytes()
			_ = r.checkpoint()!
			_ = r.compact()!
			after_sz := r.journal_size_bytes()
			bool_out = after_sz < before_sz

			mut o2 := r.execute_step(mut bctx_bg, workflow.StepSpec{
				step_name:       's2'
				idempotency_key: 'k2'
				idempotency:     .deduplicated_key
				input:           inp
				retry_match:     .never_retry
			}, wfd_step_cb, voidptr(wc))!
			o2.destroy()
			seq_before := r.journal_last_seq()

			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			mut r2 := workflow.resume_memory_from_bytes(raw[..n], cfg)!
			defer {
				r2.destroy()
			}
			mut o1_rep := r2.execute_step(mut bctx_bg, s1, wfd_step_cb, voidptr(wc))!
			o1_rep.destroy()
			int_out = i64(wc.calls)
			done_p := 'done'.bytes()
			defer {
				unsafe { done_p.free() }
			}
			r2.complete(mut bctx_bg, done_p)!
			j_after = i64(r2.journal_size_bytes())
			bool_sec = r2.journal_last_seq() > seq_before
			text_out = r2.output_view().bytestr()
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut writes := if j_after != j_before { ['journal'] } else { []string{} }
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
	if writes.len == 0 {
		ctx.check_frame(case_id, '{"journal": {"before": ${j_before}, "after": ${j_after}}}')!
	}
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, writes)
	} else {
		unsafe {
			if writes.cap > 0 {
				writes.free()
			}
		}
	}
}

fn test_state_workflow_durable_contract() ! {
	cases := [
		'workflow-persistent-timers-survive-reopen-and-cancel',
		'workflow-timer-idempotent-replay-and-conflict-rejected',
		'workflow-clock-domain-epoch-mismatch-and-overflow-rejected',
		'workflow-saga-compensation-lifo-and-resume-idempotency',
		'workflow-compensation-crash-uncertain-and-reconcile',
		'workflow-checkpoint-compact-and-reopen-continuity',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'state-workflow-durable'
		test:     'tools.drift.tests.state_workflow_durable_drift_test#test_state_workflow_durable_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_wf_durable_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
