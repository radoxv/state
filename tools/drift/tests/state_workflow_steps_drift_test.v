module main

import base.clock
import base.context as bctx
import base.errors
import base.resources
import drift_v
import state
import state.workflow
import storage.journal
import storage.pages
import tasks.resilience
import x.json2

struct WfDriftCtx {
mut:
	calls         int
	fail_first    int
	fail_code     int
	ret_text      string
	exp_run_id    string
	exp_step_name string
	exp_key       string
	exp_attempt   u32
}

fn wf_disposition_name(d workflow.StepDisposition) string {
	return match d {
		.unset { 'unset' }
		.executed { 'executed' }
		.replayed { 'replayed' }
		.scheduled_retry { 'scheduled_retry' }
		.timer_scheduled { 'timer_scheduled' }
		.compensation_registered { 'compensation_registered' }
	}
}

fn wf_step_cb(mut ctx bctx.Context, att workflow.StepAttempt, ud voidptr) !workflow.StepResult {
	ctx.check()!
	assert att.run_id != ''
	assert att.step_name != ''
	assert att.idempotency_key != ''
	assert att.attempt >= 1
	mut wc := unsafe { &WfDriftCtx(ud) }
	if wc.exp_run_id != '' {
		assert att.run_id == wc.exp_run_id
	}
	if wc.exp_step_name != '' {
		assert att.step_name == wc.exp_step_name
	}
	if wc.exp_key != '' {
		assert att.idempotency_key == wc.exp_key
	}
	if wc.exp_attempt != 0 {
		assert att.attempt == wc.exp_attempt
	}
	wc.calls++
	if wc.calls <= wc.fail_first {
		return errors.new_literal(wc.fail_code, .unavailable, 'transient error')
	}
	if wc.ret_text != '' {
		b := wc.ret_text.bytes()
		defer {
			unsafe { b.free() }
		}
		return workflow.step_result_from_bytes(b)
	}
	return workflow.step_result_from_bytes(att.input)
}

fn wf_retry_pred(err IError, _ voidptr) bool {
	return errors.code_of(err) == 9001
}

fn wf_cfg(mono bctx.MonotonicClockRef, policy workflow.UncertainRecoveryPolicy, rec journal.RecoveryMode) workflow.RunConfig {
	return workflow.RunConfig{
		run_id:            'drift-run-1'
		workflow_name:     'drift-wf'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  policy
		clock:             mono
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         rec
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

fn wf_dummy_reducer(cur &int, ev &state.Event[int], mut fx state.EffectCollector, _ voidptr) !int {
	_ = fx
	return *cur + ev.payload
}

fn run_wf_steps_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'wf_step_execute_replay' {
			sname := ctx.when_str(case_id, 'text_arg')!
			skey := ctx.when_str(case_id, 'text_extra')!
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			mut wc := &WfDriftCtx{
				ret_text:      'charged'
				exp_run_id:    'drift-run-1'
				exp_step_name: sname
				exp_key:       skey
				exp_attempt:   1
			}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			inp := [u8(`x`)]
			defer {
				unsafe { inp.free() }
			}
			spec := workflow.StepSpec{
				step_name:       sname
				idempotency_key: skey
				idempotency:     .deduplicated_key
				effect_id:       1
				input:           inp
				retry_match:     .never_retry
			}
			mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			o1.destroy()
			j_after = i64(r.journal_size_bytes())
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
			mut o2 := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			defer {
				o2.destroy()
			}
			bool_out = o2.replayed
			int_out = i64(wc.calls)
			text_out = o2.payload_view().bytestr()
		}
		'wf_nondeterministic_replay' {
			skey := ctx.when_str(case_id, 'text_extra')!
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			defer {
				r.destroy()
			}
			mut wc := &WfDriftCtx{}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			inp := 'amt=10'.bytes()
			defer {
				unsafe { inp.free() }
			}
			spec := workflow.StepSpec{
				step_name:       'charge'
				idempotency_key: skey
				idempotency:     .deduplicated_key
				input:           inp
				retry_match:     .never_retry
			}
			mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			o1.destroy()
			j_before = i64(r.journal_size_bytes())

			mut all_70113 := true
			if mut ob := r.execute_step(mut bctx_bg, workflow.StepSpec{
				...spec
				step_name: 'other'
			}, wf_step_cb, voidptr(wc)) {
				ob.destroy()
				all_70113 = false
			} else {
				if errors.code_of(err) != workflow.err_nondeterministic_replay {
					all_70113 = false
				}
				errors.destroy_error(err)
			}
			if mut ob2 := r.execute_step(mut bctx_bg, workflow.StepSpec{
				...spec
				idempotency: .idempotent_only
			}, wf_step_cb, voidptr(wc)) {
				ob2.destroy()
				all_70113 = false
			} else {
				if errors.code_of(err) != workflow.err_nondeterministic_replay {
					all_70113 = false
				}
				errors.destroy_error(err)
			}
			bad_inp := 'amt=11'.bytes()
			defer {
				unsafe { bad_inp.free() }
			}
			if mut ob3 := r.execute_step(mut bctx_bg, workflow.StepSpec{
				...spec
				input: bad_inp
			}, wf_step_cb, voidptr(wc)) {
				ob3.destroy()
				all_70113 = false
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				if errors.code_of(err) != workflow.err_nondeterministic_replay {
					all_70113 = false
				}
				errors.destroy_error(err)
			}
			j_after = i64(r.journal_size_bytes())
			int_out = i64(wc.calls)
			bool_out = all_70113
		}
		'wf_retry_backoff_resume' {
			seed := u64(ctx.when_int(case_id, 'int_arg')!)
			mut clk := clock.new_manual_clock(clock.now_utc(), 10_000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			mut wc := &WfDriftCtx{
				fail_first: 1
				fail_code:  9001
			}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			pol := resilience.RetryPolicy{
				max_attempts:  3
				base_delay_ns: 1000
				max_delay_ns:  8000
				backoff:       .exponential
				jitter:        .full
				seed:          seed
				idempotency:   .deduplicated_key
				clock:         mono
				poll_step:     100
			}
			spec := workflow.StepSpec{
				step_name:       'pay'
				idempotency_key: 'k-ret'
				idempotency:     .deduplicated_key
				retry:           pol
				retry_match:     .use_predicate
				classify_retry:  wf_retry_pred
			}
			mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			exp_delay, _ := resilience.compute_backoff_ns(pol, 1, seed)!
			bool_out = (o1.next_retry_at_ns - 10_000) == exp_delay
			o1.destroy()

			mut o_early := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			assert o_early.disposition == .scheduled_retry
			o_early.destroy()
			int_out = i64(wc.calls)
			j_after = i64(r.journal_size_bytes())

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
			clk.advance(exp_delay)!
			mut o2 := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			int_sec = i64(o2.attempt)
			bool_sec = o2.disposition == .executed
			o2.destroy()
		}
		'wf_retry_exhaust_quota' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			defer {
				r.destroy()
			}
			j_before = i64(r.journal_size_bytes())
			mut bctx_bg := bctx.background()
			pol := resilience.RetryPolicy{
				max_attempts:  lim
				base_delay_ns: 100
				max_delay_ns:  1000
				backoff:       .fixed
				jitter:        .none
				seed:          1
				idempotency:   .deduplicated_key
				clock:         mono
				poll_step:     10
			}
			mut wc := &WfDriftCtx{
				fail_first: 5
				fail_code:  9001
			}
			defer {
				unsafe { free(wc) }
			}
			spec := workflow.StepSpec{
				step_name:       'exh'
				idempotency_key: 'k-exh'
				idempotency:     .deduplicated_key
				retry:           pol
				retry_match:     .use_predicate
				classify_retry:  wf_retry_pred
			}
			mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			o1.destroy()
			clk.advance(100)!
			if mut o2 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o2.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(wc.calls)
			rcp := r.step_receipt('k-exh') or { state.ReceiptView{} }
			bool_out = rcp.status == .failed_permanent

			mut quota := resources.new_quota(resources.finite_limit(0))!
			mut wc_q := &WfDriftCtx{
				fail_first: 5
				fail_code:  9001
			}
			defer {
				unsafe { free(wc_q) }
			}
			if mut oq := r.execute_step_with_budget(mut bctx_bg, workflow.StepSpec{
				...spec
				idempotency_key: 'k-bud'
			}, mut quota, wf_step_cb, voidptr(wc_q)) {
				oq.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(r.journal_size_bytes())
			int_tert = i64(wc_q.calls)
		}
		'wf_crash_mark_uncertain' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_write_error
				lifetime:  .one_shot
				after_ops: 2
			})!
			mut wc := &WfDriftCtx{}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			spec := workflow.StepSpec{
				step_name:       'ship'
				idempotency_key: 'k-unc'
				idempotency:     .deduplicated_key
				retry_match:     .never_retry
			}
			if mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o1.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			live_awaiting := r.status() == .awaiting_reconciliation
			mut live_blocked := false
			if mut ol := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				ol.destroy()
			} else {
				live_blocked = errors.code_of(err) == workflow.err_uncertain_step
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
			reopen_awaiting := r2.status() == .awaiting_reconciliation
			if mut o2 := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o2.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_sec = live_awaiting && live_blocked && reopen_awaiting
			int_out = i64(wc.calls)

			rec_p := 'reconciled'.bytes()
			defer {
				unsafe { rec_p.free() }
			}
			r2.reconcile_step(mut bctx_bg, 'k-unc', .succeeded, 0, rec_p)!
			mut o_rec := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			j_after = i64(r2.journal_size_bytes())
			defer {
				o_rec.destroy()
			}
			bool_out = o_rec.replayed
			text_out = o_rec.payload_view().bytestr()
		}
		'wf_non_idempotent_blocks_dedup' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .retry_if_deduplicated, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_write_error
				lifetime:  .one_shot
				after_ops: 2
			})!
			mut wc := &WfDriftCtx{}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			spec := workflow.StepSpec{
				step_name:       'once'
				idempotency_key: 'k-non'
				idempotency:     .non_idempotent
				retry_match:     .never_retry
			}
			if mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o1.destroy()
			} else {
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
			j_before = i64(r2.journal_size_bytes())
			if mut o2 := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o2.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(wc.calls)
			if mut ou := r2.execute_step(mut bctx_bg, workflow.StepSpec{
				...spec
				idempotency: .deduplicated_key
			}, wf_step_cb, voidptr(wc)) {
				ou.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(r2.journal_size_bytes())
		}
		'wf_crash_retry_dedup' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .retry_if_deduplicated, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			j_before = i64(r.journal_size_bytes())
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_write_error
				lifetime:  .one_shot
				after_ops: 2
			})!
			mut wc := &WfDriftCtx{
				ret_text: 'dedup-ok'
			}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			spec := workflow.StepSpec{
				step_name:       'dedup-step'
				idempotency_key: 'k-dd'
				idempotency:     .deduplicated_key
				retry:           resilience.RetryPolicy{
					max_attempts:  2
					base_delay_ns: 100
					max_delay_ns:  1000
					backoff:       .fixed
					jitter:        .none
					seed:          1
					idempotency:   .deduplicated_key
					clock:         mono
					poll_step:     10
				}
				retry_match:     .retry_transient_categories
			}
			if mut o1 := r.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc)) {
				o1.destroy()
			} else {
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
			mut o2 := r2.execute_step(mut bctx_bg, spec, wf_step_cb, voidptr(wc))!
			j_after = i64(r2.journal_size_bytes())
			defer {
				o2.destroy()
			}
			int_out = i64(wc.calls)
			int_sec = i64(o2.attempt)
			text_out = o2.payload_view().bytestr()
		}
		'wf_corrupt_torn_tail' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			r.set_journal_fault(pages.FaultSpec{
				kind:       .torn_write
				lifetime:   .one_shot
				after_ops:  2
				torn_bytes: 8
			})!
			mut wc := &WfDriftCtx{}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			if mut o1 := r.execute_step(mut bctx_bg, workflow.StepSpec{
				step_name:       's1'
				idempotency_key: 'k1'
				idempotency:     .deduplicated_key
				retry_match:     .never_retry
			}, wf_step_cb, voidptr(wc)) {
				o1.destroy()
			} else {
				errors.destroy_error(err)
			}
			mut raw := []u8{len: int(r.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := r.copy_journal_bytes_into(mut raw)!
			r.destroy()

			mut torn_raw := []u8{len: n + 8, cap: n + 8}
			defer {
				unsafe { torn_raw.free() }
			}
			for i in 0 .. n {
				torn_raw[i] = raw[i]
			}
			torn_raw[n] = u8(`J`)
			torn_raw[n + 1] = u8(`R`)
			torn_raw[n + 2] = u8(`N`)
			torn_raw[n + 3] = u8(`L`)

			if mut rs := workflow.resume_memory_from_bytes(torn_raw, cfg) {
				rs.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			cfg_trunc := wf_cfg(mono, .mark_uncertain, .truncate_corrupt_tail)
			mut rt := workflow.resume_memory_from_bytes(torn_raw, cfg_trunc)!
			bool_out = rt.status() == .awaiting_reconciliation
			rt.destroy()

			mut flipped := raw[..n].clone()
			defer {
				unsafe { flipped.free() }
			}
			flipped[n / 2] = flipped[n / 2] ^ u8(0xff)
			mut mid_ok := false
			if mut rm := workflow.resume_memory_from_bytes(flipped, cfg) {
				rm.destroy()
			} else {
				mid_ok = errors.code_of(err) == workflow.err_corrupt_history
				errors.destroy_error(err)
			}

			mut rc := workflow.start_memory(cfg)!
			mut oc := rc.execute_step(mut bctx_bg, workflow.StepSpec{
				step_name:       's1'
				idempotency_key: 'k1'
				idempotency:     .deduplicated_key
				retry_match:     .never_retry
			}, wf_step_cb, voidptr(wc))!
			oc.destroy()
			_ = rc.checkpoint()!
			_ = rc.compact()!
			mut comp_raw := []u8{len: int(rc.journal_size_bytes())}
			defer {
				unsafe { comp_raw.free() }
			}
			cn := rc.copy_journal_bytes_into(mut comp_raw)!
			rc.destroy()
			mut wfs_corrupt_ok := false
			if cn > 72 {
				comp_raw[72] = comp_raw[72] ^ u8(0xff)
				if mut rwc := workflow.resume_memory_from_bytes(comp_raw[..cn], cfg) {
					rwc.destroy()
				} else {
					wfs_corrupt_ok = errors.code_of(err) == workflow.err_corrupt_history
					errors.destroy_error(err)
				}
			}
			bool_sec = mid_ok && wfs_corrupt_ok

			bad_id_cfg := workflow.RunConfig{
				...cfg_trunc
				run_id: 'other-run'
			}
			j_before = i64(n)
			if mut ri := workflow.resume_memory_from_bytes(raw[..n], bad_id_cfg) {
				ri.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(n)
		}
		'wf_apply_effect_cancel' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := wf_cfg(mono, .mark_uncertain, .strict_fail)
			mut r := workflow.start_memory(cfg)!
			defer {
				r.destroy()
			}
			mut wc := &WfDriftCtx{}
			defer {
				unsafe { free(wc) }
			}
			mut bctx_bg := bctx.background()
			items_out = []json2.Any{cap: 3}

			mut o1 := r.apply_effect(mut bctx_bg, state.EffectView{
				effect_id:       1
				kind:            .command
				target:          'cmd'
				idempotency_key: 'e1'
			}, workflow.EffectApplyOptions{
				idempotency: .deduplicated_key
				retry_match: .never_retry
				step_fn:     wf_step_cb
				user_data:   voidptr(wc)
			})!
			d1 := o1.disposition
			o1.destroy()
			items_out << json2.Any(wf_disposition_name(d1))

			mut o2 := r.apply_effect(mut bctx_bg, state.EffectView{
				effect_id:       2
				kind:            .schedule_timer
				target:          'tm'
				idempotency_key: 't1'
				delay_ns:        500
			}, workflow.EffectApplyOptions{})!
			d2 := o2.disposition
			o2.destroy()
			items_out << json2.Any(wf_disposition_name(d2))

			mut o3 := r.apply_effect(mut bctx_bg, state.EffectView{
				effect_id:       3
				kind:            .compensate
				target:          'undo'
				idempotency_key: 'c1'
			}, workflow.EffectApplyOptions{
				idempotency: .deduplicated_key
			})!
			d3 := o3.disposition
			o3.destroy()
			items_out << json2.Any(wf_disposition_name(d3))
			int_out = i64(items_out.len)

			if mut ou := r.apply_effect(mut bctx_bg, state.EffectView{
				kind: .unset
			}, workflow.EffectApplyOptions{}) {
				ou.destroy()
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			seq_before := r.journal_last_seq()
			j_before = i64(r.journal_size_bytes())
			mut cctx, mut cancel := bctx.with_cancel_bounded(mut bctx_bg, 4, 4)!
			defer {
				cancel.close()
				cctx.destroy()
			}
			cancel.cancel()
			if mut oc := r.apply_effect(mut cctx, state.EffectView{
				effect_id:       4
				kind:            .command
				target:          'cmd2'
				idempotency_key: 'e2'
			}, workflow.EffectApplyOptions{
				idempotency: .deduplicated_key
				retry_match: .never_retry
				step_fn:     wf_step_cb
				user_data:   voidptr(wc)
			}) {
				oc.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(r.journal_size_bytes())
			int_sec = i64(r.journal_last_seq() - seq_before)
		}
		'wf_zero_unset_closed' {
			mut zr := workflow.Run{}
			defer {
				zr.destroy()
			}
			mut bctx_bg := bctx.background()
			if mut o := zr.execute_step(mut bctx_bg, workflow.StepSpec{}, wf_step_cb,
				unsafe { nil }) {
				o.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if mut br := workflow.start_memory(workflow.RunConfig{}) {
				br.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			mut cr := workflow.start_memory(wf_cfg(mono, .mark_uncertain, .strict_fail))!
			defer {
				cr.destroy()
			}
			cr.close()!
			j_before = i64(cr.journal_size_bytes())
			if _ := cr.complete(mut bctx_bg, []u8{}) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			j_after = i64(cr.journal_size_bytes())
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

fn test_state_workflow_steps_contract() ! {
	cases := [
		'workflow-step-execute-and-idempotent-replay',
		'workflow-nondeterministic-replay-detected',
		'workflow-retry-backoff-cap-jitter-and-timer-resume',
		'workflow-retry-exhaustion-and-budget-quota',
		'workflow-crash-after-dispatch-mark-uncertain-blocks-double-exec',
		'workflow-non-idempotent-step-blocks-auto-retry-even-under-dedup-policy',
		'workflow-crash-after-dispatch-retry-if-deduplicated',
		'workflow-corrupt-history-and-torn-tail-recovery',
		'workflow-apply-state-effect-bridge-and-cancellation',
		'workflow-zero-value-unset-policy-and-closed-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'state-workflow-steps'
		test:     'tools.drift.tests.state_workflow_steps_drift_test#test_state_workflow_steps_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_wf_steps_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
