module main

import base.clock
import base.context as bctx
import base.errors
import drift_v
import os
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
		'wf_ckpt_config_manual' {
			mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			bad_unset := workflow.CheckpointConfig{
				policy: .unset
			}
			if _ := bad_unset.validate() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bad_fixed := workflow.CheckpointConfig{
				policy:           .fixed_interval
				interval_records: 0
			}
			if _ := bad_fixed.validate() {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bad_ad := workflow.CheckpointConfig{
				policy:                .adaptive_cost
				cost_ratio_bps:        10_000
				record_overhead_bytes: 128
				min_records_between:   8
				max_records_between:   4
			}
			if _ := bad_ad.validate() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			cfg := wfd_cfg(mono, 1)
			mut r := workflow.start_memory(cfg)!
			defer {
				r.destroy()
			}
			j_before = i64(r.journal_size_bytes())
			mc := r.maybe_checkpoint()!
			j_after = i64(r.journal_size_bytes())
			st := r.checkpoint_stats()
			int_out = i64(st.checkpoints_completed)
			bool_out = cfg.checkpoint.policy == .manual && st.policy == .manual
			bool_sec = mc.status == .not_needed && st.last_checkpoint_seq == 0
		}
		'wf_adaptive_parity' {
			n_steps := int(ctx.when_int(case_id, 'int_arg')!)
			mut clk_m := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
			defer {
				clk_m.destroy()
			}
			mono_m := clk_m.monotonic_source()!
			cfg_m := wfd_cfg(mono_m, 1)
			mut rm := workflow.start_memory(cfg_m)!
			defer {
				rm.destroy()
			}

			mut clk_a := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
			defer {
				clk_a.destroy()
			}
			mono_a := clk_a.monotonic_source()!
			cfg_a := workflow.RunConfig{
				...wfd_cfg(mono_a, 1)
				checkpoint: workflow.CheckpointConfig{
					policy:                   .adaptive_cost
					compact_after_checkpoint: true
					cost_ratio_bps:           10_000
					record_overhead_bytes:    128
					min_records_between:      4
				}
			}
			mut ra := workflow.start_memory(cfg_a)!
			j_before = i64(ra.journal_size_bytes())
			mut bctx_bg := bctx.background()
			mut wc_m := &WfDurableCtx{}
			mut wc_a := &WfDurableCtx{}
			defer {
				unsafe {
					free(wc_m)
					free(wc_a)
				}
			}
			for i in 0 .. n_steps {
				inp := [u8(i & 0xff), u8((i * 7 + 3) & 0xff), u8(`p`)]
				key := 'ak-${i}'
				spec := workflow.StepSpec{
					step_name:       'work'
					idempotency_key: key
					idempotency:     .deduplicated_key
					effect_id:       u64(i + 1)
					input:           inp
					retry_match:     .never_retry
				}
				mut om := rm.execute_step(mut bctx_bg, spec, wfd_step_cb, voidptr(wc_m))!
				om.destroy()
				mut oa := ra.execute_step(mut bctx_bg, spec, wfd_step_cb, voidptr(wc_a))!
				oa.destroy()
				unsafe {
					inp.free()
					key.free()
				}
			}
			st_a := ra.checkpoint_stats()
			bool_sec = st_a.checkpoints_completed >= 1 && st_a.compactions_completed >= 1
				&& st_a.last_checkpoint_seq > 0
			j_after = i64(ra.journal_size_bytes()) + i64(st_a.total_snapshot_bytes_written)

			mut raw := []u8{len: int(ra.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := ra.copy_journal_bytes_into(mut raw)!
			ra.destroy()

			mut ra2 := workflow.resume_memory_from_bytes(raw[..n], cfg_a)!
			defer {
				ra2.destroy()
			}
			mut all_match := ra2.stats().steps_succeeded == rm.stats().steps_succeeded
			for i in 0 .. n_steps {
				key := 'ak-${i}'
				r_m := rm.step_receipt(key) or {
					all_match = false
					unsafe { key.free() }
					break
				}
				r_a := ra2.step_receipt(key) or {
					all_match = false
					unsafe { key.free() }
					break
				}
				if r_m.status != r_a.status || r_m.attempt != r_a.attempt
					|| r_m.effect_id != r_a.effect_id || r_m.error_code != r_a.error_code
					|| r_m.result_payload.len != r_a.result_payload.len {
					all_match = false
				} else {
					for bi in 0 .. r_m.result_payload.len {
						if r_m.result_payload[bi] != r_a.result_payload[bi] {
							all_match = false
						}
					}
				}
				unsafe { key.free() }
			}
			bool_out = all_match && wc_a.calls == n_steps && wc_m.calls == n_steps
			int_out = i64(ra2.stats().steps_succeeded)
			text_out = 'adaptive-parity'.clone()
		}
		'wf_ckpt_fault_isol' {
			tmp_dir := os.temp_dir()
			path := '${tmp_dir}${os.path_separator}state_drift_ckpt_sync_fault.wfj'
			unsafe { tmp_dir.free() }
			if os.exists(path) {
				os.rm(path)!
			}
			defer {
				if os.exists(path) {
					os.rm(path) or { errors.destroy_error(err) }
				}
				unsafe { path.free() }
			}
			mut clk := clock.new_manual_clock(clock.now_utc(), 5000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg := workflow.RunConfig{
				...wfd_cfg(mono, 1)
				journal:    journal.JournalConfig{
					durability:       .fsync_data
					checksum:         .crc32c
					recovery:         .strict_fail
					max_record_bytes: 8192
					max_total_bytes:  65536
				}
				checkpoint: workflow.CheckpointConfig{
					policy:                   .adaptive_cost
					compact_after_checkpoint: true
					cost_ratio_bps:           10_000
					record_overhead_bytes:    256
					min_records_between:      2
				}
			}
			mut r := workflow.start_file(path, cfg)!
			j_before = i64(r.journal_size_bytes())
			// Sync ops: 1=step_dispatched, 2=step_completed, 3=snapshot()!
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_sync_error
				lifetime:  .one_shot
				after_ops: 3
			})!
			mut bctx_bg := bctx.background()
			mut wc := &WfDurableCtx{}
			defer {
				unsafe { free(wc) }
			}
			inp := 'committed'.bytes()
			defer {
				unsafe { inp.free() }
			}
			spec := workflow.StepSpec{
				step_name:       'charge'
				idempotency_key: 'k-sync-1'
				idempotency:     .non_idempotent
				input:           inp
				retry_match:     .never_retry
			}
			mut o1 := r.execute_step(mut bctx_bg, spec, wfd_step_cb, voidptr(wc))!
			j_after = i64(r.journal_size_bytes())
			st := r.checkpoint_stats()
			int_sec = i64(o1.checkpoint.error_code)
			int_tert = i64(st.records_since_checkpoint)
			bool_out = o1.disposition == .executed && o1.checkpoint.status == .failed
				&& st.last_checkpoint_seq == 0 && st.checkpoints_failed == 1
				&& r.status() == .running
			o1.destroy()
			// Replay on live fenced handle must return .replayed with 0 extra calls,
			// while a NEW step append fails pre-dispatch (70111) with 0 extra calls!
			mut o1_live := r.execute_step(mut bctx_bg, spec, wfd_step_cb, voidptr(wc))!
			live_rep := o1_live.replayed
			o1_live.destroy()
			mut fenced_err := 0
			if mut o_bad := r.execute_step(mut bctx_bg, workflow.StepSpec{
				step_name:       'after'
				idempotency_key: 'k-after-fence'
				idempotency:     .non_idempotent
				input:           inp
				retry_match:     .never_retry
			}, wfd_step_cb, voidptr(wc)) {
				o_bad.destroy()
			} else {
				fenced_err = errors.code_of(err)
				errors.destroy_error(err)
			}
			r.destroy()

			mut r2 := workflow.resume_file(path, cfg)!
			defer {
				r2.destroy()
			}
			mut o1_f := r2.execute_step(mut bctx_bg, spec, wfd_step_cb, voidptr(wc))!
			defer {
				o1_f.destroy()
			}
			bool_sec = live_rep && fenced_err == workflow.err_io_failed && o1_f.replayed
				&& r2.status() == .running
			int_out = i64(wc.calls)
			text_out = o1_f.payload_view().bytestr()
		}
		'wf_compact_fault_fixed' {
			fix_interval := u64(ctx.when_int(case_id, 'int_limit')!)
			mut clk := clock.new_manual_clock(clock.now_utc(), 5000)!
			defer {
				clk.destroy()
			}
			mono := clk.monotonic_source()!
			cfg_ad := workflow.RunConfig{
				...wfd_cfg(mono, 1)
				checkpoint: workflow.CheckpointConfig{
					policy:                   .adaptive_cost
					compact_after_checkpoint: true
					cost_ratio_bps:           10_000
					record_overhead_bytes:    256
					min_records_between:      2
				}
			}
			mut r := workflow.start_memory(cfg_ad)!
			defer {
				r.destroy()
			}
			j_before = i64(r.journal_size_bytes())
			// Write ops: 1=disp, 2=comp, 3=snap, 4=compact!
			r.set_journal_fault(pages.FaultSpec{
				kind:      .io_write_error
				lifetime:  .one_shot
				after_ops: 4
			})!
			mut bctx_bg := bctx.background()
			mut wc := &WfDurableCtx{}
			defer {
				unsafe { free(wc) }
			}
			inp := [u8(`f`), `x`]
			defer {
				unsafe { inp.free() }
			}
			mut o1 := r.execute_step(mut bctx_bg, workflow.StepSpec{
				step_name:       's1'
				idempotency_key: 'kc-1'
				idempotency:     .deduplicated_key
				input:           inp
				retry_match:     .never_retry
			}, wfd_step_cb, voidptr(wc))!
			st_c := r.checkpoint_stats()
			int_sec = i64(o1.checkpoint.error_code)
			bool_out = o1.disposition == .executed && o1.checkpoint.status == .compact_failed
				&& o1.checkpoint.checkpoint_seq > 0
				&& st_c.last_checkpoint_seq == o1.checkpoint.checkpoint_seq
				&& st_c.records_since_checkpoint == 0 && st_c.compactions_failed == 1
			o1.destroy()
			j_after = i64(r.journal_size_bytes())

			// Part B: fixed_interval cadence + reopen continuity.
			cfg_fix := workflow.RunConfig{
				...wfd_cfg(mono, 1)
				checkpoint: workflow.CheckpointConfig{
					policy:                   .fixed_interval
					compact_after_checkpoint: true
					interval_records:         fix_interval
				}
			}
			mut rf := workflow.start_memory(cfg_fix)!
			for i in 0 .. 4 {
				key := 'fk-${i}'
				mut of := rf.execute_step(mut bctx_bg, workflow.StepSpec{
					step_name:       'sf'
					idempotency_key: key
					idempotency:     .deduplicated_key
					input:           inp
					retry_match:     .never_retry
				}, wfd_step_cb, voidptr(wc))!
				of.destroy()
				unsafe { key.free() }
			}
			st_f := rf.checkpoint_stats()
			int_out = i64(st_f.checkpoints_completed)
			mut raw := []u8{len: int(rf.journal_size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			n := rf.copy_journal_bytes_into(mut raw)!
			rf.destroy()
			mut rf2 := workflow.resume_memory_from_bytes(raw[..n], cfg_fix)!
			defer {
				rf2.destroy()
			}
			bool_sec = rf2.stats().steps_succeeded == 4
				&& rf2.checkpoint_stats().last_checkpoint_seq == st_f.last_checkpoint_seq
			text_out = 'fixed-ok'.clone()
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
		'workflow-checkpoint-policy-config-validation-and-manual-zero-drift',
		'workflow-adaptive-cost-checkpoint-compaction-and-reopen-parity',
		'workflow-post-commit-checkpoint-fault-preserves-committed-step',
		'workflow-adaptive-snapshot-ok-compact-fault-and-fixed-interval',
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
