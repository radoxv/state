module workflow

import base.clock
import base.context as bctx
import base.errors
import os
import state
import storage.journal
import storage.pages
import tasks.resilience

struct CkptTestCtx {
mut:
	calls        int
	fail_budget  int
	comp_calls   int
	comp_fail_k  string
	comp_log     []string
	payload_base u8
}

fn ckpt_step_fn(mut ctx bctx.Context, att StepAttempt, ud voidptr) !StepResult {
	ctx.check()!
	mut tc := unsafe { &CkptTestCtx(ud) }
	tc.calls++
	if tc.fail_budget > 0 {
		tc.fail_budget--
		return errors.new_literal(9400, .unavailable, 'transient step fault')
	}
	mut out := []u8{len: att.input.len + 2, cap: att.input.len + 2}
	defer {
		unsafe { out.free() }
	}
	for i in 0 .. att.input.len {
		out[i] = att.input[i] ^ u8(0x3c) ^ tc.payload_base
	}
	out[att.input.len] = u8(att.attempt & u32(0xff))
	out[att.input.len + 1] = u8(att.step_name.len & 0xff)
	return step_result_from_bytes(out)
}

fn ckpt_comp_fn(mut ctx bctx.Context, key string, target string, payload []u8, ud voidptr) ! {
	ctx.check()!
	_ = target
	_ = payload
	mut tc := unsafe { &CkptTestCtx(ud) }
	if tc.comp_fail_k != '' && key == tc.comp_fail_k {
		tc.comp_fail_k = ''
		return errors.new_literal(9401, .unavailable, 'transient comp fault')
	}
	tc.comp_calls++
	tc.comp_log << key.clone()
}

fn ckpt_make_cfg(mono bctx.MonotonicClockRef, dur pages.DurabilityMode, rec journal.RecoveryMode, unc UncertainRecoveryPolicy, ckpt CheckpointConfig, max_rec u64, max_tot u64) RunConfig {
	return RunConfig{
		run_id:            'ckpt-run-1'
		workflow_name:     'ckpt-wf'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  unc
		clock:             mono
		journal:           journal.JournalConfig{
			durability:       dur
			checksum:         .crc32c
			recovery:         rec
			max_record_bytes: max_rec
			max_total_bytes:  max_tot
		}
		checkpoint:        ckpt
		max_steps:         64
		max_timers:        64
		max_compensations: 32
		max_id_bytes:      64
		max_payload_bytes: 512
	}
}

fn ckpt_temp_path(tag string) string {
	tmp := os.temp_dir()
	defer {
		unsafe { tmp.free() }
	}
	return '${tmp}${os.path_separator}state_w9_ckpt_${tag}.wfj'
}

fn test_checkpoint_config_validation_and_manual_zero_drift() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!

	// .unset policy fails closed.
	bad_unset := CheckpointConfig{
		policy: .unset
	}
	if _ := bad_unset.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// .manual rejects automatic knobs.
	bad_manual_1 := CheckpointConfig{
		policy:                   .manual
		compact_after_checkpoint: true
	}
	if _ := bad_manual_1.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_manual_2 := CheckpointConfig{
		policy:         .manual
		cost_ratio_bps: 10_000
	}
	if _ := bad_manual_2.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// .fixed_interval requires interval_records > 0 and rejects adaptive knobs.
	bad_fixed_0 := CheckpointConfig{
		policy:           .fixed_interval
		interval_records: 0
	}
	if _ := bad_fixed_0.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_fixed_mix := CheckpointConfig{
		policy:           .fixed_interval
		interval_records: 10
		cost_ratio_bps:   10_000
	}
	if _ := bad_fixed_mix.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// .adaptive_cost requires cost_ratio_bps, record_overhead_bytes, min_records_between > 0,
	// rejects interval_records != 0 and max_records_between < min_records_between.
	bad_ad_1 := CheckpointConfig{
		policy:                .adaptive_cost
		cost_ratio_bps:        0
		record_overhead_bytes: 128
		min_records_between:   4
	}
	if _ := bad_ad_1.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_ad_2 := CheckpointConfig{
		policy:                .adaptive_cost
		cost_ratio_bps:        10_000
		record_overhead_bytes: 0
		min_records_between:   4
	}
	if _ := bad_ad_2.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_ad_3 := CheckpointConfig{
		policy:                .adaptive_cost
		cost_ratio_bps:        10_000
		record_overhead_bytes: 128
		min_records_between:   0
	}
	if _ := bad_ad_3.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_ad_4 := CheckpointConfig{
		policy:                .adaptive_cost
		cost_ratio_bps:        10_000
		record_overhead_bytes: 128
		min_records_between:   10
		max_records_between:   5
	}
	if _ := bad_ad_4.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_ad_5 := CheckpointConfig{
		policy:                .adaptive_cost
		interval_records:      4
		cost_ratio_bps:        10_000
		record_overhead_bytes: 128
		min_records_between:   4
	}
	if _ := bad_ad_5.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Default RunConfig omits checkpoint -> inherits .manual with 0 drift.
	default_cfg := RunConfig{
		run_id:            'default-manual'
		workflow_name:     'wf-manual'
		schema_version:    1
		clock_epoch:       1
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
	default_cfg.validate()!
	assert default_cfg.checkpoint.policy == .manual

	mut r := start_memory(default_cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut tc := CkptTestCtx{}
	inp := [u8(`x`), `y`]
	defer {
		unsafe { inp.free() }
	}
	mut out := r.execute_step(mut ctx, StepSpec{
		step_name:       'step1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		out.destroy()
	}
	assert out.disposition == .executed
	assert out.checkpoint.status == .not_needed
	mc := r.maybe_checkpoint()!
	assert mc.status == .not_needed
	st := r.checkpoint_stats()
	assert st.policy == .manual
	assert st.checkpoints_completed == 0
	assert st.last_checkpoint_seq == 0
	assert st.records_since_checkpoint == 3

	// Uninitialized and closed maybe_checkpoint fail closed.
	mut zr := Run{}
	defer {
		zr.destroy()
	}
	if _ := zr.maybe_checkpoint() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	r.close()!
	if _ := r.maybe_checkpoint() {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
}

fn test_checkpoint_math_and_exact_wfs1_size_parity() ! {
	assert mul_div_ceil_bps(0, 10_000) == 0
	assert mul_div_ceil_bps(100, 0) == 0
	assert mul_div_ceil_bps(1000, 10_000) == 1000
	assert mul_div_ceil_bps(1001, 10_000) == 1001
	assert mul_div_ceil_bps(1, 1) == 1
	assert mul_div_ceil_bps(10_001, 5_000) == 5001
	assert mul_div_ceil_bps(max_u64, 20_000) == max_u64

	assert isqrt_two_prod_u64(0, 100) == 0
	assert isqrt_two_prod_u64(1, 2) == 2
	assert isqrt_two_prod_u64(50, 100) == 100
	assert isqrt_two_prod_u64(1000, 500) == 1000
	assert isqrt_two_prod_u64(u64(1) << 32, u64(1) << 31) == (u64(1) << 32)
	assert isqrt_two_prod_u64(max_u64, max_u64) == max_u64

	// Exact byte-for-byte WFS1 size accounting parity across all mutations + reopen.
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, CheckpointConfig{
		policy: .manual
	}, 32768, 262144)
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut tc := CkptTestCtx{}

	verify_exact := fn (run_ref &Run, c RunConfig) ! {
		est := run_ref.wfs1_encoded_size()
		mut buf := []u8{len: int(c.journal.max_record_bytes), cap: int(c.journal.max_record_bytes)}
		defer {
			unsafe { buf.free() }
		}
		actual := encode_wfs1_into(mut buf, c, run_ref)!
		assert est == u64(actual)
	}

	verify_exact(&r, cfg)!

	// Add steps with varying payload sizes including > 127 bytes (2-byte uvarint length!).
	mut big_in := []u8{len: 160, cap: 160}
	defer {
		unsafe { big_in.free() }
	}
	for i in 0 .. 160 {
		big_in[i] = u8(i & 0xff)
	}
	mut out1 := r.execute_step(mut ctx, StepSpec{
		step_name:       'big-step'
		idempotency_key: 'k-big'
		idempotency:     .deduplicated_key
		input:           big_in
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	out1.destroy()
	verify_exact(&r, cfg)!

	// Schedule timer and register compensation.
	_ = r.schedule_timer(mut ctx, 'tm-1', u64(5000))!
	verify_exact(&r, cfg)!
	comp_p := [u8(`c`), `1`, `2`]
	defer {
		unsafe { comp_p.free() }
	}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'cmp-1'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         comp_p
	})!
	verify_exact(&r, cfg)!

	// Trigger a crash-after-dispatch and reconcile with a larger payload.
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	small_in := [u8(`a`)]
	defer {
		unsafe { small_in.free() }
	}
	if mut o := r.execute_step(mut ctx, StepSpec{
		step_name:       'unc-step'
		idempotency_key: 'k-unc'
		idempotency:     .non_idempotent
		input:           small_in
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	verify_exact(&r, cfg)!
	r.reconcile_step(mut ctx, 'k-unc', .succeeded, 0, big_in)!
	verify_exact(&r, cfg)!

	// Checkpoint, complete with output, reopen and verify parity again.
	_ = r.checkpoint()!
	verify_exact(&r, cfg)!
	r.complete(mut ctx, big_in)!
	verify_exact(&r, cfg)!

	mut raw := []u8{len: int(r.journal_size_bytes()), cap: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	verify_exact(&r2, cfg)!
}

fn test_post_commit_checkpoint_fault_isolation_memory() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	ad_cfg := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           10_000
		record_overhead_bytes:    256
		min_records_between:      2
	}
	cfg := ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, ad_cfg, 16384,
		131072)

	// (a) io_write_error on post-commit snapshot MUST NOT fail or roll back committed step.
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut tc := CkptTestCtx{}
	inp := [u8(`p`), `a`, `y`]
	defer {
		unsafe { inp.free() }
	}
	// Next 3 write ops: 1=step_dispatched, 2=step_completed, 3=snapshot()!
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 3
	})!
	spec1 := StepSpec{
		step_name:       'charge'
		idempotency_key: 'k-1'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}
	mut o1 := r.execute_step(mut ctx, spec1, ckpt_step_fn, voidptr(&tc))!
	defer {
		o1.destroy()
	}
	assert o1.disposition == .executed && !o1.replayed && o1.payload_view().len == 5
	assert o1.checkpoint.status == .failed
	assert o1.checkpoint.error_code == err_io_failed
	assert o1.checkpoint.checkpoint_seq == 0
	assert tc.calls == 1
	assert r.status() == .running
	rcpt := r.step_receipt('k-1') or {
		assert false
		return
	}
	assert rcpt.status == .succeeded
	st1 := r.checkpoint_stats()
	assert st1.last_checkpoint_seq == 0
	assert st1.records_since_checkpoint == 3
	assert st1.checkpoints_completed == 0
	assert st1.checkpoints_failed == 1

	// Re-calling same key MUST replay with 0 StepFn invocations.
	mut o1_rep := r.execute_step(mut ctx, spec1, ckpt_step_fn, voidptr(&tc))!
	defer {
		o1_rep.destroy()
	}
	assert o1_rep.disposition == .replayed && o1_rep.replayed
	assert o1_rep.checkpoint.status == .not_needed
	assert tc.calls == 1

	// Reopening from journal bytes recovers committed step as .succeeded with 0 extra calls.
	mut raw := []u8{len: int(r.journal_size_bytes()), cap: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r_reopen := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r_reopen.destroy()
	}
	assert r_reopen.status() == .running
	mut o1_reopen := r_reopen.execute_step(mut ctx, spec1, ckpt_step_fn, voidptr(&tc))!
	defer {
		o1_reopen.destroy()
	}
	assert o1_reopen.disposition == .replayed && o1_reopen.replayed
	assert bytes_equal_wf(o1_reopen.payload_view(), o1.payload_view())
	assert tc.calls == 1

	// Now transient fault cleared: next step commits AND snapshot+compact succeeds!
	// (b) Inject fault on compact() (write op 4: 1=disp, 2=comp, 3=snap, 4=compact).
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 4
	})!
	mut o2 := r.execute_step(mut ctx, StepSpec{
		step_name:       'ship'
		idempotency_key: 'k-2'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		o2.destroy()
	}
	assert o2.disposition == .executed
	assert o2.checkpoint.status == .compact_failed
	assert o2.checkpoint.error_code == err_io_failed
	assert o2.checkpoint.checkpoint_seq > 0
	st2 := r.checkpoint_stats()
	assert st2.last_checkpoint_seq == o2.checkpoint.checkpoint_seq
	assert st2.records_since_checkpoint == 0
	assert st2.checkpoints_completed == 1
	assert st2.compactions_failed == 1
	assert st2.compactions_completed == 0

	// (c) Real max_record_bytes overflow on WFS1 snapshot fails maintenance cleanly without harming step.
	tight_cfg := ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, CheckpointConfig{
		policy:                .adaptive_cost
		cost_ratio_bps:        5_000
		record_overhead_bytes: 512
		min_records_between:   2
	}, 768, 65536)
	mut r_tight := start_memory(tight_cfg)!
	defer {
		r_tight.destroy()
	}
	mut big_p := []u8{len: 400, cap: 400}
	defer {
		unsafe { big_p.free() }
	}
	mut ot1 := r_tight.execute_step(mut ctx, StepSpec{
		step_name:       'b1'
		idempotency_key: 'kb-1'
		idempotency:     .non_idempotent
		input:           big_p
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		ot1.destroy()
	}
	assert ot1.disposition == .executed
	assert ot1.checkpoint.status == .failed
	assert ot1.checkpoint.error_code == err_limit_exceeded
	assert r_tight.status() == .running
	assert r_tight.checkpoint_stats().last_checkpoint_seq == 0
	assert r_tight.checkpoint_stats().records_since_checkpoint == 3
}

fn test_post_commit_checkpoint_sync_and_torn_fault_file_backed() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 2_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	ad_cfg := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           10_000
		record_overhead_bytes:    256
		min_records_between:      2
	}

	// (a) File-backed .fsync_data: io_sync_error on post-commit snapshot() sync!
	path_sync := ckpt_temp_path('sync_fault')
	if os.exists(path_sync) {
		os.rm(path_sync)!
	}
	defer {
		if os.exists(path_sync) {
			os.rm(path_sync) or { errors.destroy_error(err) }
		}
		unsafe { path_sync.free() }
	}
	cfg_sync := ckpt_make_cfg(mono, .fsync_data, .strict_fail, .mark_uncertain, ad_cfg,
		16384, 131072)
	mut rf := start_file(path_sync, cfg_sync)!
	mut ctx := bctx.background()
	mut tc := CkptTestCtx{}
	inp := [u8(`s`), `y`, `n`, `c`]
	defer {
		unsafe { inp.free() }
	}
	// Under .fsync_data, sync ops after start_file: 1=step_dispatched, 2=step_completed, 3=snapshot()!
	rf.set_journal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 3
	})!
	spec_s := StepSpec{
		step_name:       'debit'
		idempotency_key: 'k-debit'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}
	mut os1 := rf.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc))!
	assert os1.disposition == .executed && !os1.replayed
	assert os1.checkpoint.status == .failed
	assert os1.checkpoint.error_code == err_io_failed
	assert os1.checkpoint.checkpoint_seq == 0
	assert tc.calls == 1
	assert rf.status() == .running
	assert rf.journal_synced_seq() == rf.journal_last_seq()
	st_s := rf.checkpoint_stats()
	assert st_s.last_checkpoint_seq == 0
	assert st_s.records_since_checkpoint == 3
	assert st_s.checkpoints_failed == 1
	rc_s := rf.step_receipt('k-debit') or {
		os1.destroy()
		rf.destroy()
		assert false
		return
	}
	assert rc_s.status == .succeeded

	// Same key replays on live fenced handle with 0 StepFn calls.
	mut os1_rep := rf.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc))!
	assert os1_rep.disposition == .replayed && os1_rep.replayed
	assert tc.calls == 1
	os1_rep.destroy()

	// New key on fenced handle fails pre-dispatch (0 StepFn calls).
	if mut bad := rf.execute_step(mut ctx, StepSpec{
		step_name:       'after'
		idempotency_key: 'k-after'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc)) {
		bad.destroy()
		os1.destroy()
		rf.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert tc.calls == 1
	rf.destroy()

	// Reopen via resume_file: committed step is .succeeded, 0 re-execution, next step runs cleanly!
	mut rf2 := resume_file(path_sync, cfg_sync)!
	defer {
		rf2.destroy()
	}
	assert rf2.status() == .running
	mut os1_f2 := rf2.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc))!
	defer {
		os1_f2.destroy()
	}
	assert os1_f2.disposition == .replayed && os1_f2.replayed
	assert bytes_equal_wf(os1_f2.payload_view(), os1.payload_view())
	assert tc.calls == 1
	os1.destroy()

	mut os2 := rf2.execute_step(mut ctx, StepSpec{
		step_name:       'after'
		idempotency_key: 'k-after'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		os2.destroy()
	}
	assert os2.disposition == .executed && tc.calls == 2

	// (b) File-backed .fsync_data with torn_write on post-commit snapshot() + .truncate_corrupt_tail.
	path_torn := ckpt_temp_path('torn_snap')
	if os.exists(path_torn) {
		os.rm(path_torn)!
	}
	defer {
		if os.exists(path_torn) {
			os.rm(path_torn) or { errors.destroy_error(err) }
		}
		unsafe { path_torn.free() }
	}
	cfg_torn := ckpt_make_cfg(mono, .fsync_data, .truncate_corrupt_tail, .mark_uncertain,
		ad_cfg, 16384, 131072)
	mut rt := start_file(path_torn, cfg_torn)!
	rt.set_journal_fault(pages.FaultSpec{
		kind:       .torn_write
		lifetime:   .one_shot
		after_ops:  3
		torn_bytes: 19
	})!
	mut tc_t := CkptTestCtx{}
	mut ot := rt.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc_t))!
	assert ot.disposition == .executed
	assert ot.checkpoint.status == .failed
	assert ot.checkpoint.error_code == err_io_failed
	assert tc_t.calls == 1
	rt.destroy()

	mut rt2 := resume_file(path_torn, cfg_torn)!
	defer {
		rt2.destroy()
	}
	mut ot_rep := rt2.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc_t))!
	defer {
		ot_rep.destroy()
	}
	assert ot_rep.disposition == .replayed && ot_rep.replayed
	assert bytes_equal_wf(ot_rep.payload_view(), ot.payload_view())
	assert tc_t.calls == 1
	ot.destroy()

	// (c) File-backed .fsync_data: io_sync_error on post-commit compact() leaves snapshot durable & run unfenced!
	path_cmp := ckpt_temp_path('compact_sync_fault')
	if os.exists(path_cmp) {
		os.rm(path_cmp)!
	}
	defer {
		if os.exists(path_cmp) {
			os.rm(path_cmp) or { errors.destroy_error(err) }
		}
		unsafe { path_cmp.free() }
	}
	mut rc := start_file(path_cmp, cfg_sync)!
	defer {
		rc.destroy()
	}
	// Sync ops: 1=disp, 2=comp, 3=snap, 4=compact temp file sync!
	rc.set_journal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 4
	})!
	mut tc_c := CkptTestCtx{}
	mut oc1 := rc.execute_step(mut ctx, spec_s, ckpt_step_fn, voidptr(&tc_c))!
	defer {
		oc1.destroy()
	}
	assert oc1.disposition == .executed
	assert oc1.checkpoint.status == .compact_failed
	assert oc1.checkpoint.error_code == err_io_failed
	assert oc1.checkpoint.checkpoint_seq > 0
	assert rc.checkpoint_stats().last_checkpoint_seq == oc1.checkpoint.checkpoint_seq
	assert rc.checkpoint_stats().records_since_checkpoint == 0
	assert rc.checkpoint_stats().compactions_failed == 1
	// Live handle stays unfenced and executes another step!
	mut oc2 := rc.execute_step(mut ctx, StepSpec{
		step_name:       'next'
		idempotency_key: 'k-next'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc_c))!
	defer {
		oc2.destroy()
	}
	assert oc2.disposition == .executed && tc_c.calls == 2
}

struct DiffOracleSummary {
mut:
	final_status       RunStatus
	final_output       []u8
	step_calls         int
	comp_calls         int
	fired_timers       []string
	comp_order         []string
	step_statuses      []state.ReceiptStatus
	step_attempts      []u32
	step_payloads      [][]u8
	timer_statuses     []TimerStatus
	has_next_due       bool
	next_due_ns        u64
	checkpoints_done   u64
	checkpoints_failed u64
	records_tail       u64
}

fn (mut s DiffOracleSummary) destroy() {
	unsafe {
		if s.final_output.cap > 0 {
			s.final_output.free()
		}
		if s.fired_timers.cap > 0 {
			s.fired_timers.free()
		}
		if s.comp_order.cap > 0 {
			s.comp_order.free()
		}
		if s.step_statuses.cap > 0 {
			s.step_statuses.free()
		}
		if s.step_attempts.cap > 0 {
			s.step_attempts.free()
		}
		for i in 0 .. s.step_payloads.len {
			if s.step_payloads[i].cap > 0 {
				s.step_payloads[i].free()
			}
		}
		if s.step_payloads.cap > 0 {
			s.step_payloads.free()
		}
		if s.timer_statuses.cap > 0 {
			s.timer_statuses.free()
		}
	}
	s = DiffOracleSummary{}
}

fn poll_and_append_fired(mut rp &Run, mut ctx bctx.Context, mut fired_all []string) ! {
	mut rep_box := &TimerPollReport{}
	got := rp.poll_timers(mut ctx) or {
		unsafe { free(rep_box) }
		return err
	}
	unsafe {
		*rep_box = got
	}
	defer {
		rep_box.destroy()
		unsafe { free(rep_box) }
	}
	for ti in 0 .. rep_box.fired_count {
		fid := rep_box.fired_id_at(ti)!
		if fid != '' {
			fired_all << fid.clone()
		}
	}
}

fn run_diff_phase1_step(mut rp &Run, mut ctx bctx.Context, tc &CkptTestCtx, i int) ! {
	plen := (i * 19 + 5) % 97
	mut inp := []u8{len: plen, cap: plen}
	defer {
		unsafe {
			if inp.cap > 0 {
				inp.free()
			}
		}
	}
	for b in 0 .. plen {
		inp[b] = u8((i * 31 + b * 7) & 0xff)
	}
	key := 'st-${i}'
	defer {
		unsafe { key.free() }
	}
	name := 'op-${i % 4}'
	defer {
		unsafe { name.free() }
	}
	mut out := rp.execute_step(mut ctx, StepSpec{
		step_name:       name
		idempotency_key: key
		idempotency:     .deduplicated_key
		effect_id:       u64(i + 1)
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(tc))!
	defer {
		out.destroy()
	}
	assert out.disposition == .executed
}

fn collect_diff_step_receipt(rp &Run, i int, mut step_statuses []state.ReceiptStatus, mut step_attempts []u32, mut step_payloads [][]u8) {
	key := 'st-${i}'
	defer {
		unsafe { key.free() }
	}
	rv := rp.step_receipt(key) or {
		assert false
		return
	}
	step_statuses << rv.status
	step_attempts << rv.attempt
	step_payloads << clone_bytes_wf(rv.result_payload)
}

fn reopen_run_ptr(mut rp &Run, cfg RunConfig, use_file bool, path string) ! {
	if use_file {
		rp.destroy()
		next := resume_file(path, cfg)!
		unsafe {
			*rp = next
		}
		return
	}
	sz := int(rp.journal_size_bytes())
	mut raw_b := []u8{len: sz, cap: sz}
	defer {
		unsafe { raw_b.free() }
	}
	nb := rp.copy_journal_bytes_into(mut raw_b)!
	rp.destroy()
	next := resume_memory_from_bytes(raw_b[..nb], cfg)!
	unsafe {
		*rp = next
	}
}

fn run_differential_scenario(tag string, ckpt CheckpointConfig, use_file bool, mut clk clock.ManualClock, mono bctx.MonotonicClockRef) !DiffOracleSummary {
	path := ckpt_temp_path(tag)
	if use_file && os.exists(path) {
		os.rm(path)!
	}
	defer {
		if use_file && os.exists(path) {
			os.rm(path) or { errors.destroy_error(err) }
		}
		unsafe { path.free() }
	}

	dur := if use_file { pages.DurabilityMode.fsync_data } else { pages.DurabilityMode.memory_only }
	cfg := ckpt_make_cfg(mono, dur, .strict_fail, .retry_if_deduplicated, ckpt, 65536,
		524288)
	mut rp := &Run{}
	if use_file {
		init_r := start_file(path, cfg)!
		unsafe {
			*rp = init_r
		}
	} else {
		init_r := start_memory(cfg)!
		unsafe {
			*rp = init_r
		}
	}
	mut ctx := bctx.background()
	mut tc := &CkptTestCtx{
		comp_log:     []string{cap: 8}
		payload_base: u8(0x11)
	}

	mut fired_all := []string{cap: 16}
	mut fired_owned := true
	defer {
		if fired_owned {
			unsafe {
				if fired_all.cap > 0 {
					fired_all.free()
				}
			}
		}
	}

	retry_pol := resilience.RetryPolicy{
		max_attempts:  4
		base_delay_ns: 1_000
		max_delay_ns:  8_000
		backoff:       .exponential
		jitter:        .full
		seed:          77
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}

	// Phase 1: 16 normal steps with variable payloads + periodic crash-reopen.
	for i in 0 .. 16 {
		run_diff_phase1_step(mut rp, mut ctx, tc, i)!
		if i == 4 || i == 11 {
			reopen_run_ptr(mut rp, cfg, use_file, path)!
		}
	}

	// Phase 2: Retryable step that fails once, crashes mid-dispatch on attempt 2,
	// reopens (testing has_rng_state parity across WFS1!), then succeeds on attempt 3!
	ret_in := [u8(`r`), `e`, `t`, `1`]
	defer {
		unsafe { ret_in.free() }
	}
	ret_spec := StepSpec{
		step_name:       'flaky'
		idempotency_key: 'st-retry'
		idempotency:     .deduplicated_key
		effect_id:       100
		input:           ret_in
		retry:           retry_pol
		retry_match:     .retry_transient_categories
	}
	tc.fail_budget = 1
	mut or1 := rp.execute_step(mut ctx, ret_spec, ckpt_step_fn, voidptr(tc))!
	assert or1.disposition == .scheduled_retry
	due_r1 := or1.next_retry_at_ns
	or1.destroy()
	now1 := mono.now_ns()
	if due_r1 > now1 {
		clk.advance(due_r1 - now1)!
	}
	// Crash after attempt 2 dispatch (fail write #2 = step_completed / step_failed_retryable).
	rp.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	tc.fail_budget = 1
	if mut or2 := rp.execute_step(mut ctx, ret_spec, ckpt_step_fn, voidptr(tc)) {
		or2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	reopen_run_ptr(mut rp, cfg, use_file, path)!
	// Attempt 3 fails retryably -> deterministic backoff depends on preserved rng_state!
	tc.fail_budget = 1
	mut or3 := rp.execute_step(mut ctx, ret_spec, ckpt_step_fn, voidptr(tc))!
	assert or3.disposition == .scheduled_retry && or3.attempt == 3
	due_r3 := or3.next_retry_at_ns
	or3.destroy()
	now3 := mono.now_ns()
	if due_r3 > now3 {
		clk.advance(due_r3 - now3)!
	}
	// Attempt 4 succeeds!
	mut or4 := rp.execute_step(mut ctx, ret_spec, ckpt_step_fn, voidptr(tc))!
	assert or4.disposition == .executed && or4.attempt == 4
	or4.destroy()

	// Phase 3: Non-idempotent step crashes after dispatch -> .uncertain -> reopen -> reconcile!
	ni_in := [u8(`n`), `i`]
	defer {
		unsafe { ni_in.free() }
	}
	rp.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut oni := rp.execute_step(mut ctx, StepSpec{
		step_name:       'wire'
		idempotency_key: 'st-nonidem'
		idempotency:     .non_idempotent
		effect_id:       101
		input:           ni_in
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(tc)) {
		oni.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	reopen_run_ptr(mut rp, cfg, use_file, path)!
	assert rp.status() == .awaiting_reconciliation
	rec_p := [u8(`o`), `k`, `!`]
	defer {
		unsafe { rec_p.free() }
	}
	rp.reconcile_step(mut ctx, 'st-nonidem', .succeeded, 0, rec_p)!
	assert rp.status() == .running

	// Phase 4: Simultaneous timers (tie-break by timer_seq), cancel, reopen, poll.
	_ = rp.schedule_timer(mut ctx, 'tm-a', u64(5_000))!
	_ = rp.schedule_timer(mut ctx, 'tm-b', u64(5_000))!
	_ = rp.schedule_timer(mut ctx, 'tm-c', u64(2_000))!
	_ = rp.schedule_timer(mut ctx, 'tm-future', u64(90_000))!
	rp.cancel_timer(mut ctx, 'tm-a')!
	reopen_run_ptr(mut rp, cfg, use_file, path)!
	clk.advance(6_000)!
	poll_and_append_fired(mut rp, mut ctx, mut fired_all)!

	// Phase 5: LIFO saga compensations with failure + reopen + resume!
	cp_in := [u8(`u`)]
	defer {
		unsafe { cp_in.free() }
	}
	cnames := ['c1', 'c2', 'c3']!
	for ci in 0 .. cnames.len {
		rp.register_compensation(mut ctx, CompensationSpec{
			idempotency_key: cnames[ci]
			idempotency:     .deduplicated_key
			target:          'undo'
			payload:         cp_in
		})!
	}
	reopen_run_ptr(mut rp, cfg, use_file, path)!
	tc.comp_fail_k = 'c2'
	if _ := rp.compensate(mut ctx, ckpt_comp_fn, voidptr(tc)) {
		assert false
	} else {
		assert errors.code_of(err) == err_step_failed
		errors.destroy_error(err)
	}
	reopen_run_ptr(mut rp, cfg, use_file, path)!
	creport := rp.compensate(mut ctx, ckpt_comp_fn, voidptr(tc))!
	assert creport.total_count == 3
	reopen_run_ptr(mut rp, cfg, use_file, path)!

	mut step_statuses := []state.ReceiptStatus{cap: 18}
	mut step_attempts := []u32{cap: 18}
	mut step_payloads := [][]u8{cap: 18}
	for i in 0 .. 16 {
		collect_diff_step_receipt(rp, i, mut step_statuses, mut step_attempts, mut step_payloads)
	}
	extra_ks := ['st-retry', 'st-nonidem']!
	for ei in 0 .. extra_ks.len {
		rv := rp.step_receipt(extra_ks[ei]) or {
			assert false
			return DiffOracleSummary{}
		}
		step_statuses << rv.status
		step_attempts << rv.attempt
		step_payloads << clone_bytes_wf(rv.result_payload)
	}
	mut timer_statuses := []TimerStatus{cap: 4}
	tids := ['tm-a', 'tm-b', 'tm-c', 'tm-future']!
	for ti in 0 .. tids.len {
		timer_statuses << (rp.timer_status(tids[ti]) or { TimerStatus.unset })
	}
	mut has_due := false
	mut due_v := u64(0)
	if dv := rp.next_timer_due_ns() {
		has_due = true
		due_v = dv
	}
	cst := rp.checkpoint_stats()
	mut comp_order := []string{cap: tc.comp_log.len}
	for ci in 0 .. tc.comp_log.len {
		if tc.comp_log[ci] != '' {
			comp_order << tc.comp_log[ci].clone()
		}
	}
	fired_owned = false
	out_sum := DiffOracleSummary{
		final_status:       rp.status()
		final_output:       clone_bytes_wf(rp.output_view())
		step_calls:         tc.calls
		comp_calls:         tc.comp_calls
		fired_timers:       fired_all
		comp_order:         comp_order
		step_statuses:      step_statuses
		step_attempts:      step_attempts
		step_payloads:      step_payloads
		timer_statuses:     timer_statuses
		has_next_due:       has_due
		next_due_ns:        due_v
		checkpoints_done:   cst.checkpoints_completed
		checkpoints_failed: cst.checkpoints_failed
		records_tail:       cst.records_since_checkpoint
	}
	rp.destroy()
	unsafe {
		free(rp)
		if tc.comp_log.cap > 0 {
			tc.comp_log.free()
		}
		free(tc)
	}
	return out_sum
}

fn assert_diff_parity(oracle &DiffOracleSummary, got &DiffOracleSummary) {
	assert got.final_status == oracle.final_status
	assert bytes_equal_wf(got.final_output, oracle.final_output)
	assert got.step_calls == oracle.step_calls
	assert got.comp_calls == oracle.comp_calls
	assert got.fired_timers.len == oracle.fired_timers.len
	for i in 0 .. oracle.fired_timers.len {
		assert got.fired_timers[i] == oracle.fired_timers[i]
	}
	assert got.comp_order.len == oracle.comp_order.len
	for i in 0 .. oracle.comp_order.len {
		assert got.comp_order[i] == oracle.comp_order[i]
	}
	assert got.step_statuses.len == oracle.step_statuses.len
	for i in 0 .. oracle.step_statuses.len {
		assert got.step_statuses[i] == oracle.step_statuses[i]
		assert got.step_attempts[i] == oracle.step_attempts[i]
		assert bytes_equal_wf(got.step_payloads[i], oracle.step_payloads[i])
	}
	assert got.timer_statuses.len == oracle.timer_statuses.len
	for i in 0 .. oracle.timer_statuses.len {
		assert got.timer_statuses[i] == oracle.timer_statuses[i]
	}
	assert got.has_next_due == oracle.has_next_due
	assert got.next_due_ns == oracle.next_due_ns
}

fn test_differential_oracle_memory_and_file_adaptive_vs_fixed_vs_manual() ! {
	p_manual := CheckpointConfig{
		policy: .manual
	}
	p_fixed_nocmp := CheckpointConfig{
		policy:                   .fixed_interval
		compact_after_checkpoint: false
		interval_records:         8
	}
	p_fixed_cmp := CheckpointConfig{
		policy:                   .fixed_interval
		compact_after_checkpoint: true
		interval_records:         8
	}
	p_adaptive := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           10_000
		record_overhead_bytes:    128
		min_records_between:      4
	}
	p_yd := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           10_000
		record_overhead_bytes:    128
		min_records_between:      4
		mtbf_cost_bytes:          16_384
		max_records_between:      20
	}

	// Memory-backed differential oracle.
	mut clk_m1 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_m1.destroy()
	}
	mono_m1 := clk_m1.monotonic_source()!
	mut ref_mem := run_differential_scenario('mem_manual', p_manual, false, mut clk_m1,
		mono_m1)!
	defer {
		ref_mem.destroy()
	}
	assert ref_mem.final_status == .compensated
	assert ref_mem.fired_timers.len == 2
	assert ref_mem.fired_timers[0] == 'tm-c' && ref_mem.fired_timers[1] == 'tm-b'
	assert ref_mem.comp_order.len == 3
	assert ref_mem.comp_order[0] == 'c3' && ref_mem.comp_order[1] == 'c2'
		&& ref_mem.comp_order[2] == 'c1'

	mut clk_m2 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_m2.destroy()
	}
	mono_m2 := clk_m2.monotonic_source()!
	mut g_fn := run_differential_scenario('mem_fixed_nc', p_fixed_nocmp, false, mut clk_m2,
		mono_m2)!
	defer {
		g_fn.destroy()
	}
	assert_diff_parity(&ref_mem, &g_fn)

	mut clk_m3 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_m3.destroy()
	}
	mono_m3 := clk_m3.monotonic_source()!
	mut g_fc := run_differential_scenario('mem_fixed_c', p_fixed_cmp, false, mut clk_m3,
		mono_m3)!
	defer {
		g_fc.destroy()
	}
	assert_diff_parity(&ref_mem, &g_fc)

	mut clk_m4 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_m4.destroy()
	}
	mono_m4 := clk_m4.monotonic_source()!
	mut g_ad := run_differential_scenario('mem_adaptive', p_adaptive, false, mut clk_m4,
		mono_m4)!
	defer {
		g_ad.destroy()
	}
	assert_diff_parity(&ref_mem, &g_ad)

	mut clk_m5 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_m5.destroy()
	}
	mono_m5 := clk_m5.monotonic_source()!
	mut g_yd := run_differential_scenario('mem_yd', p_yd, false, mut clk_m5, mono_m5)!
	defer {
		g_yd.destroy()
	}
	assert_diff_parity(&ref_mem, &g_yd)
	assert g_yd.records_tail < 20

	// File-backed differential oracle (.fsync_data + resume_file).
	mut clk_f1 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_f1.destroy()
	}
	mono_f1 := clk_f1.monotonic_source()!
	mut ref_file := run_differential_scenario('file_manual', p_manual, true, mut clk_f1,
		mono_f1)!
	defer {
		ref_file.destroy()
	}
	assert_diff_parity(&ref_mem, &ref_file)

	mut clk_f2 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_f2.destroy()
	}
	mono_f2 := clk_f2.monotonic_source()!
	mut gf_fc := run_differential_scenario('file_fixed_c', p_fixed_cmp, true, mut clk_f2,
		mono_f2)!
	defer {
		gf_fc.destroy()
	}
	assert_diff_parity(&ref_file, &gf_fc)

	mut clk_f3 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_f3.destroy()
	}
	mono_f3 := clk_f3.monotonic_source()!
	mut gf_ad := run_differential_scenario('file_adaptive', p_adaptive, true, mut clk_f3,
		mono_f3)!
	defer {
		gf_ad.destroy()
	}
	assert_diff_parity(&ref_file, &gf_ad)

	mut clk_f4 := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk_f4.destroy()
	}
	mono_f4 := clk_f4.monotonic_source()!
	mut gf_yd := run_differential_scenario('file_yd', p_yd, true, mut clk_f4, mono_f4)!
	defer {
		gf_yd.destroy()
	}
	assert_diff_parity(&ref_file, &gf_yd)
	assert gf_yd.records_tail < 20
}

fn test_adaptive_cost_caps_and_resume_debt_continuity() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	// Very high cost_ratio_bps so only max_records_between triggers!
	cap_cfg := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           1_000_000
		record_overhead_bytes:    64
		min_records_between:      2
		max_records_between:      5
	}
	cfg := ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, cap_cfg, 16384,
		131072)
	mut r := start_memory(cfg)!
	mut ctx := bctx.background()
	mut tc := CkptTestCtx{}
	inp := [u8(`a`), `b`]
	defer {
		unsafe { inp.free() }
	}
	// After start_memory: 1 record (run_started). Step 1 adds 2 records -> total 3 (< 5).
	mut o1 := r.execute_step(mut ctx, StepSpec{
		step_name:       's'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	assert o1.checkpoint.status == .not_needed
	assert r.checkpoint_stats().records_since_checkpoint == 3
	o1.destroy()

	// Crash and reopen BEFORE checkpoint triggers: resumed Run MUST preserve replay debt = 3!
	mut raw := []u8{len: int(r.journal_size_bytes()), cap: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	r.destroy()

	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	assert r2.checkpoint_stats().records_since_checkpoint == 3
	assert r2.checkpoint_stats().replay_bytes_since_checkpoint > 0

	// Step 2 adds 2 records -> total 5 >= max_records_between (5) -> triggers checkpoint!
	mut o2 := r2.execute_step(mut ctx, StepSpec{
		step_name:       's'
		idempotency_key: 'k2'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		o2.destroy()
	}
	assert o2.checkpoint.status == .checkpointed_and_compacted
	assert r2.checkpoint_stats().checkpoints_completed == 1
	assert r2.checkpoint_stats().records_since_checkpoint == 0

	// Also verify max_replay_bytes_between overrides min_records_between (hard byte ceiling).
	byte_cap_cfg := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: false
		cost_ratio_bps:           1_000_000
		record_overhead_bytes:    64
		min_records_between:      10
		max_replay_bytes_between: 200
	}
	cfg_b := ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, byte_cap_cfg,
		16384, 131072)
	mut rb := start_memory(cfg_b)!
	defer {
		rb.destroy()
	}
	mut ob := rb.execute_step(mut ctx, StepSpec{
		step_name:       's'
		idempotency_key: 'kb1'
		idempotency:     .deduplicated_key
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc))!
	defer {
		ob.destroy()
	}
	assert ob.checkpoint.status == .checkpointed
	assert rb.checkpoint_stats().checkpoints_completed == 1
	assert rb.checkpoint_stats().records_since_checkpoint == 0
}

fn test_review_regressions_rng_reconcile_blocking_uncertain_fsync_full_and_bounds() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 5_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	mut ctx := bctx.background()

	// (1) Oversized backing table capacity fails closed with err_invalid_config (never panics).
	huge_timers := int((u64(max_int) - 64) / u64(sizeof(TimerEntry))) + 1
	huge_cfg := RunConfig{
		...ckpt_make_cfg(mono, .memory_only, .strict_fail, .mark_uncertain, CheckpointConfig{
			policy: .manual
		}, 16384, 131072)
		max_timers: huge_timers
	}
	if _ := huge_cfg.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// (2) Reconcile(.failed_retryable) + WFS1 snapshot + reopen preserves seed (not 0),
	//     AND seed 0x61c8864680b583eb (which yields legitimate next_rng == 0) is lossless across WFS1!
	ad_cfg := CheckpointConfig{
		policy:                   .adaptive_cost
		compact_after_checkpoint: true
		cost_ratio_bps:           10_000
		record_overhead_bytes:    256
		min_records_between:      2
	}
	cfg_man := ckpt_make_cfg(mono, .memory_only, .strict_fail, .retry_if_deduplicated,
		CheckpointConfig{
			policy: .manual
		}, 16384, 131072)
	cfg_ad := ckpt_make_cfg(mono, .memory_only, .strict_fail, .retry_if_deduplicated,
		ad_cfg, 16384, 131072)

	inp := [u8(`r`), `n`, `g`]
	defer {
		unsafe { inp.free() }
	}
	pol_77 := resilience.RetryPolicy{
		max_attempts:  4
		base_delay_ns: 1_000
		max_delay_ns:  8_000
		backoff:       .exponential
		jitter:        .full
		seed:          77
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	spec_77 := StepSpec{
		step_name:       'flaky77'
		idempotency_key: 'k-77'
		idempotency:     .deduplicated_key
		input:           inp
		retry:           pol_77
		retry_match:     .retry_transient_categories
	}

	// Subcase 2a: attempt-1 dispatch crashes -> reconcile(.failed_retryable) -> checkpoint -> reopen -> retry delay parity.
	mut rm := start_memory(cfg_man)!
	mut ra := start_memory(cfg_ad)!
	mut tcm := CkptTestCtx{
		fail_budget: 2
	}
	mut tca := CkptTestCtx{
		fail_budget: 2
	}
	rm.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	ra.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut o := rm.execute_step(mut ctx, spec_77, ckpt_step_fn, voidptr(&tcm)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	if mut o := ra.execute_step(mut ctx, spec_77, ckpt_step_fn, voidptr(&tca)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	empty_p := []u8{}
	rm.reconcile_step(mut ctx, 'k-77', .failed_retryable, 0, empty_p)!
	ra.reconcile_step(mut ctx, 'k-77', .failed_retryable, 0, empty_p)!
	assert ra.checkpoint_stats().checkpoints_completed >= 1

	mut raw_m := []u8{len: int(rm.journal_size_bytes()), cap: int(rm.journal_size_bytes())}
	defer {
		unsafe { raw_m.free() }
	}
	nm := rm.copy_journal_bytes_into(mut raw_m)!
	rm.destroy()
	mut rm2 := resume_memory_from_bytes(raw_m[..nm], cfg_man)!
	defer {
		rm2.destroy()
	}

	mut raw_a := []u8{len: int(ra.journal_size_bytes()), cap: int(ra.journal_size_bytes())}
	defer {
		unsafe { raw_a.free() }
	}
	na := ra.copy_journal_bytes_into(mut raw_a)!
	ra.destroy()
	mut ra2 := resume_memory_from_bytes(raw_a[..na], cfg_ad)!
	defer {
		ra2.destroy()
	}

	mut om2 := rm2.execute_step(mut ctx, spec_77, ckpt_step_fn, voidptr(&tcm))!
	mut oa2 := ra2.execute_step(mut ctx, spec_77, ckpt_step_fn, voidptr(&tca))!
	assert om2.disposition == .scheduled_retry && oa2.disposition == .scheduled_retry
	assert om2.next_retry_at_ns == oa2.next_retry_at_ns
	om2.destroy()
	oa2.destroy()

	// Subcase 2b: seed 0x61c8864680b583eb yields legitimate next_rng == 0 after retry 1;
	// attempt 2 crashes -> .uncertain -> snapshot -> reopen -> attempt 3 backoff parity!
	pol_zero := resilience.RetryPolicy{
		max_attempts:  5
		base_delay_ns: 1_000
		max_delay_ns:  8_000
		backoff:       .exponential
		jitter:        .full
		seed:          u64(0x61c8864680b583eb)
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	spec_z := StepSpec{
		step_name:       'flakyz'
		idempotency_key: 'k-z0'
		idempotency:     .deduplicated_key
		input:           inp
		retry:           pol_zero
		retry_match:     .retry_transient_categories
	}
	mut rzm := start_memory(cfg_man)!
	mut rza := start_memory(cfg_ad)!
	mut tczm := CkptTestCtx{
		fail_budget: 4
	}
	mut tcza := CkptTestCtx{
		fail_budget: 4
	}
	mut ozm1 := rzm.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tczm))!
	mut oza1 := rza.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tcza))!
	assert ozm1.next_retry_at_ns == oza1.next_retry_at_ns
	due_z := ozm1.next_retry_at_ns
	ozm1.destroy()
	oza1.destroy()
	now_z := mono.now_ns()
	if due_z > now_z {
		clk.advance(due_z - now_z)!
	}
	rzm.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	rza.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut o := rzm.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tczm)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	if mut o := rza.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tcza)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	// Snapshot uncertain state with legitimate rng_state == 0 and has_rng_state == true!
	_ = rza.checkpoint()!

	mut raw_zm := []u8{len: int(rzm.journal_size_bytes()), cap: int(rzm.journal_size_bytes())}
	defer {
		unsafe { raw_zm.free() }
	}
	nzm := rzm.copy_journal_bytes_into(mut raw_zm)!
	rzm.destroy()
	mut rzm2 := resume_memory_from_bytes(raw_zm[..nzm], cfg_man)!
	defer {
		rzm2.destroy()
	}

	mut raw_za := []u8{len: int(rza.journal_size_bytes()), cap: int(rza.journal_size_bytes())}
	defer {
		unsafe { raw_za.free() }
	}
	nza := rza.copy_journal_bytes_into(mut raw_za)!
	rza.destroy()
	mut rza2 := resume_memory_from_bytes(raw_za[..nza], cfg_ad)!
	defer {
		rza2.destroy()
	}

	mut ozm3 := rzm2.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tczm))!
	mut oza3 := rza2.execute_step(mut ctx, spec_z, ckpt_step_fn, voidptr(&tcza))!
	assert ozm3.disposition == .scheduled_retry && oza3.disposition == .scheduled_retry
	assert ozm3.next_retry_at_ns == oza3.next_retry_at_ns
	ozm3.destroy()
	oza3.destroy()

	// (3) Under .retry_if_deduplicated: deduplicated A uncertain + non-idempotent B uncertain ->
	//     reconcile B -> auto-checkpoint -> reopen -> status is .running (not blocked!) and A retries cleanly.
	mut rb_ad := start_memory(cfg_ad)!
	mut tcb := CkptTestCtx{}
	spec_a := StepSpec{
		step_name:       'dedup-a'
		idempotency_key: 'k-a'
		idempotency:     .deduplicated_key
		input:           inp
		retry:           pol_77
		retry_match:     .retry_transient_categories
	}
	rb_ad.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut o := rb_ad.execute_step(mut ctx, spec_a, ckpt_step_fn, voidptr(&tcb)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert rb_ad.status() == .running
	rb_ad.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut o := rb_ad.execute_step(mut ctx, StepSpec{
		step_name:       'nonidem-b'
		idempotency_key: 'k-b'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tcb)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert rb_ad.status() == .awaiting_reconciliation
	rb_ad.reconcile_step(mut ctx, 'k-b', .succeeded, 0, inp)!
	assert rb_ad.status() == .running
	mut raw_b := []u8{len: int(rb_ad.journal_size_bytes()), cap: int(rb_ad.journal_size_bytes())}
	defer {
		unsafe { raw_b.free() }
	}
	nb := rb_ad.copy_journal_bytes_into(mut raw_b)!
	rb_ad.destroy()
	mut rb_ad2 := resume_memory_from_bytes(raw_b[..nb], cfg_ad)!
	defer {
		rb_ad2.destroy()
	}
	assert rb_ad2.status() == .running
	mut oa_ok := rb_ad2.execute_step(mut ctx, spec_a, ckpt_step_fn, voidptr(&tcb))!
	assert oa_ok.disposition == .executed && oa_ok.attempt == 2
	oa_ok.destroy()

	// (4) File-backed .fsync_full post-commit compensate() sync fault reports CheckpointOutcome.failed
	//     WITHOUT turning compensate() into Err(70111), AND torn snapshot under .strict_fail fails 70110!
	path_full := ckpt_temp_path('fsync_full_comp')
	if os.exists(path_full) {
		os.rm(path_full)!
	}
	defer {
		if os.exists(path_full) {
			os.rm(path_full) or { errors.destroy_error(err) }
		}
		unsafe { path_full.free() }
	}
	cfg_full := ckpt_make_cfg(mono, .fsync_full, .strict_fail, .mark_uncertain, CheckpointConfig{
		policy:                   .fixed_interval
		compact_after_checkpoint: false
		interval_records:         4
	}, 16384, 131072)
	mut rcomp := start_file(path_full, cfg_full)!
	rcomp.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'cmp-full'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         inp
	})!
	// Records so far: 2 (run_started, comp_registered).
	// compensate() sync ops: 1=comp_dispatched, 2=comp_completed, 3=run_compensated, 4=post-commit snapshot!
	rcomp.set_journal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 4
	})!
	mut tc_comp := CkptTestCtx{
		comp_log: []string{cap: 4}
	}
	defer {
		unsafe {
			if tc_comp.comp_log.cap > 0 {
				tc_comp.comp_log.free()
			}
		}
	}
	crep := rcomp.compensate(mut ctx, ckpt_comp_fn, voidptr(&tc_comp))!
	assert crep.executed_count == 1 && rcomp.status() == .compensated
	assert crep.checkpoint.status == .failed && crep.checkpoint.error_code == err_io_failed
	rcomp.destroy()
	mut rcomp2 := resume_file(path_full, cfg_full)!
	defer {
		rcomp2.destroy()
	}
	assert rcomp2.status() == .compensated

	// Torn snapshot under .strict_fail fails closed with err_corrupt_history (70110).
	path_sf := ckpt_temp_path('torn_strict_fail')
	if os.exists(path_sf) {
		os.rm(path_sf)!
	}
	defer {
		if os.exists(path_sf) {
			os.rm(path_sf) or { errors.destroy_error(err) }
		}
		unsafe { path_sf.free() }
	}
	cfg_sf := ckpt_make_cfg(mono, .fsync_full, .strict_fail, .mark_uncertain, ad_cfg,
		16384, 131072)
	mut rsf := start_file(path_sf, cfg_sf)!
	rsf.set_journal_fault(pages.FaultSpec{
		kind:       .torn_write
		lifetime:   .one_shot
		after_ops:  3
		torn_bytes: 19
	})!
	mut tc_sf := CkptTestCtx{}
	mut osf := rsf.execute_step(mut ctx, StepSpec{
		step_name:       'sf'
		idempotency_key: 'k-sf'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc_sf))!
	assert osf.disposition == .executed && osf.checkpoint.status == .failed
	osf.destroy()
	rsf.destroy()
	if mut bad_sf := resume_file(path_sf, cfg_sf) {
		bad_sf.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	// Same file reopens cleanly under .truncate_corrupt_tail with committed step preserved!
	cfg_trunc := ckpt_make_cfg(mono, .fsync_full, .truncate_corrupt_tail, .mark_uncertain,
		ad_cfg, 16384, 131072)
	mut rsf2 := resume_file(path_sf, cfg_trunc)!
	defer {
		rsf2.destroy()
	}
	mut osf_rep := rsf2.execute_step(mut ctx, StepSpec{
		step_name:       'sf'
		idempotency_key: 'k-sf'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}, ckpt_step_fn, voidptr(&tc_sf))!
	defer {
		osf_rep.destroy()
	}
	assert osf_rep.disposition == .replayed && tc_sf.calls == 1
}
