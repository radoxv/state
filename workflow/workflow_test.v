module workflow

import base.clock
import base.context as bctx
import base.errors
import base.resources
import os
import storage.journal
import storage.pages
import tasks.resilience

struct TestCtx {
mut:
	calls       int
	fail_first  int
	fail_code   int
	fail_cat    errors.Code = .unavailable
	oversize    bool
	comp_log    []string
	comp_fail_k string
}

fn make_test_cfg(mono_clk bctx.MonotonicClockRef, policy UncertainRecoveryPolicy) RunConfig {
	return RunConfig{
		run_id:            'run-test-1'
		workflow_name:     'wf-test'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  policy
		clock:             mono_clk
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

fn step_echo(mut ctx bctx.Context, att StepAttempt, ud voidptr) !StepResult {
	ctx.check()!
	mut tc := unsafe { &TestCtx(ud) }
	tc.calls++
	if tc.calls <= tc.fail_first {
		return errors.new_literal(tc.fail_code, tc.fail_cat, 'transient step failure')
	}
	if tc.oversize {
		big := []u8{len: 1024}
		defer {
			unsafe { big.free() }
		}
		return step_result_from_bytes(big)
	}
	return step_result_from_bytes(att.input)
}

fn step_classify_true(err IError, _ voidptr) bool {
	return errors.code_of(err) == 9001
}

fn comp_record(mut ctx bctx.Context, key string, target string, payload []u8, ud voidptr) ! {
	ctx.check()!
	_ = target
	_ = payload
	mut tc := unsafe { &TestCtx(ud) }
	if tc.comp_fail_k != '' && key == tc.comp_fail_k {
		tc.comp_fail_k = ''
		return errors.new_literal(9100, .unavailable, 'comp transient fail')
	}
	tc.comp_log << key.clone()
}

fn test_config_validation_and_zero_run() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!

	bad_unset := RunConfig{}
	if _ := bad_unset.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut small_rec := make_test_cfg(mono, .mark_uncertain)
	small_rec = RunConfig{
		...small_rec
		journal: journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 128
			max_total_bytes:  65536
		}
	}
	if _ := small_rec.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut zr := Run{}
	defer {
		zr.destroy()
	}
	assert !zr.is_initialized()
	mut ctx := bctx.background()
	if mut out := zr.execute_step(mut ctx, StepSpec{}, step_echo, unsafe { nil }) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

fn test_execute_replay_and_nondeterminism() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 5000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut tc := TestCtx{}
	mut ctx := bctx.background()
	inp := [u8(`a`), `m`, `t`, `=`, `1`, `0`]
	defer {
		unsafe { inp.free() }
	}
	spec := StepSpec{
		step_name:       'charge'
		idempotency_key: 'k-1'
		idempotency:     .deduplicated_key
		effect_id:       7
		input:           inp
		retry_match:     .never_retry
	}
	mut out1 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	defer {
		out1.destroy()
	}
	assert out1.disposition == .executed && !out1.replayed && out1.attempt == 1
	assert tc.calls == 1
	assert out1.payload_view().len == 6

	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!

	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	mut out2 := r2.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	defer {
		out2.destroy()
	}
	assert out2.disposition == .replayed && out2.replayed && out2.attempt == 1
	assert tc.calls == 1

	// Nondeterministic replay: different step_name, different idempotency, or 1-byte input flip.
	mut bad_inp := [u8(`a`), `m`, `t`, `=`, `1`, `1`]
	defer {
		unsafe { bad_inp.free() }
	}
	bad_spec := StepSpec{
		...spec
		input: bad_inp
	}
	if mut o := r2.execute_step(mut ctx, bad_spec, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_nondeterministic_replay
		errors.destroy_error(err)
	}
	assert tc.calls == 1
}

fn test_retry_backoff_and_budget_exhaustion() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 10_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut tc := TestCtx{
		fail_first: 1
		fail_code:  9001
	}
	mut ctx := bctx.background()
	pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 1000
		max_delay_ns:  8000
		backoff:       .exponential
		jitter:        .full
		seed:          42
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	spec := StepSpec{
		step_name:       'pay'
		idempotency_key: 'k-ret'
		idempotency:     .deduplicated_key
		retry:           pol
		retry_match:     .use_predicate
		classify_retry:  step_classify_true
	}
	mut out1 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	defer {
		out1.destroy()
	}
	assert out1.disposition == .scheduled_retry && tc.calls == 1
	expected_delay, _ := compute_retry_delay_ns(pol, 1, 42)!
	assert out1.next_retry_at_ns == 10_000 + expected_delay

	// Too early: 0 calls.
	mut out_early := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	defer {
		out_early.destroy()
	}
	assert out_early.disposition == .scheduled_retry && tc.calls == 1

	clk.advance(expected_delay)!
	mut out2 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	defer {
		out2.destroy()
	}
	assert out2.disposition == .executed && out2.attempt == 2 && tc.calls == 2

	// Budget exhaustion test.
	mut quota := resources.new_quota(resources.finite_limit(0))!
	mut tc2 := TestCtx{
		fail_first: 2
		fail_code:  9001
	}
	spec2 := StepSpec{
		...spec
		idempotency_key: 'k-bud'
	}
	if mut o := r.execute_step_with_budget(mut ctx, spec2, mut quota, step_echo, voidptr(&tc2)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_retry_budget_exhausted
		errors.destroy_error(err)
	}
	assert tc2.calls == 1
}

fn test_crash_after_dispatch_policies_and_reconcile() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg_mark := make_test_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg_mark)!
	defer {
		r.destroy()
	}
	// After step_dispatched (op 1), fail step_completed (op 2).
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc := TestCtx{}
	mut ctx := bctx.background()
	spec_dedup := StepSpec{
		step_name:       'ship'
		idempotency_key: 'k-ship'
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
	if mut o := r.execute_step(mut ctx, spec_dedup, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r.status() == .awaiting_reconciliation && tc.calls == 1

	// Reopen under .mark_uncertain -> blocks with err_uncertain_step.
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r_mark := resume_memory_from_bytes(raw[..n], cfg_mark)!
	defer {
		r_mark.destroy()
	}
	if mut o := r_mark.execute_step(mut ctx, spec_dedup, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uncertain_step
		errors.destroy_error(err)
	}
	assert tc.calls == 1

	// Reconcile resolves cleanly.
	rec_p := [u8(`o`), `k`]
	defer {
		unsafe { rec_p.free() }
	}
	r_mark.reconcile_step(mut ctx, 'k-ship', .succeeded, 0, rec_p)!
	assert r_mark.status() == .running
	mut o_rec := r_mark.execute_step(mut ctx, spec_dedup, step_echo, voidptr(&tc))!
	defer {
		o_rec.destroy()
	}
	assert o_rec.disposition == .replayed && tc.calls == 1

	// Reopen same bytes under .retry_if_deduplicated -> retries attempt 2.
	cfg_dedup := make_test_cfg(mono, .retry_if_deduplicated)
	mut r_dedup := resume_memory_from_bytes(raw[..n], cfg_dedup)!
	defer {
		r_dedup.destroy()
	}
	mut o_retry := r_dedup.execute_step(mut ctx, spec_dedup, step_echo, voidptr(&tc))!
	defer {
		o_retry.destroy()
	}
	assert o_retry.disposition == .executed && o_retry.attempt == 2 && tc.calls == 2

	// .non_idempotent ALWAYS blocks even under .retry_if_deduplicated.
	mut r_non := start_memory(cfg_dedup)!
	defer {
		r_non.destroy()
	}
	r_non.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	spec_non := StepSpec{
		step_name:       'once'
		idempotency_key: 'k-once'
		idempotency:     .non_idempotent
		retry_match:     .never_retry
	}
	if mut o := r_non.execute_step(mut ctx, spec_non, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r_non.status() == .awaiting_reconciliation
	if mut o := r_non.execute_step(mut ctx, spec_non, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uncertain_step
		errors.destroy_error(err)
	}
}

fn test_file_start_resume_and_preflight() ! {
	if !os.exists('.build') {
		os.mkdir('.build')!
	}
	path := '.build/wf_unit_test.jrn'
	if os.exists(path) {
		os.rm(path)!
	}
	defer {
		if os.exists(path) {
			os.rm(path) or {}
		}
	}

	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := RunConfig{
		...make_test_cfg(mono, .mark_uncertain)
		journal: journal.JournalConfig{
			durability:       .buffered_write
			checksum:         .crc32c
			recovery:         .truncate_corrupt_tail
			max_record_bytes: 8192
			max_total_bytes:  65536
		}
	}

	// Missing file fails closed with err_corrupt_history without creating file.
	if mut r_miss := resume_file(path, cfg) {
		r_miss.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	assert !os.exists(path)

	mut r := start_file(path, cfg)!
	mut ctx := bctx.background()
	mut tc := TestCtx{}
	mut o1 := r.execute_step(mut ctx, StepSpec{
		step_name:       's1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		retry_match:     .never_retry
	}, step_echo, voidptr(&tc))!
	o1.destroy()
	r.close()!
	r.destroy()

	// start_file on existing file fails err_invalid_state without modifying it.
	if mut r_dup := start_file(path, cfg) {
		r_dup.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_state
		errors.destroy_error(err)
	}

	// Wrong identity under .truncate_corrupt_tail fails err_identity_mismatch without truncating.
	bad_id_cfg := RunConfig{
		...cfg
		run_id: 'wrong-run'
	}
	if mut r_bad := resume_file(path, bad_id_cfg) {
		r_bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_identity_mismatch
		errors.destroy_error(err)
	}

	// Wrong clock epoch fails err_clock_mismatch.
	bad_clk_cfg := RunConfig{
		...cfg
		clock_epoch: 99
	}
	if mut r_badc := resume_file(path, bad_clk_cfg) {
		r_badc.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_clock_mismatch
		errors.destroy_error(err)
	}

	// Valid resume_file replays step cleanly.
	mut r2 := resume_file(path, cfg)!
	defer {
		r2.destroy()
	}
	mut o2 := r2.execute_step(mut ctx, StepSpec{
		step_name:       's1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		retry_match:     .never_retry
	}, step_echo, voidptr(&tc))!
	defer {
		o2.destroy()
	}
	assert o2.replayed && tc.calls == 1
}

fn test_timers_saga_checkpoint_and_compact() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()

	// compact before checkpoint fails err_invalid_state.
	if _ := r.compact() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_state
		errors.destroy_error(err)
	}

	f1 := r.schedule_timer(mut ctx, 't1', 500)!
	assert f1 == 1500
	assert r.schedule_timer(mut ctx, 't1', 500)! == 1500
	if _ := r.schedule_timer(mut ctx, 't1', 900) {
		assert false
	} else {
		assert errors.code_of(err) == err_timer_conflict
		errors.destroy_error(err)
	}
	if _ := r.schedule_timer(mut ctx, 'ov', max_u64) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	f2 := r.schedule_timer(mut ctx, 't2', 200)!
	assert f2 == 1200
	assert r.next_timer_due_ns() or { u64(0) } == 1200
	r.cancel_timer(mut ctx, 't1')!
	assert r.timer_status('t1') or { TimerStatus.unset } == .canceled

	clk.advance(300)!
	mut rep := r.poll_timers(mut ctx)!
	defer {
		rep.destroy()
	}
	assert rep.fired_count == 1
	assert rep.fired_id_at(0)! == 't2'
	assert r.next_timer_due_ns() == none

	// Checkpoint + compact.
	cseq := r.checkpoint()!
	assert cseq > 0
	reclaimed := r.compact()!
	assert reclaimed > 0

	// Register 2 compensations, fail on c1, resume to finish.
	empty_p := []u8{}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c1'
		idempotency:     .deduplicated_key
		target:          't1'
		payload:         empty_p
	})!
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c2'
		idempotency:     .deduplicated_key
		target:          't2'
		payload:         empty_p
	})!
	mut tc := TestCtx{
		comp_fail_k: 'c1'
	}
	defer {
		unsafe {
			if tc.comp_log.cap > 0 {
				tc.comp_log.free()
			}
		}
	}
	if _ := r.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		assert errors.code_of(err) == err_step_failed
		errors.destroy_error(err)
	}
	assert r.status() == .compensating && tc.comp_log.len == 1 && tc.comp_log[0] == 'c2'

	creport := r.compensate(mut ctx, comp_record, voidptr(&tc))!
	assert creport.executed_count == 1 && creport.skipped_count == 1
	assert r.status() == .compensated && tc.comp_log.len == 2 && tc.comp_log[1] == 'c1'

	// Calling compensate again is a 0-callback no-op.
	creport2 := r.compensate(mut ctx, comp_record, voidptr(&tc))!
	assert creport2.executed_count == 0 && tc.comp_log.len == 2
}

fn regressed_now_cb(ud voidptr) u64 {
	return *unsafe { &u64(ud) }
}

fn step_regress_clock_ok(mut ctx bctx.Context, att workflow.StepAttempt, ud voidptr) !workflow.StepResult {
	ctx.check()!
	_ = att
	mut t := unsafe { &u64(ud) }
	unsafe {
		*t = 500
	}
	return empty_step_result()
}

fn test_checkpoint_awaiting_reconcile_and_comp_status() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut tc := TestCtx{}

	// 1. Checkpoint while .awaiting_reconciliation -> reconcile_step -> reopen must be .running.
	mut r := start_memory(cfg)!
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	spec := StepSpec{
		step_name:       's1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		retry_match:     .never_retry
	}
	if mut o := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc)) {
		o.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert r.status() == .awaiting_reconciliation
	_ = r.checkpoint()!
	r.reconcile_step(mut ctx, 'k1', .succeeded, 0, []u8{})!
	assert r.status() == .running

	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	r.destroy()

	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	assert r2.status() == .running

	// 2. reconcile_compensation keeps .compensating (even with .failed_retryable), never .running.
	mut rc := start_memory(cfg)!
	rc.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c1'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	rc.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tcc := TestCtx{
		comp_log: []string{cap: 2}
	}
	defer {
		unsafe {
			if tcc.comp_log.cap > 0 {
				tcc.comp_log.free()
			}
		}
	}
	if _ := rc.compensate(mut ctx, comp_record, voidptr(&tcc)) {
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert rc.status() == .awaiting_reconciliation
	rc.reconcile_compensation(mut ctx, 'c1', .failed_retryable, 9001)!
	assert rc.status() == .compensating
	mut raw_c := []u8{len: int(rc.journal_size_bytes())}
	defer {
		unsafe { raw_c.free() }
	}
	nc := rc.copy_journal_bytes_into(mut raw_c)!
	rc.destroy()

	mut rc2 := resume_memory_from_bytes(raw_c[..nc], cfg)!
	defer {
		rc2.destroy()
	}
	assert rc2.status() == .compensating
}

fn test_effect_id_mismatch_quota_and_retry_rng() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .retry_if_deduplicated)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut tc := TestCtx{}
	spec := StepSpec{
		step_name:       's1'
		idempotency_key: 'k-eff'
		idempotency:     .deduplicated_key
		effect_id:       42
		retry_match:     .never_retry
	}
	mut o1 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	o1.destroy()
	if mut ob := r.execute_step(mut ctx, StepSpec{
		...spec
		effect_id: 43
	}, step_echo, voidptr(&tc)) {
		ob.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_nondeterministic_replay
		errors.destroy_error(err)
	}

	// Quota assertions: before deadline (0), at scheduling (+1), across recovery (+1 dispatch, +1 schedule).
	mut quota := resources.new_quota(resources.finite_limit(3))!
	pol := resilience.RetryPolicy{
		max_attempts:  4
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .full
		seed:          999
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     10
	}
	mut tc_q := TestCtx{
		fail_first: 1
		fail_code:  9001
	}
	spec_q := StepSpec{
		step_name:       'sq'
		idempotency_key: 'kq'
		idempotency:     .deduplicated_key
		retry:           pol
		retry_match:     .use_predicate
		classify_retry:  step_classify_true
	}
	mut oq1 := r.execute_step_with_budget(mut ctx, spec_q, mut quota, step_echo, voidptr(&tc_q))!
	oq1.destroy()
	assert quota.used() == 1
	mut oq_early := r.execute_step_with_budget(mut ctx, spec_q, mut quota, step_echo,
		voidptr(&tc_q))!
	assert oq_early.disposition == .scheduled_retry
	oq_early.destroy()
	assert quota.used() == 1

	// Crash-after-dispatch on attempt 1 -> reopen under .retry_if_deduplicated -> 2nd failure uses seed 999.
	mut r_rng := start_memory(cfg)!
	r_rng.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc_rng := TestCtx{
		fail_first: 0
	}
	if mut or1 := r_rng.execute_step_with_budget(mut ctx, spec_q, mut quota, step_echo,
		voidptr(&tc_rng)) {
		or1.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	mut raw_rng := []u8{len: int(r_rng.journal_size_bytes())}
	defer {
		unsafe { raw_rng.free() }
	}
	nr := r_rng.copy_journal_bytes_into(mut raw_rng)!
	r_rng.destroy()

	mut r_rng2 := resume_memory_from_bytes(raw_rng[..nr], cfg)!
	defer {
		r_rng2.destroy()
	}
	mut tc_rng2 := TestCtx{
		fail_first: 1
		fail_code:  9001
	}
	mut or2 := r_rng2.execute_step_with_budget(mut ctx, spec_q, mut quota, step_echo,
		voidptr(&tc_rng2))!
	assert quota.used() == 3
	exp_delay, _ := compute_retry_delay_ns(pol, 2, pol.seed)!
	assert or2.next_retry_at_ns - 1000 == exp_delay
	or2.destroy()

	// .never_retry (max_attempts == 1) under .retry_if_deduplicated returns err_uncertain_step (70112).
	mut r_nr := start_memory(cfg)!
	r_nr.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut onr := r_nr.execute_step(mut ctx, spec, step_echo, voidptr(&tc)) {
		onr.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	if mut onr2 := r_nr.execute_step(mut ctx, spec, step_echo, voidptr(&tc)) {
		onr2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uncertain_step
		errors.destroy_error(err)
	}
	r_nr.destroy()
}

fn test_live_clock_regression_and_compensate_precedence() ! {
	mut now_val := u64(2000)
	mono := bctx.new_monotonic_source(regressed_now_cb, &now_val, 77)!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	spec := StepSpec{
		step_name:       'reg'
		idempotency_key: 'k-reg'
		idempotency:     .deduplicated_key
		retry_match:     .never_retry
	}
	if mut o := r.execute_step(mut ctx, spec, step_regress_clock_ok, voidptr(&now_val)) {
		o.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_clock_mismatch
		errors.destroy_error(err)
	}
	assert r.status() == .awaiting_reconciliation

	// Unrelated uncertain step -> compensate() returns err_invalid_state (70109).
	mut tc := TestCtx{
		comp_log: []string{cap: 2}
	}
	defer {
		unsafe {
			if tc.comp_log.cap > 0 {
				tc.comp_log.free()
			}
		}
	}
	if _ := r.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_state
		errors.destroy_error(err)
	}

	// Uncertain compensation -> compensate() returns err_uncertain_step (70112).
	now_val = 3000
	r.reconcile_step(mut ctx, 'k-reg', .succeeded, 0, []u8{})!
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-unc'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if _ := r.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert r.status() == .awaiting_reconciliation
	if _ := r.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		assert errors.code_of(err) == err_uncertain_step
		errors.destroy_error(err)
	}

	// First comp_dispatched failure keeps status .running (never .compensating).
	mut r_disp := start_memory(cfg)!
	defer {
		r_disp.destroy()
	}
	r_disp.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c1'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	r_disp.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 1
	})!
	if _ := r_disp.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r_disp.status() == .running
}

fn test_non_destructive_resume_file_and_corrupt_wfj1_wfs1() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	if !os.exists('.build') {
		os.mkdir('.build')!
	}
	empty_path := '.build/wf_empty_test.jrn'
	if os.exists(empty_path) {
		os.rm(empty_path)!
	}
	defer {
		if os.exists(empty_path) {
			os.rm(empty_path) or { errors.destroy_error(err) }
		}
	}
	mut ef := os.open_file(empty_path, 'wb')!
	ef.close()

	cfg_file := RunConfig{
		...make_test_cfg(mono, .mark_uncertain)
		journal: journal.JournalConfig{
			durability:       .buffered_write
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 8192
			max_total_bytes:  65536
		}
	}
	if mut re := resume_file(empty_path, cfg_file) {
		re.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	mut ef2 := os.open_file(empty_path, 'rb')!
	mut check_buf := []u8{len: 16}
	n_read := ef2.read(mut check_buf) or {
		errors.destroy_error(err)
		0
	}
	ef2.close()
	unsafe { check_buf.free() }
	assert n_read == 0

	// Invalid WFJ1 inside valid CRC32C journal frame (step_completed with wrong attempt).
	mut j := journal.open_memory(make_test_cfg(mono, .mark_uncertain).journal)!
	defer {
		j.destroy()
	}
	mut buf := []u8{len: 8192}
	defer {
		unsafe { buf.free() }
	}
	n1 := encode_wfj1_into(mut buf, make_test_cfg(mono, .mark_uncertain), WfRecord{
		kind:            .run_started
		run_id:          'run-test-1'
		workflow_name:   'wf-test'
		schema_version:  1
		clock_domain_id: mono.domain_id()
		clock_epoch:     1
		observed_now_ns: 1000
	})!
	_ = j.append(buf[..n1])!
	n2 := encode_wfj1_into(mut buf, make_test_cfg(mono, .mark_uncertain), WfRecord{
		kind:            .step_completed
		idempotency_key: 'missing'
		attempt:         1
		observed_now_ns: 1000
	})!
	_ = j.append(buf[..n2])!
	mut raw_bad := []u8{len: int(j.size_bytes())}
	defer {
		unsafe { raw_bad.free() }
	}
	nb := j.copy_raw_bytes_into(mut raw_bad)!
	if mut rb := resume_memory_from_bytes(raw_bad[..nb], make_test_cfg(mono, .mark_uncertain)) {
		rb.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
}

fn comp_regress_clock(mut ctx bctx.Context, _ string, _ string, _ []u8, ud voidptr) ! {
	ctx.check()!
	unsafe {
		mut p := &u64(ud)
		*p = 500
	}
}

fn comp_fail_always(mut ctx bctx.Context, _ string, _ string, _ []u8, _ voidptr) ! {
	ctx.check()!
	return errors.new_literal(err_step_failed, .unavailable, 'comp handler boom')
}

fn test_compensate_post_handler_clock_regression_and_dedup_fault() ! {
	mut now_val := u64(2000)
	mono := bctx.new_monotonic_source(regressed_now_cb, &now_val, 88)!
	mut ctx := bctx.background()

	// 1. Clock regression inside compensation handler fails err_clock_mismatch (70118)
	// before writing any regressed timestamp and marks run awaiting reconciliation.
	mut r1 := start_memory(make_test_cfg(mono, .mark_uncertain))!
	defer {
		r1.destroy()
	}
	r1.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-reg'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	seq_before := r1.journal_last_seq()
	if _ := r1.compensate(mut ctx, comp_regress_clock, voidptr(&now_val)) {
		assert false
	} else {
		assert errors.code_of(err) == err_clock_mismatch
		errors.destroy_error(err)
	}
	// Only comp_dispatched was appended (no regressed comp_completed).
	assert r1.journal_last_seq() == seq_before + 1
	assert r1.status() == .awaiting_reconciliation

	// 2. Under .retry_if_deduplicated with deduplicated compensation, a write fault on
	// comp_failed keeps status .compensating (symmetric with comp_completed & replay).
	now_val = 2000
	mut r2 := start_memory(make_test_cfg(mono, .retry_if_deduplicated))!
	defer {
		r2.destroy()
	}
	r2.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-dedup-fail'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	r2.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if _ := r2.compensate(mut ctx, comp_fail_always, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r2.status() == .compensating
}

fn test_run_config_u32_table_and_record_headroom_overflow_rejected() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!

	// 1. Table ceilings > max_u32 truncate in WFS1 u32 length fields on 64-bit platforms.
	if u64(max_int) > u64(max_u32) {
		too_big := int(u64(max_u32) + 1)
		mut cfg_steps := make_test_cfg(mono, .mark_uncertain)
		cfg_steps = RunConfig{
			...cfg_steps
			max_steps: too_big
		}
		if _ := cfg_steps.validate() {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}

		mut cfg_timers := make_test_cfg(mono, .mark_uncertain)
		cfg_timers = RunConfig{
			...cfg_timers
			max_timers: too_big
		}
		if _ := cfg_timers.validate() {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}

		mut cfg_comps := make_test_cfg(mono, .mark_uncertain)
		cfg_comps = RunConfig{
			...cfg_comps
			max_compensations: too_big
		}
		if _ := cfg_comps.validate() {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
	}

	// 2. Exact boundary max_journal_wire_record_bytes + 1 passes JournalConfig.validate()
	// on 64-bit, so RunConfig.validate() must reject it directly (while exact boundary passes).
	if u64(max_int) > u64(max_u32) + 8192 {
		jcfg_over_wire := journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: max_journal_wire_record_bytes + 1
			max_total_bytes:  max_journal_wire_record_bytes + 1024
		}
		jcfg_over_wire.validate()!
		cfg_headroom := RunConfig{
			run_id:            'run-overflow'
			workflow_name:     'wf-overflow'
			schema_version:    1
			clock_epoch:       1
			uncertain_policy:  .mark_uncertain
			clock:             mono
			journal:           jcfg_over_wire
			max_steps:         8
			max_timers:        8
			max_compensations: 8
			max_id_bytes:      64
			max_payload_bytes: 512
		}
		if _ := cfg_headroom.validate() {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
		cfg_exact_wire := RunConfig{
			...cfg_headroom
			journal: journal.JournalConfig{
				durability:       .memory_only
				checksum:         .crc32c
				recovery:         .strict_fail
				max_record_bytes: max_journal_wire_record_bytes
				max_total_bytes:  max_journal_wire_record_bytes + 1024
			}
		}
		cfg_exact_wire.validate()!

		// 3. RetryPolicy.max_attempts > max_u32 must be rejected by execute_step validation.
		mut r_ma := start_memory(make_test_cfg(mono, .mark_uncertain))!
		defer {
			r_ma.destroy()
		}
		mut ctx_ma := bctx.background()
		empty_p := []u8{}
		if mut out := r_ma.execute_step(mut ctx_ma, StepSpec{
			step_name:       's-ma'
			idempotency_key: 'k-ma'
			idempotency:     .deduplicated_key
			input:           empty_p
			retry:           resilience.RetryPolicy{
				max_attempts:  int(u64(max_u32) + 1)
				base_delay_ns: 100
				max_delay_ns:  1000
				backoff:       .exponential
				jitter:        .none
				seed:          1
				idempotency:   .deduplicated_key
				clock:         mono
				poll_step:     100
			}
			retry_match:     .retry_transient_categories
		}, step_echo, unsafe { nil }) {
			out.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
	}
}

fn test_corrupt_wfs1_amplification_and_entry_invariants_rejected() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	huge_cap := if u64(max_int) > u64(max_u32) { int(max_u32) } else { 1_000_000 }
	cfg := RunConfig{
		run_id:            'run-wfs1'
		workflow_name:     'wf-wfs1'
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
		max_steps:         huge_cap
		max_timers:        huge_cap
		max_compensations: huge_cap
		max_id_bytes:      64
		max_payload_bytes: 512
	}
	mut r_empty := start_memory(make_test_cfg(mono, .mark_uncertain))!
	defer {
		r_empty.destroy()
	}
	mut snap_buf := []u8{len: 4096}
	defer {
		unsafe { snap_buf.free() }
	}
	// 1. Truncated/amplified WFS1 claiming 0xFFFFFFFF steps, timers, or comps inside a <100B frame
	// must fail closed immediately BEFORE allocating any backing array.
	n_empty := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_empty)!
	cnt_base := int(wfs1_header_len(r_empty.run_id_str, r_empty.workflow_name_str, r_empty.output_bytes) - 12)
	for field_idx in 0 .. 3 {
		mut bad_amp := []u8{len: n_empty}
		for i in 0 .. n_empty {
			bad_amp[i] = snap_buf[i]
		}
		off := cnt_base + field_idx * 4
		bad_amp[off] = u8(0xff)
		bad_amp[off + 1] = u8(0xff)
		bad_amp[off + 2] = u8(0xff)
		bad_amp[off + 3] = u8(0xff)
		if mut ws := decode_wfs1(bad_amp, cfg) {
			ws.destroy()
			unsafe { bad_amp.free() }
			assert false
		} else {
			assert errors.code_of(err) == err_corrupt_history
			errors.destroy_error(err)
		}
		unsafe { bad_amp.free() }
	}

	mut r := start_memory(make_test_cfg(mono, .mark_uncertain))!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-inv'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         []u8{}
	})!
	_ = r.schedule_timer(mut ctx, 't-inv', 500)!

	// 2. WFS1 with non-.registered compensation having attempts == 0 must be rejected.
	r.compensations[0].status = .completed
	r.compensations[0].attempts = 0
	n_bad_comp := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_comp], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.compensations[0].status = .registered

	// 3. WFS1 with timer having fire_at_ns < delay_ns must be rejected.
	r.timers[0].fire_at_ns = 100
	r.timers[0].delay_ns = 500
	n_bad_timer := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_timer], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.timers[0].fire_at_ns = 1500

	// 4. WFS1 lifecycle consistency invariants:
	// (a) fired timer whose fire_at_ns > last_observed_now_ns
	r.timers[0].status = .fired
	n_bad_ft := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_ft], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.timers[0].status = .pending

	// (b) non-contiguous next_timer_seq
	r.next_timer_seq = 99
	n_bad_tseq := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_tseq], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.next_timer_seq = 2

	// (c) .running with had_run_failed = true
	r.had_run_failed = true
	n_bad_rf := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_rf], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.had_run_failed = false

	// (d) .awaiting_reconciliation with zero unresolved items
	r.status_val = .awaiting_reconciliation
	n_bad_aw := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_aw], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}

	// (e) .compensated with uncompleted compensation
	r.status_val = .compensated
	n_bad_cd := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_cd], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.status_val = .running

	// (f) non-.completed with completion output
	r.output_bytes = [u8(`x`)]
	n_bad_out := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_out], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	unsafe { r.output_bytes.free() }
	r.output_bytes = []u8{}

	// (g) .failed without had_run_failed, .compensating without had_comp_started / started comp,
	// non-contiguous next_comp_seq, and out-of-LIFO compensations (c1=.completed, c2=.registered).
	r.status_val = .failed
	r.had_run_failed = false
	n_bad_f := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_f], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.status_val = .compensating
	r.had_comp_started = false
	n_bad_c0 := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_c0], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.had_comp_started = true
	n_bad_c1 := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_c1], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.status_val = .running
	r.had_comp_started = false
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-inv-2'
		idempotency:     .deduplicated_key
		target:          'undo2'
		payload:         []u8{}
	})!
	r.status_val = .compensating
	r.had_comp_started = true
	r.compensations[0].status = .completed
	r.compensations[0].attempts = 1
	n_bad_lifo := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_lifo], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.compensations[0].status = .registered
	r.compensations[0].attempts = 0
	r.status_val = .running
	r.had_comp_started = false

	// (h) non-contiguous next_comp_seq
	r.next_comp_seq = 99
	n_bad_cseq := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_cseq], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	r.next_comp_seq = 3

	// (i) WFS1 v1 backward compatibility: legacy v1 snapshot with non_idempotent step reconciled
	// to .failed_retryable must still decode cleanly (while v2 non_idempotent attempt > 1 fails).
	mut r_st := start_memory(make_test_cfg(mono, .mark_uncertain))!
	defer {
		r_st.destroy()
	}
	r_st.steps << StepEntry{
		step_name:       'ni'.clone()
		idempotency_key: 'k-ni'.clone()
		key_hash:        wf_hash_str('k-ni')
		idempotency:     .non_idempotent
		attempt:         2
		status:          .succeeded
	}
	r_st.step_index.ensure_step_cap(r_st.steps, 1)!
	wf_insert_bucket(mut r_st.step_index.buckets, r_st.steps[0].key_hash, 0)
	n_bad_ni := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_st)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_ni], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	// Construct a valid legacy WFS1 v1 snapshot (no run_flags byte, no has_rng_state byte)
	// containing a non_idempotent step with status = .failed_retryable, attempt = 1.
	r_st.steps[0].attempt = 1
	r_st.steps[0].status = .failed_retryable
	n_v2_ni := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_st)!
	// Convert v2 snapshot bytes -> v1 snapshot bytes:
	// version=1 at [4..6], drop run_flags byte right after status, drop step_flags byte right after error_code.
	mut v1_buf := []u8{cap: n_v2_ni}
	defer {
		unsafe { v1_buf.free() }
	}
	// Header up to status: magic(4)+ver(2)+run_id(1+10)+wf_name(1+7)+schema(4)+dom(8)+epoch(8)+last_obs(8)+status(1) = 54
	run_flags_off := 4 + 2 + int(wf_str_encoded_len(r_st.run_id_str)) +
		int(wf_str_encoded_len(r_st.workflow_name_str)) + 4 + 8 + 8 + 8 + 1
	// After run_flags(1): next_timer(8)+next_comp(8)+run_err(4)+output(1)+step_count(4) +
	// step_name(1+2)+key(1+4)+idem(1)+eff(8)+input(1)+attempt(4)+status(1)+err(4)
	step_flags_off := run_flags_off + 1 + 8 + 8 + 4 + 1 + 4 +
		int(wf_str_encoded_len(r_st.steps[0].step_name)) +
		int(wf_str_encoded_len(r_st.steps[0].idempotency_key)) + 1 + 8 + 1 + 4 + 1 + 4
	for i in 0 .. n_v2_ni {
		if i == run_flags_off || i == step_flags_off {
			continue
		}
		v1_buf << snap_buf[i]
	}
	v1_buf[4] = u8(1)
	v1_buf[5] = u8(0)
	mut ws_v1 := decode_wfs1(v1_buf, make_test_cfg(mono, .mark_uncertain))!
	assert ws_v1.steps.len == 1 && ws_v1.steps[0].status == .failed_retryable
		&& !ws_v1.steps[0].has_rng_state
	ws_v1.destroy()

	// Invalid step_flags bit (0x04) in v2 snapshot must be rejected.
	snap_buf[step_flags_off] = u8(0x04)
	if mut ws := decode_wfs1(snap_buf[..n_v2_ni], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}

	// 0.2.0 v1->v2 migrated snapshot: non_idempotent step reconciled to .failed_retryable on attempt 1
	// with flags == 1 must decode cleanly and normalize has_rng_state = false, unbudgeted_retry = true.
	snap_buf[step_flags_off] = u8(0x01)
	mut ws_v2_mig := decode_wfs1(snap_buf[..n_v2_ni], make_test_cfg(mono, .mark_uncertain))!
	assert ws_v2_mig.steps.len == 1 && !ws_v2_mig.steps[0].has_rng_state
		&& ws_v2_mig.steps[0].unbudgeted_retry
	ws_v2_mig.destroy()

	// Legacy v1 .awaiting_reconciliation snapshot with a started/uncertain compensation must infer
	// had_comp_started = true so reconcile_compensation -> checkpoint() -> reopen round-trips cleanly.
	mut r_v1c := start_memory(make_test_cfg(mono, .mark_uncertain))!
	defer {
		r_v1c.destroy()
	}
	r_v1c.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-v1'
		idempotency:     .non_idempotent
		target:          'undo'
		payload:         []u8{}
	})!
	r_v1c.status_val = .awaiting_reconciliation
	r_v1c.had_comp_started = true
	r_v1c.compensations[0].status = .uncertain
	r_v1c.compensations[0].attempts = 1
	n_v2_c := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_v1c)!
	mut v1c_buf := []u8{cap: n_v2_c}
	defer {
		unsafe { v1c_buf.free() }
	}
	c_run_flags_off := 4 + 2 + int(wf_str_encoded_len(r_v1c.run_id_str)) +
		int(wf_str_encoded_len(r_v1c.workflow_name_str)) + 4 + 8 + 8 + 8 + 1
	for i in 0 .. n_v2_c {
		if i == c_run_flags_off {
			continue
		}
		v1c_buf << snap_buf[i]
	}
	v1c_buf[4] = u8(1)
	v1c_buf[5] = u8(0)
	mut ws_v1c := decode_wfs1(v1c_buf, make_test_cfg(mono, .mark_uncertain))!
	assert ws_v1c.had_comp_started && ws_v1c.status == .awaiting_reconciliation
	ws_v1c.destroy()
	mut j_v1c := journal.open_memory(make_test_cfg(mono, .mark_uncertain).journal)!
	defer {
		j_v1c.destroy()
	}
	mut j_v1c_snap := j_v1c.snapshot(v1c_buf)!
	j_v1c_snap.destroy()
	mut raw_v1c := []u8{len: int(j_v1c.size_bytes())}
	defer {
		unsafe { raw_v1c.free() }
	}
	nv1c := j_v1c.copy_raw_bytes_into(mut raw_v1c)!
	mut r_v1c_re := resume_memory_from_bytes(raw_v1c[..nv1c], make_test_cfg(mono, .mark_uncertain))!
	defer {
		r_v1c_re.destroy()
	}
	assert r_v1c_re.status() == .awaiting_reconciliation
	r_v1c_re.reconcile_compensation(mut ctx, 'c-v1', .failed_retryable, 0)!
	assert r_v1c_re.status() == .compensating
	_ = r_v1c_re.checkpoint()!
	mut raw_v1c_2 := []u8{len: int(r_v1c_re.journal_size_bytes())}
	defer {
		unsafe { raw_v1c_2.free() }
	}
	nv1c2 := r_v1c_re.copy_journal_bytes_into(mut raw_v1c_2)!
	mut r_v1c_re2 := resume_memory_from_bytes(raw_v1c_2[..nv1c2], make_test_cfg(mono,
		.mark_uncertain))!
	defer {
		r_v1c_re2.destroy()
	}
	assert r_v1c_re2.status() == .compensating

	// Migrated 0.2.0 v2 snapshots with had_comp_started == false despite executed compensation:
	// (1) snapshot-only .compensating recovers cleanly, and (2) .awaiting_reconciliation +
	// comp_reconciled tail replays cleanly to .compensating (never .running).
	r_v1c.had_comp_started = false
	r_v1c.status_val = .compensating
	r_v1c.compensations[0].status = .failed
	r_v1c.compensations[0].attempts = 1
	n_mig_cmp := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_v1c)!
	mut ws_mig_cmp := decode_wfs1(snap_buf[..n_mig_cmp], make_test_cfg(mono, .mark_uncertain))!
	assert ws_mig_cmp.had_comp_started && ws_mig_cmp.status == .compensating
	ws_mig_cmp.destroy()

	r_v1c.had_comp_started = false
	r_v1c.status_val = .awaiting_reconciliation
	r_v1c.compensations[0].status = .uncertain
	r_v1c.compensations[0].attempts = 1
	n_mig_aw := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_v1c)!
	mut j_mig := journal.open_memory(make_test_cfg(mono, .mark_uncertain).journal)!
	defer {
		j_mig.destroy()
	}
	mut j_mig_snap := j_mig.snapshot(snap_buf[..n_mig_aw])!
	j_mig_snap.destroy()
	mut tail_buf := []u8{len: 512}
	defer {
		unsafe { tail_buf.free() }
	}
	n_tail := encode_wfj1_into(mut tail_buf, make_test_cfg(mono, .mark_uncertain), WfRecord{
		kind:            .comp_reconciled
		idempotency_key: 'c-v1'
		resolved_status: .failed_retryable
		error_code:      0
		observed_now_ns: 1000
	})!
	_ = j_mig.append(tail_buf[..n_tail])!
	mut raw_mig := []u8{len: int(j_mig.size_bytes())}
	defer {
		unsafe { raw_mig.free() }
	}
	n_raw_mig := j_mig.copy_raw_bytes_into(mut raw_mig)!
	mut r_mig := resume_memory_from_bytes(raw_mig[..n_raw_mig], make_test_cfg(mono,
		.mark_uncertain))!
	defer {
		r_mig.destroy()
	}
	assert r_mig.status() == .compensating && r_mig.had_comp_started

	// .awaiting_reconciliation with had_comp_started == true, zero executed compensations,
	// and an unresolved step must be rejected (inconsistent compensation history flag).
	r_v1c.had_comp_started = true
	r_v1c.status_val = .awaiting_reconciliation
	r_v1c.compensations[0].status = .registered
	r_v1c.compensations[0].attempts = 0
	r_v1c.steps << StepEntry{
		step_name:       's-aw'.clone()
		idempotency_key: 'k-aw'.clone()
		key_hash:        wf_hash_str('k-aw')
		idempotency:     .non_idempotent
		attempt:         1
		status:          .uncertain
	}
	r_v1c.step_index.ensure_step_cap(r_v1c.steps, 1)!
	wf_insert_bucket(mut r_v1c.step_index.buckets, r_v1c.steps[0].key_hash, 0)
	n_bad_aw_flag := encode_wfs1_into(mut snap_buf, make_test_cfg(mono, .mark_uncertain), &r_v1c)!
	if mut ws := decode_wfs1(snap_buf[..n_bad_aw_flag], make_test_cfg(mono, .mark_uncertain)) {
		ws.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}

	// 5. WFJ1 timer_scheduled with fire_at_ns != observed_now_ns + delay_ns and
	// step_failed_retryable with next_retry_at_ns < observed_now_ns must be rejected.
	mut rec_buf := []u8{len: 512}
	defer {
		unsafe { rec_buf.free() }
	}
	nr := encode_wfj1_into(mut rec_buf, make_test_cfg(mono, .mark_uncertain), WfRecord{
		kind:            .timer_scheduled
		timer_id:        't-bad'
		timer_seq:       1
		delay_ns:        500
		fire_at_ns:      9999
		observed_now_ns: 1000
	})!
	if mut wfrec := decode_wfj1(rec_buf[..nr], make_test_cfg(mono, .mark_uncertain)) {
		wfrec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
	nr2 := encode_wfj1_into(mut rec_buf, make_test_cfg(mono, .mark_uncertain), WfRecord{
		kind:             .step_failed_retryable
		idempotency_key:  'k-bad'
		attempt:          1
		error_code:       503
		rng_state:        1
		next_retry_at_ns: 999
		observed_now_ns:  1000
	})!
	if mut wfrec := decode_wfj1(rec_buf[..nr2], make_test_cfg(mono, .mark_uncertain)) {
		wfrec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
}

struct ReentrantRunCtx {
mut:
	r               &Run = unsafe { nil }
	step_err_code   int
	fail_err_code   int
	close_err_code  int
	comp_err_code   int
	reg_err_code    int
	classify_err    int
	comp_exec_count int
	fail_step       bool
}

fn step_reentrant(mut ctx bctx.Context, att StepAttempt, ud voidptr) !StepResult {
	ctx.check()!
	mut rc := unsafe { &ReentrantRunCtx(ud) }
	if rc.r != unsafe { nil } {
		empty_p := []u8{}
		if mut out := rc.r.execute_step(mut ctx, StepSpec{
			step_name:       'nested'
			idempotency_key: 'k-nested'
			idempotency:     .deduplicated_key
			input:           empty_p
			retry_match:     .never_retry
		}, step_echo, unsafe { nil }) {
			out.destroy()
		} else {
			rc.step_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		if _ := rc.r.fail(mut ctx, 500) {
		} else {
			rc.fail_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		if _ := rc.r.close() {
		} else {
			rc.close_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		rc.r.destroy()
	}
	if rc.fail_step {
		return errors.new_literal(9001, .unavailable, 'transient reentrant step fail')
	}
	return step_result_from_bytes(att.input)
}

fn classify_reentrant(_ IError, ud voidptr) bool {
	mut rc := unsafe { &ReentrantRunCtx(ud) }
	if rc.r != unsafe { nil } {
		mut bg := bctx.background()
		if _ := rc.r.fail(mut bg, 501) {
		} else {
			rc.classify_err = errors.code_of(err)
			errors.destroy_error(err)
		}
		rc.r.destroy()
	}
	return true
}

fn comp_reentrant(mut ctx bctx.Context, _ string, _ string, _ []u8, ud voidptr) ! {
	ctx.check()!
	mut rc := unsafe { &ReentrantRunCtx(ud) }
	rc.comp_exec_count++
	if rc.r != unsafe { nil } && rc.comp_exec_count == 1 {
		if _ := rc.r.compensate(mut ctx, comp_reentrant, ud) {
		} else {
			rc.comp_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		empty_p := []u8{}
		if _ := rc.r.register_compensation(mut ctx, CompensationSpec{
			idempotency_key: 'c-nested'
			idempotency:     .deduplicated_key
			target:          'undo2'
			payload:         empty_p
		}) {
		} else {
			rc.reg_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		rc.r.destroy()
	}
}

fn test_workflow_reentrant_callbacks_rejected_without_uaf() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut rc := ReentrantRunCtx{
		r: &r
	}
	inp := [u8(`o`), `k`]
	defer {
		unsafe { inp.free() }
	}
	// 1. Re-entrant calls (including destroy()) inside StepFn must fail closed with err_invalid_state.
	mut out := r.execute_step(mut ctx, StepSpec{
		step_name:       'outer'
		idempotency_key: 'k-outer'
		idempotency:     .non_idempotent
		input:           inp
		retry_match:     .never_retry
	}, step_reentrant, voidptr(&rc))!
	defer {
		out.destroy()
	}
	assert rc.step_err_code == err_invalid_state
	assert rc.fail_err_code == err_invalid_state
	assert rc.close_err_code == err_invalid_state
	assert r.is_initialized() && r.status() == .running
	assert out.disposition == .executed && out.payload_view().len == 2

	// 2. Re-entrant calls inside RetryClassifyFn must fail closed with err_invalid_state.
	rc.fail_step = true
	mut out_ret := r.execute_step(mut ctx, StepSpec{
		step_name:       'outer-ret'
		idempotency_key: 'k-outer-ret'
		idempotency:     .deduplicated_key
		input:           inp
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          7
			idempotency:   .deduplicated_key
			clock:         mono
			poll_step:     100
		}
		retry_match:     .use_predicate
		classify_retry:  classify_reentrant
		classify_data:   voidptr(&rc)
	}, step_reentrant, voidptr(&rc))!
	defer {
		out_ret.destroy()
	}
	assert rc.classify_err == err_invalid_state
	assert r.is_initialized() && out_ret.disposition == .scheduled_retry

	// 3. Re-entrant calls (including recursive compensate() and destroy()) inside CompensationFn must fail closed.
	empty_p := []u8{}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-nonidem'
		idempotency:     .non_idempotent
		target:          'undo'
		payload:         empty_p
	})!
	crep := r.compensate(mut ctx, comp_reentrant, voidptr(&rc))!
	assert rc.comp_err_code == err_invalid_state
	assert rc.reg_err_code == err_invalid_state
	assert rc.comp_exec_count == 1
	assert crep.executed_count == 1 && r.status() == .compensated
}

fn assert_corrupt_wfj1_sequence(mono bctx.MonotonicClockRef, recs []WfRecord) ! {
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut j := journal.open_memory(cfg.journal)!
	defer {
		j.destroy()
	}
	mut buf := []u8{len: 8192}
	defer {
		unsafe { buf.free() }
	}
	for i in 0 .. recs.len {
		n := encode_wfj1_into(mut buf, cfg, recs[i])!
		_ = j.append(buf[..n])!
	}
	mut raw := []u8{len: int(j.size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	nb := j.copy_raw_bytes_into(mut raw)!
	if mut r := resume_memory_from_bytes(raw[..nb], cfg) {
		r.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_history
		errors.destroy_error(err)
	}
}

fn test_corrupt_journal_replay_state_machine_violations_rejected() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	start_rec := WfRecord{
		kind:            .run_started
		run_id:          'run-test-1'
		workflow_name:   'wf-test'
		schema_version:  1
		clock_domain_id: mono.domain_id()
		clock_epoch:     1
		observed_now_ns: 1000
	}
	empty_p := []u8{}

	// (a) step_dispatched before run_started
	mut seq_a := [
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		start_rec,
	]
	defer {
		unsafe { seq_a.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_a)!

	// (b) first step_dispatched with attempt != 1
	mut seq_b := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         2
			observed_now_ns: 1000
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_b.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_b)!

	// (c) step_dispatched resurrecting terminal .succeeded step
	mut seq_c := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .step_completed
			idempotency_key: 'k'
			attempt:         1
			observed_now_ns: 1000
			result_payload:  empty_p
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         2
			observed_now_ns: 1000
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_c.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_c)!

	// (d) step_dispatched double-dispatching .non_idempotent step without reconciliation
	mut seq_d := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         2
			observed_now_ns: 1000
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_d.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_d)!

	// (e) step_dispatched retry with gapped attempt number (1 -> 3)
	mut seq_e := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:             .step_failed_retryable
			idempotency_key:  'k'
			attempt:          1
			error_code:       503
			rng_state:        1
			next_retry_at_ns: 1000
			observed_now_ns:  1000
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         3
			observed_now_ns: 1000
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_e.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_e)!

	// (f) step_reconciled with mismatched attempt
	mut seq_f := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .step_reconciled
			idempotency_key: 'k'
			resolved_status: .succeeded
			attempt:         2
			observed_now_ns: 1000
			result_payload:  empty_p
		},
	]
	defer {
		unsafe { seq_f.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_f)!

	// (g) comp_dispatched resurrecting completed compensation
	mut seq_g := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .comp_completed
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         2
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_g.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_g)!

	// (h) comp_completed with mismatched attempt
	mut seq_h := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .comp_completed
			idempotency_key: 'c1'
			attempt:         2
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_h.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_h)!

	// (i) run_canceled after terminal run_completed
	mut seq_i := [
		start_rec,
		WfRecord{
			kind:            .run_completed
			observed_now_ns: 1000
			output:          empty_p
		},
		WfRecord{
			kind:            .run_canceled
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_i.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_i)!

	// (j) run_completed while a step is still .pending
	mut seq_j := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .run_completed
			observed_now_ns: 1000
			output:          empty_p
		},
	]
	defer {
		unsafe { seq_j.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_j)!

	// (k) run_compensated while a compensation is still .registered
	mut seq_k := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .run_compensated
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_k.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_k)!

	// (l) non_idempotent step -> step_failed_retryable
	mut seq_l := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:             .step_failed_retryable
			idempotency_key:  'k'
			attempt:          1
			error_code:       503
			rng_state:        1
			next_retry_at_ns: 1500
			observed_now_ns:  1000
		},
	]
	defer {
		unsafe { seq_l.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_l)!

	// (m) early retry dispatch before next_retry_at_ns
	mut seq_m := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:             .step_failed_retryable
			idempotency_key:  'k'
			attempt:          1
			error_code:       503
			rng_state:        1
			next_retry_at_ns: 2000
			observed_now_ns:  1000
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .deduplicated_key
			attempt:         2
			observed_now_ns: 1500
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_m.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_m)!

	// (n) step_completed after run_failed
	mut seq_n := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's'
			idempotency_key: 'k'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .run_failed
			error_code:      500
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .step_completed
			idempotency_key: 'k'
			attempt:         1
			observed_now_ns: 1000
			result_payload:  empty_p
		},
	]
	defer {
		unsafe { seq_n.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_n)!

	// (o) new step_dispatched while non_idempotent step is still unresolved
	mut seq_o := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's1'
			idempotency_key: 'k1'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's2'
			idempotency_key: 'k2'
			idempotency:     .deduplicated_key
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
	]
	defer {
		unsafe { seq_o.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_o)!

	// (p) out-of-LIFO comp_dispatched (c1 before c2)
	mut seq_p := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo1'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .comp_registered
			comp_seq:        2
			idempotency_key: 'c2'
			idempotency:     .deduplicated_key
			target:          'undo2'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_p.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_p)!

	// (q) non-contiguous timer_seq = 2 on first timer
	mut seq_q := [
		start_rec,
		WfRecord{
			kind:            .timer_scheduled
			timer_id:        't1'
			timer_seq:       2
			delay_ns:        500
			fire_at_ns:      1500
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_q.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_q)!

	// (r) timer_fired before fire_at_ns
	mut seq_r := [
		start_rec,
		WfRecord{
			kind:            .timer_scheduled
			timer_id:        't1'
			timer_seq:       1
			delay_ns:        500
			fire_at_ns:      1500
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .timer_fired
			timer_id:        't1'
			observed_now_ns: 1200
		},
	]
	defer {
		unsafe { seq_r.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_r)!

	// (s) run_canceled from .compensating when no compensation is in-flight/uncertain
	mut seq_s := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .comp_failed
			idempotency_key: 'c1'
			attempt:         1
			error_code:      500
			observed_now_ns: 1000
		},
		WfRecord{
			kind:            .run_canceled
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_s.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_s)!

	// (t) timer_scheduled while non_idempotent step is still unresolved
	mut seq_t := [
		start_rec,
		WfRecord{
			kind:            .step_dispatched
			step_name:       's1'
			idempotency_key: 'k1'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .timer_scheduled
			timer_id:        't1'
			timer_seq:       1
			delay_ns:        500
			fire_at_ns:      1500
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_t.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_t)!

	// (u) comp_dispatched directly from .running while non_idempotent step is unresolved
	mut seq_u := [
		start_rec,
		WfRecord{
			kind:            .comp_registered
			comp_seq:        1
			idempotency_key: 'c1'
			idempotency:     .deduplicated_key
			target:          'undo'
			observed_now_ns: 1000
			payload:         empty_p
		},
		WfRecord{
			kind:            .step_dispatched
			step_name:       's1'
			idempotency_key: 'k1'
			idempotency:     .non_idempotent
			attempt:         1
			observed_now_ns: 1000
			input:           empty_p
		},
		WfRecord{
			kind:            .comp_dispatched
			idempotency_key: 'c1'
			attempt:         1
			observed_now_ns: 1000
		},
	]
	defer {
		unsafe { seq_u.free() }
	}
	assert_corrupt_wfj1_sequence(mono, seq_u)!
}

fn test_fail_then_comp_crash_reconcile_live_vs_replay_parity() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	empty_p := []u8{}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c1'
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         empty_p
	})!
	// Step k1 crashes after dispatch -> run becomes .awaiting_reconciliation.
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc := TestCtx{}
	if mut out := r.execute_step(mut ctx, StepSpec{
		step_name:       'pay'
		idempotency_key: 'k1'
		idempotency:     .non_idempotent
		input:           empty_p
		retry_match:     .never_retry
	}, step_echo, voidptr(&tc)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r.status() == .awaiting_reconciliation
	// Reopen to clear journal write fence after injected fault, then fail() -> .failed.
	mut raw1 := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw1.free() }
	}
	n1 := r.copy_journal_bytes_into(mut raw1)!
	mut r2 := resume_memory_from_bytes(raw1[..n1], cfg)!
	defer {
		r2.destroy()
	}
	assert r2.status() == .awaiting_reconciliation
	r2.fail(mut ctx, 500)!
	assert r2.status() == .failed

	// Compensation c1 crashes after comp_dispatched -> .awaiting_reconciliation.
	r2.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc_comp := TestCtx{
		comp_log: []string{cap: 4}
	}
	defer {
		unsafe {
			if tc_comp.comp_log.cap > 0 {
				tc_comp.comp_log.free()
			}
		}
	}
	if _ := r2.compensate(mut ctx, comp_record, voidptr(&tc_comp)) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert r2.status() == .awaiting_reconciliation

	// Reopen, reconcile c1 -> live, journal replay, and WFS1 snapshot replay must ALL agree on .compensating.
	mut raw2 := []u8{len: int(r2.journal_size_bytes())}
	defer {
		unsafe { raw2.free() }
	}
	n2 := r2.copy_journal_bytes_into(mut raw2)!
	mut r3 := resume_memory_from_bytes(raw2[..n2], cfg)!
	defer {
		r3.destroy()
	}
	assert r3.status() == .awaiting_reconciliation
	r3.reconcile_compensation(mut ctx, 'c1', .succeeded, 0)!
	assert r3.status() == .compensating

	mut raw3 := []u8{len: int(r3.journal_size_bytes())}
	defer {
		unsafe { raw3.free() }
	}
	n3 := r3.copy_journal_bytes_into(mut raw3)!
	mut r3_replay := resume_memory_from_bytes(raw3[..n3], cfg)!
	defer {
		r3_replay.destroy()
	}
	assert r3_replay.status() == .compensating

	_ = r3.checkpoint()!
	mut raw4 := []u8{len: int(r3.journal_size_bytes())}
	defer {
		unsafe { raw4.free() }
	}
	n4 := r3.copy_journal_bytes_into(mut raw4)!
	mut r3_snap := resume_memory_from_bytes(raw4[..n4], cfg)!
	defer {
		r3_snap.destroy()
	}
	assert r3_snap.status() == .compensating

	crep := r3_snap.compensate(mut ctx, comp_record, voidptr(&tc_comp))!
	assert crep.executed_count == 0 && crep.skipped_count == 1 && r3_snap.status() == .compensated
}

fn test_execute_step_with_budget_releases_token_on_retry_commit_failure() ! {
	mut ctx := bctx.background()
	empty_p := []u8{}

	// (a) fire_at_ns overflow must release acquired retry budget token.
	mut clk_ov := clock.new_manual_clock(clock.now_utc(), max_u64 - 5)!
	defer {
		clk_ov.destroy()
	}
	mono_ov := clk_ov.monotonic_source()!
	mut r_ov := start_memory(make_test_cfg(mono_ov, .mark_uncertain))!
	defer {
		r_ov.destroy()
	}
	mut quota_ov := resources.new_quota(resources.finite_limit(1))!
	mut tc_ov := TestCtx{
		fail_first: 1
		fail_code:  503
		fail_cat:   .unavailable
	}
	if mut out := r_ov.execute_step_with_budget(mut ctx, StepSpec{
		step_name:       'ov'
		idempotency_key: 'k-ov'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_ov
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}, mut quota_ov, step_echo, voidptr(&tc_ov)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	assert (quota_ov.remaining() or { u64(0) }) == 1

	// (b) Pre-write journal max_total_bytes (err_limit_exceeded) on step_failed_retryable
	// AFTER step_dispatched succeeded and StepFn executed must release acquired retry token.
	mut clk_lim := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk_lim.destroy()
	}
	mono_lim := clk_lim.monotonic_source()!
	mut cfg_lim := make_test_cfg(mono_lim, .mark_uncertain)
	cfg_lim = RunConfig{
		...cfg_lim
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 512
			max_total_bytes:  640
		}
		max_id_bytes:      32
		max_payload_bytes: 64
	}
	mut r_lim := start_memory(cfg_lim)!
	defer {
		r_lim.destroy()
	}
	mut quota_lim := resources.new_quota(resources.finite_limit(1))!
	mut tc_lim := TestCtx{
		fail_first: 1
		fail_code:  503
		fail_cat:   .unavailable
	}
	pad_in := []u8{len: 64, init: u8(`p`)}
	defer {
		unsafe { pad_in.free() }
	}
	// Fill journal so step_dispatched fits (~607 <= 640) and StepFn executes,
	// while step_failed_retryable (~689 > 640) trips pre-write err_limit_exceeded.
	_ = r_lim.schedule_timer(mut ctx, 't-pad-1', 100)!
	_ = r_lim.schedule_timer(mut ctx, 't-pad-2', 100)!
	_ = r_lim.schedule_timer(mut ctx, 't-pad-3', 100)!
	_ = r_lim.schedule_timer(mut ctx, 't-pad-4', 100)!
	if mut out := r_lim.execute_step_with_budget(mut ctx, StepSpec{
		step_name:       'lim'
		idempotency_key: 'k-lim'
		idempotency:     .deduplicated_key
		input:           pad_in
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_lim
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}, mut quota_lim, step_echo, voidptr(&tc_lim)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert tc_lim.calls == 1
	assert (r_lim.step_receipt('k-lim') or {
		assert false
		return
	}).status == .uncertain
	assert (quota_lim.remaining() or { u64(0) }) == 1

	// (b2) Recovery dispatch on .uncertain deduplicated step failing pre-write err_limit_exceeded
	// releases recovery token, and repeated retries against a fenced journal do NOT drain quota.
	mut raw_lim := []u8{len: int(r_lim.journal_size_bytes())}
	defer {
		unsafe { raw_lim.free() }
	}
	n_lim := r_lim.copy_journal_bytes_into(mut raw_lim)!
	mut cfg_lim_dedup := RunConfig{
		...cfg_lim
		uncertain_policy: .retry_if_deduplicated
	}
	mut r_lim_dedup := resume_memory_from_bytes(raw_lim[..n_lim], cfg_lim_dedup)!
	defer {
		r_lim_dedup.destroy()
	}
	mut tc_rec_lim := TestCtx{}
	if mut out := r_lim_dedup.execute_step_with_budget(mut ctx, StepSpec{
		step_name:       'lim'
		idempotency_key: 'k-lim'
		idempotency:     .deduplicated_key
		input:           pad_in
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_lim
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}, mut quota_lim, step_echo, voidptr(&tc_rec_lim)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert tc_rec_lim.calls == 0 && (quota_lim.remaining() or { u64(0) }) == 1

	mut r_fence := start_memory(make_test_cfg(mono_lim, .retry_if_deduplicated))!
	defer {
		r_fence.destroy()
	}
	r_fence.set_journal_fault(pages.FaultSpec{
		kind:       .torn_write
		lifetime:   .one_shot
		after_ops:  2
		torn_bytes: 8
	})!
	mut quota_f := resources.new_quota(resources.finite_limit(3))!
	mut tc_f := TestCtx{
		fail_first: 1
		fail_code:  503
		fail_cat:   .unavailable
	}
	fence_spec := StepSpec{
		step_name:       'fence'
		idempotency_key: 'k-fence'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_lim
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}
	if mut out := r_fence.execute_step_with_budget(mut ctx, fence_spec, mut quota_f, step_echo,
		voidptr(&tc_f)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	// torn_write is ambiguous (may write full frame when torn_bytes >= frame.len), so it retains 1 token (3 -> 2)
	// and fences the journal; subsequent retries on the fenced journal must NOT drain quota (2 -> 2 -> 2 -> 2).
	assert (quota_f.remaining() or { u64(0) }) == 2
	for _ in 0 .. 3 {
		if mut out := r_fence.execute_step_with_budget(mut ctx, fence_spec, mut quota_f,
			step_echo, voidptr(&tc_f)) {
			out.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_io_failed
			errors.destroy_error(err)
		}
	}
	assert tc_f.calls == 1 && (quota_f.remaining() or { u64(0) }) == 2

	// (b3) Transient non-fencing compact() failure (io_read_error) must NOT fence subsequent budgeted retries.
	mut r_cmp := start_memory(make_test_cfg(mono_lim, .mark_uncertain))!
	defer {
		r_cmp.destroy()
	}
	r_cmp.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc_cmp := TestCtx{}
	if mut out := r_cmp.execute_step(mut ctx, fence_spec, step_echo, voidptr(&tc_cmp)) {
		out.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	r_cmp.reconcile_step(mut ctx, 'k-fence', .failed_retryable, 503, empty_p)!
	_ = r_cmp.checkpoint()!
	_ = r_cmp.schedule_timer(mut ctx, 't-after-ckpt', 500)!
	r_cmp.set_journal_fault(pages.FaultSpec{
		kind:      .io_read_error
		lifetime:  .one_shot
		after_ops: 1
	})!
	if _ := r_cmp.compact() {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	mut quota_cmp := resources.new_quota(resources.finite_limit(1))!
	mut out_cmp := r_cmp.execute_step_with_budget(mut ctx, fence_spec, mut quota_cmp,
		step_echo, voidptr(&tc_cmp))!
	defer {
		out_cmp.destroy()
	}
	assert out_cmp.disposition == .executed && (quota_cmp.remaining() or { u64(99) }) == 0

	// (c) Ambiguous post-write io_sync_error under .fsync_data must conservatively RETAIN acquired token.
	mut clk_io := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk_io.destroy()
	}
	mono_io := clk_io.monotonic_source()!
	if !os.exists('.build') {
		os.mkdir('.build')!
	}
	sync_path := '.build/wf_sync_quota_test.jrn'
	if os.exists(sync_path) {
		os.rm(sync_path)!
	}
	defer {
		if os.exists(sync_path) {
			os.rm(sync_path) or { errors.destroy_error(err) }
		}
	}
	mut cfg_sync := make_test_cfg(mono_io, .mark_uncertain)
	cfg_sync = RunConfig{
		...cfg_sync
		journal: journal.JournalConfig{
			durability:       .fsync_data
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 8192
			max_total_bytes:  65536
		}
	}
	mut r_io := start_file(sync_path, cfg_sync)!
	defer {
		r_io.destroy()
	}
	mut quota_io := resources.new_quota(resources.finite_limit(1))!
	mut tc_io := TestCtx{
		fail_first: 1
		fail_code:  503
		fail_cat:   .unavailable
	}
	r_io.set_journal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut out := r_io.execute_step_with_budget(mut ctx, StepSpec{
		step_name:       'io'
		idempotency_key: 'k-io'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_io
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}, mut quota_io, step_echo, voidptr(&tc_io)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert (quota_io.remaining() or { u64(99) }) == 0

	// (d) Uncertain step reconciled to .failed_retryable must charge quota on retry (live and post-checkpoint).
	mut r_rec := start_memory(make_test_cfg(mono_io, .mark_uncertain))!
	defer {
		r_rec.destroy()
	}
	r_rec.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc_rec := TestCtx{}
	rec_spec := StepSpec{
		step_name:       'rec-q'
		idempotency_key: 'k-rec-q'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           resilience.RetryPolicy{
			max_attempts:  3
			base_delay_ns: 100
			max_delay_ns:  1000
			backoff:       .exponential
			jitter:        .none
			seed:          1
			idempotency:   .deduplicated_key
			clock:         mono_io
			poll_step:     100
		}
		retry_match:     .retry_transient_categories
	}
	if mut out := r_rec.execute_step(mut ctx, rec_spec, step_echo, voidptr(&tc_rec)) {
		out.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	mut raw_rec := []u8{len: int(r_rec.journal_size_bytes())}
	defer {
		unsafe { raw_rec.free() }
	}
	n_rec := r_rec.copy_journal_bytes_into(mut raw_rec)!
	mut r_rec2 := resume_memory_from_bytes(raw_rec[..n_rec], make_test_cfg(mono_io, .mark_uncertain))!
	defer {
		r_rec2.destroy()
	}
	r_rec2.reconcile_step(mut ctx, 'k-rec-q', .failed_retryable, 503, empty_p)!
	mut zero_q := resources.new_quota(resources.finite_limit(0))!
	if mut out := r_rec2.execute_step_with_budget(mut ctx, rec_spec, mut zero_q, step_echo,
		voidptr(&tc_rec)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_retry_budget_exhausted
		errors.destroy_error(err)
	}
	// Must persist across WFS1 checkpoint + reopen too.
	_ = r_rec2.checkpoint()!
	mut raw_rec_s := []u8{len: int(r_rec2.journal_size_bytes())}
	defer {
		unsafe { raw_rec_s.free() }
	}
	n_rec_s := r_rec2.copy_journal_bytes_into(mut raw_rec_s)!
	mut r_rec3 := resume_memory_from_bytes(raw_rec_s[..n_rec_s], make_test_cfg(mono_io,
		.mark_uncertain))!
	defer {
		r_rec3.destroy()
	}
	if mut out := r_rec3.execute_step_with_budget(mut ctx, rec_spec, mut zero_q, step_echo,
		voidptr(&tc_rec)) {
		out.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_retry_budget_exhausted
		errors.destroy_error(err)
	}
	// Pre-hardening 0.2.0 WFS1 v2 snapshot with flags == 0 (has_rng_state == false, status == .failed_retryable)
	// must ALSO infer unbudgeted_retry == true and charge quota.
	r_rec3.steps[0].unbudgeted_retry = false
	mut leg_snap := []u8{len: 4096}
	defer {
		unsafe { leg_snap.free() }
	}
	n_leg := encode_wfs1_into(mut leg_snap, make_test_cfg(mono_io, .mark_uncertain), &r_rec3)!
	mut ws_leg := decode_wfs1(leg_snap[..n_leg], make_test_cfg(mono_io, .mark_uncertain))!
	assert ws_leg.steps.len == 1 && ws_leg.steps[0].unbudgeted_retry
	ws_leg.destroy()
}

fn step_fail_huge_neg_code(mut ctx bctx.Context, _ StepAttempt, _ voidptr) !StepResult {
	ctx.check()!
	return errors.new_literal(int(i64(min_i32) - 99), .unavailable, 'huge negative error code')
}

fn comp_fail_huge_code(mut ctx bctx.Context, _ string, _ string, _ []u8, _ voidptr) ! {
	ctx.check()!
	return errors.new_literal(int(i64(min_i32) - 77), .unavailable, 'huge comp error code')
}

fn step_fail_huge_code(mut ctx bctx.Context, _ StepAttempt, _ voidptr) !StepResult {
	ctx.check()!
	return errors.new_literal(int(i64(max_i32) + 99), .conflict, 'huge error code')
}

fn test_error_code_i32_bounds_and_live_reopen_parity() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	empty_p := []u8{}

	if i64(max_int) > i64(max_i32) {
		huge_pos := int(i64(max_i32) + 1)
		huge_neg := int(i64(min_i32) - 1)

		// 1. fail() rejects out-of-i32 error_code atomically before journal append.
		mut r := start_memory(cfg)!
		defer {
			r.destroy()
		}
		seq0 := r.journal_last_seq()
		if _ := r.fail(mut ctx, huge_pos) {
			assert false
		} else {
			assert errors.code_of(err) == err_overflow
			errors.destroy_error(err)
		}
		assert r.journal_last_seq() == seq0 && r.status() == .running

		// 2. reconcile_step() and reconcile_compensation() reject out-of-i32 error_code atomically.
		r.register_compensation(mut ctx, CompensationSpec{
			idempotency_key: 'c-code'
			idempotency:     .deduplicated_key
			target:          'undo'
			payload:         empty_p
		})!
		r.set_journal_fault(pages.FaultSpec{
			kind:      .io_write_error
			lifetime:  .one_shot
			after_ops: 2
		})!
		mut tc := TestCtx{}
		if mut out := r.execute_step(mut ctx, StepSpec{
			step_name:       's-code'
			idempotency_key: 'k-code'
			idempotency:     .non_idempotent
			input:           empty_p
			retry_match:     .never_retry
		}, step_echo, voidptr(&tc)) {
			out.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
		mut raw1 := []u8{len: int(r.journal_size_bytes())}
		defer {
			unsafe { raw1.free() }
		}
		n1 := r.copy_journal_bytes_into(mut raw1)!
		mut r2 := resume_memory_from_bytes(raw1[..n1], cfg)!
		defer {
			r2.destroy()
		}
		seq1 := r2.journal_last_seq()
		if _ := r2.reconcile_step(mut ctx, 'k-code', .failed_permanent, huge_pos, empty_p) {
			assert false
		} else {
			assert errors.code_of(err) == err_overflow
			errors.destroy_error(err)
		}
		assert r2.journal_last_seq() == seq1 && r2.status() == .awaiting_reconciliation

		// Trigger uncertain compensation to test reconcile_compensation bounds.
		r2.fail(mut ctx, 500)!
		r2.set_journal_fault(pages.FaultSpec{
			kind:      .io_write_error
			lifetime:  .one_shot
			after_ops: 2
		})!
		mut tc2 := TestCtx{
			comp_log: []string{cap: 2}
		}
		defer {
			unsafe {
				if tc2.comp_log.cap > 0 {
					tc2.comp_log.free()
				}
			}
		}
		if _ := r2.compensate(mut ctx, comp_record, voidptr(&tc2)) {
			assert false
		} else {
			errors.destroy_error(err)
		}
		mut raw2 := []u8{len: int(r2.journal_size_bytes())}
		defer {
			unsafe { raw2.free() }
		}
		n2 := r2.copy_journal_bytes_into(mut raw2)!
		mut r3 := resume_memory_from_bytes(raw2[..n2], cfg)!
		defer {
			r3.destroy()
		}
		seq2 := r3.journal_last_seq()
		if _ := r3.reconcile_compensation(mut ctx, 'c-code', .failed_permanent, huge_neg) {
			assert false
		} else {
			assert errors.code_of(err) == err_overflow
			errors.destroy_error(err)
		}
		assert r3.journal_last_seq() == seq2

		// 3. Callback returning > max_i32 code stays identical between live receipt and reopened receipt.
		mut r_cb := start_memory(cfg)!
		defer {
			r_cb.destroy()
		}
		if mut out := r_cb.execute_step(mut ctx, StepSpec{
			step_name:       'huge'
			idempotency_key: 'k-huge'
			idempotency:     .non_idempotent
			input:           empty_p
			retry_match:     .never_retry
		}, step_fail_huge_code, unsafe { nil }) {
			out.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_step_failed
			errors.destroy_error(err)
		}
		live_rcpt := r_cb.step_receipt('k-huge') or {
			assert false
			return
		}
		mut raw_cb := []u8{len: int(r_cb.journal_size_bytes())}
		defer {
			unsafe { raw_cb.free() }
		}
		ncb := r_cb.copy_journal_bytes_into(mut raw_cb)!
		mut r_cb2 := resume_memory_from_bytes(raw_cb[..ncb], cfg)!
		defer {
			r_cb2.destroy()
		}
		reopen_rcpt := r_cb2.step_receipt('k-huge') or {
			assert false
			return
		}
		assert live_rcpt.error_code == int(max_i32)
		assert live_rcpt.error_code == reopen_rcpt.error_code

		// 4. Exact min_i32/max_i32 accepted; negative retryable step & comp callbacks clamp consistently across checkpoint+reopen.
		mut r_neg := start_memory(cfg)!
		defer {
			r_neg.destroy()
		}
		mut out_neg := r_neg.execute_step(mut ctx, StepSpec{
			step_name:       'neg-ret'
			idempotency_key: 'k-neg-ret'
			idempotency:     .deduplicated_key
			input:           empty_p
			retry:           resilience.RetryPolicy{
				max_attempts:  3
				base_delay_ns: 100
				max_delay_ns:  1000
				backoff:       .exponential
				jitter:        .none
				seed:          1
				idempotency:   .deduplicated_key
				clock:         mono
				poll_step:     100
			}
			retry_match:     .retry_transient_categories
		}, step_fail_huge_neg_code, unsafe { nil })!
		out_neg.destroy()
		r_neg.register_compensation(mut ctx, CompensationSpec{
			idempotency_key: 'c-neg'
			idempotency:     .deduplicated_key
			target:          'undo'
			payload:         empty_p
		})!
		if _ := r_neg.compensate(mut ctx, comp_fail_huge_code, unsafe { nil }) {
			assert false
		} else {
			assert errors.code_of(err) == err_step_failed
			errors.destroy_error(err)
		}
		_ = r_neg.checkpoint()!
		mut raw_neg := []u8{len: int(r_neg.journal_size_bytes())}
		defer {
			unsafe { raw_neg.free() }
		}
		n_neg := r_neg.copy_journal_bytes_into(mut raw_neg)!
		mut r_neg2 := resume_memory_from_bytes(raw_neg[..n_neg], cfg)!
		defer {
			r_neg2.destroy()
		}
		live_neg := r_neg.step_receipt('k-neg-ret') or {
			assert false
			return
		}
		reopen_neg := r_neg2.step_receipt('k-neg-ret') or {
			assert false
			return
		}
		assert live_neg.error_code == int(min_i32) && reopen_neg.error_code == int(min_i32)
		assert r_neg.compensations[0].error_code == int(min_i32)
			&& r_neg2.compensations[0].error_code == int(min_i32)

		mut r_exact := start_memory(cfg)!
		defer {
			r_exact.destroy()
		}
		r_exact.fail(mut ctx, int(min_i32))!
		assert r_exact.status() == .failed && r_exact.run_error_code == int(min_i32)
	}
}

fn test_reconcile_step_and_complete_aliasing_safe() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	// Seed an uncertain step with an existing result_payload (e.g. reconciled once or loaded via snapshot)
	// and reconcile using a borrowed slice aliasing r.steps[0].result_payload directly.
	r.steps << StepEntry{
		step_name:       'alias'.clone()
		idempotency_key: 'k-alias'.clone()
		key_hash:        wf_hash_str('k-alias')
		idempotency:     .non_idempotent
		attempt:         1
		status:          .uncertain
		result_payload:  [u8(`a`), `b`, `c`]
	}
	r.step_index.ensure_step_cap(r.steps, 1)!
	wf_insert_bucket(mut r.step_index.buckets, r.steps[0].key_hash, 0)
	r.recompute_wfs1_body_sizes()
	r.rebuild_receipts()!
	r.status_val = .awaiting_reconciliation

	aliased_view := r.steps[0].result_payload
	r.reconcile_step(mut ctx, 'k-alias', .succeeded, 0, aliased_view)!
	assert r.steps[0].result_payload.len == 3
	assert r.steps[0].result_payload[0] == `a` && r.steps[0].result_payload[2] == `c`

	// Complete using a borrowed slice aliasing r.output_bytes directly.
	r.output_bytes = [u8(`x`), `y`, `z`]
	aliased_out := r.output_bytes
	r.complete(mut ctx, aliased_out)!
	assert r.output_view().len == 3 && r.output_view()[0] == `x` && r.output_view()[2] == `z`
}

fn test_retry_input_aliasing_reconciled_receipt_payload_safe() ! {
	// Public-API B2 regression: retry spec.input borrows r.step_receipt(k).result_payload
	// which is freed when recording the new .pending receipt; StepAttempt.input must stay valid.
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	abc := [u8(`a`), `b`, `c`]
	defer {
		unsafe { abc.free() }
	}
	pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .none
		seed:          1
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	r.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc := TestCtx{}
	if mut out := r.execute_step(mut ctx, StepSpec{
		step_name:       'echo'
		idempotency_key: 'k-b2'
		idempotency:     .deduplicated_key
		input:           abc
		retry:           pol
		retry_match:     .retry_transient_categories
	}, step_echo, voidptr(&tc)) {
		out.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	r2.reconcile_step(mut ctx, 'k-b2', .failed_retryable, 503, abc)!
	rcpt := r2.step_receipt('k-b2') or {
		assert false
		return
	}
	mut out2 := r2.execute_step(mut ctx, StepSpec{
		step_name:       'echo'
		idempotency_key: 'k-b2'
		idempotency:     .deduplicated_key
		input:           rcpt.result_payload
		retry:           pol
		retry_match:     .retry_transient_categories
	}, step_echo, voidptr(&tc))!
	defer {
		out2.destroy()
	}
	assert out2.disposition == .executed && out2.payload_view().len == 3
	assert out2.payload_view()[0] == `a` && out2.payload_view()[2] == `c`
}

fn test_comp_crash_cancel_fail_and_policy_switch_replay_parity() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg_mark := make_test_cfg(mono, .mark_uncertain)
	cfg_dedup := make_test_cfg(mono, .retry_if_deduplicated)
	mut ctx := bctx.background()
	empty_p := []u8{}

	// B1a: non_idempotent comp crash -> reopen -> cancel() -> reopen without snapshot.
	mut r_c := start_memory(cfg_mark)!
	defer {
		r_c.destroy()
	}
	r_c.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'c-ni'
		idempotency:     .non_idempotent
		target:          'undo'
		payload:         empty_p
	})!
	r_c.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc := TestCtx{
		comp_log: []string{cap: 4}
	}
	defer {
		unsafe {
			if tc.comp_log.cap > 0 {
				tc.comp_log.free()
			}
		}
	}
	if _ := r_c.compensate(mut ctx, comp_record, voidptr(&tc)) {
		assert false
	} else {
		errors.destroy_error(err)
	}
	mut raw_c1 := []u8{len: int(r_c.journal_size_bytes())}
	defer {
		unsafe { raw_c1.free() }
	}
	nc1 := r_c.copy_journal_bytes_into(mut raw_c1)!
	mut r_c2 := resume_memory_from_bytes(raw_c1[..nc1], cfg_mark)!
	defer {
		r_c2.destroy()
	}
	assert r_c2.status() == .awaiting_reconciliation
	r_c2.cancel(mut ctx)!
	assert r_c2.status() == .canceled
	mut raw_c2 := []u8{len: int(r_c2.journal_size_bytes())}
	defer {
		unsafe { raw_c2.free() }
	}
	nc2 := r_c2.copy_journal_bytes_into(mut raw_c2)!
	mut r_c3 := resume_memory_from_bytes(raw_c2[..nc2], cfg_mark)!
	defer {
		r_c3.destroy()
	}
	assert r_c3.status() == .canceled

	// B1b: non_idempotent comp crash -> reopen -> fail(7) -> reopen without snapshot.
	mut r_f2 := resume_memory_from_bytes(raw_c1[..nc1], cfg_mark)!
	defer {
		r_f2.destroy()
	}
	r_f2.fail(mut ctx, 7)!
	assert r_f2.status() == .failed
	mut raw_f2 := []u8{len: int(r_f2.journal_size_bytes())}
	defer {
		unsafe { raw_f2.free() }
	}
	nf2 := r_f2.copy_journal_bytes_into(mut raw_f2)!
	mut r_f3 := resume_memory_from_bytes(raw_f2[..nf2], cfg_mark)!
	defer {
		r_f3.destroy()
	}
	assert r_f3.status() == .failed

	// H1a: checkpoint uncertain deduplicated step under .mark_uncertain -> reopen under
	// .retry_if_deduplicated -> retry succeeds -> reopen under both policies succeeds.
	mut r_h1 := start_memory(cfg_mark)!
	defer {
		r_h1.destroy()
	}
	pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .none
		seed:          1
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	h1_spec := StepSpec{
		step_name:       'h1'
		idempotency_key: 'k-h1'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           pol
		retry_match:     .retry_transient_categories
	}
	r_h1.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	mut tc_h1 := TestCtx{}
	if mut out := r_h1.execute_step(mut ctx, h1_spec, step_echo, voidptr(&tc_h1)) {
		out.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	mut raw_h1 := []u8{len: int(r_h1.journal_size_bytes())}
	defer {
		unsafe { raw_h1.free() }
	}
	nh1 := r_h1.copy_journal_bytes_into(mut raw_h1)!
	mut r_h1_ckpt := resume_memory_from_bytes(raw_h1[..nh1], cfg_mark)!
	defer {
		r_h1_ckpt.destroy()
	}
	assert r_h1_ckpt.status() == .awaiting_reconciliation
	_ = r_h1_ckpt.checkpoint()!
	mut raw_h1_s := []u8{len: int(r_h1_ckpt.journal_size_bytes())}
	defer {
		unsafe { raw_h1_s.free() }
	}
	nh1s := r_h1_ckpt.copy_journal_bytes_into(mut raw_h1_s)!
	mut r_h1_dedup := resume_memory_from_bytes(raw_h1_s[..nh1s], cfg_dedup)!
	defer {
		r_h1_dedup.destroy()
	}
	assert r_h1_dedup.status() == .running
	mut out_h1 := r_h1_dedup.execute_step(mut ctx, h1_spec, step_echo, voidptr(&tc_h1))!
	out_h1.destroy()
	mut raw_h1_after := []u8{len: int(r_h1_dedup.journal_size_bytes())}
	defer {
		unsafe { raw_h1_after.free() }
	}
	nh1a := r_h1_dedup.copy_journal_bytes_into(mut raw_h1_after)!
	mut r_h1_re_dedup := resume_memory_from_bytes(raw_h1_after[..nh1a], cfg_dedup)!
	defer {
		r_h1_re_dedup.destroy()
	}
	assert r_h1_re_dedup.status() == .running
	mut r_h1_re_mark := resume_memory_from_bytes(raw_h1_after[..nh1a], cfg_mark)!
	defer {
		r_h1_re_mark.destroy()
	}
	assert r_h1_re_mark.status() == .running

	// H1b: checkpoint uncertain deduplicated step under .retry_if_deduplicated -> reopen
	// under .mark_uncertain must transition status to .awaiting_reconciliation.
	mut r_h1b := resume_memory_from_bytes(raw_h1[..nh1], cfg_dedup)!
	defer {
		r_h1b.destroy()
	}
	assert r_h1b.status() == .running
	_ = r_h1b.checkpoint()!
	mut raw_h1b := []u8{len: int(r_h1b.journal_size_bytes())}
	defer {
		unsafe { raw_h1b.free() }
	}
	nh1b := r_h1b.copy_journal_bytes_into(mut raw_h1b)!
	mut r_h1b_mark := resume_memory_from_bytes(raw_h1b[..nh1b], cfg_mark)!
	defer {
		r_h1b_mark.destroy()
	}
	assert r_h1b_mark.status() == .awaiting_reconciliation
}

struct ReentrantClockCtx {
mut:
	r               Run
	has_r           bool
	now_ns          u64
	active          bool
	cancel_err_code int
}

fn reentrant_clock_cb(ud voidptr) u64 {
	mut cc := unsafe { &ReentrantClockCtx(ud) }
	if cc.active && cc.has_r {
		cc.active = false
		mut bg := bctx.background()
		if _ := cc.r.cancel(mut bg) {
		} else {
			cc.cancel_err_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		cc.r.destroy()
	}
	return cc.now_ns
}

fn test_custom_clock_reentrant_call_rejected() ! {
	mut cc := &ReentrantClockCtx{
		now_ns: 1000
	}
	defer {
		cc.r.destroy()
		unsafe { free(cc) }
	}
	mono := bctx.new_monotonic_source(reentrant_clock_cb, voidptr(cc), 91)!
	cfg := make_test_cfg(mono, .mark_uncertain)
	cc.r = start_memory(cfg)!
	cc.has_r = true
	cc.active = true
	mut ctx := bctx.background()
	fire_at := cc.r.schedule_timer(mut ctx, 't-clk', 500)!
	assert cc.cancel_err_code == err_invalid_state
	assert cc.r.is_initialized() && cc.r.status() == .running && fire_at == 1500
	mut raw := []u8{len: int(cc.r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := cc.r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	assert r2.status() == .running && (r2.timer_status('t-clk') or { TimerStatus.unset }) == .pending
}

struct SeqClockCtx {
mut:
	samples []u64
	pos     int
}

fn seq_clock_cb(ud voidptr) u64 {
	mut sc := unsafe { &SeqClockCtx(ud) }
	if sc.pos < sc.samples.len {
		v := sc.samples[sc.pos]
		sc.pos++
		return v
	}
	return sc.samples[sc.samples.len - 1]
}

fn test_single_clock_sample_retry_and_resume_file() ! {
	// M3: retry eligibility & dispatch share a single clock sample (verified via exact sample count sc.pos == 5).
	mut sc := &SeqClockCtx{
		samples: [u64(1000), 1000, 1000, 2000, 2000]
	}
	defer {
		unsafe {
			sc.samples.free()
			free(sc)
		}
	}
	mono := bctx.new_monotonic_source(seq_clock_cb, voidptr(sc), 92)!
	cfg := make_test_cfg(mono, .mark_uncertain)
	mut ctx := bctx.background()
	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	empty_p := []u8{}
	pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 1000
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .none
		seed:          1
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     100
	}
	mut tc := TestCtx{
		fail_first: 1
		fail_code:  503
		fail_cat:   .unavailable
	}
	spec := StepSpec{
		step_name:       'm3'
		idempotency_key: 'k-m3'
		idempotency:     .deduplicated_key
		input:           empty_p
		retry:           pol
		retry_match:     .retry_transient_categories
	}
	// Samples consumed: start_memory(1000), disp1(1000), after_now1(1000 -> next_retry=2000).
	mut out1 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	out1.destroy()
	assert sc.pos == 3
	// Retry call consumes 1 sample (2000) for eligibility + disp2, plus 1 post-step sample (2000) -> sc.pos == 5.
	mut out2 := r.execute_step(mut ctx, spec, step_echo, voidptr(&tc))!
	out2.destroy()
	assert sc.pos == 5
	// Reopen cleanly verifies disp2 observed_now_ns == 2000 >= next_retry_at_ns.
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	assert (r2.step_receipt('k-m3') or {
		assert false
		return
	}).status == .succeeded

	// M5: resume_file pins a single clock observation across memory preflight and file reopen.
	if !os.exists('.build') {
		os.mkdir('.build')!
	}
	fpath := '.build/wf_m5_clock_test.jrn'
	if os.exists(fpath) {
		os.rm(fpath)!
	}
	defer {
		if os.exists(fpath) {
			os.rm(fpath) or { errors.destroy_error(err) }
		}
	}
	mut sc5 := &SeqClockCtx{
		samples: [u64(1000), 1000, 999]
	}
	defer {
		unsafe {
			sc5.samples.free()
			free(sc5)
		}
	}
	mono5 := bctx.new_monotonic_source(seq_clock_cb, voidptr(sc5), 93)!
	mut cfg5 := make_test_cfg(mono5, .mark_uncertain)
	cfg5 = RunConfig{
		...cfg5
		journal: journal.JournalConfig{
			durability:       .buffered_write
			checksum:         .crc32c
			recovery:         .truncate_corrupt_tail
			max_record_bytes: 8192
			max_total_bytes:  65536
		}
	}
	mut rf := start_file(fpath, cfg5)!
	rf.close()!
	rf.destroy()
	// resume_file should call clock ONCE (getting 1000, never reading 999 on second replay).
	mut rf2 := resume_file(fpath, cfg5)!
	defer {
		rf2.destroy()
	}
	assert rf2.status() == .running && sc5.pos == 2
}
