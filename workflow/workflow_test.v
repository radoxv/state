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
		os.mkdir_all('.build')!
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
