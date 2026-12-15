module workflow

import base.clock
import base.context as bctx
import base.errors
import base.resources
import state
import storage.journal
import storage.pages
import tasks.resilience
import os

fn law_splitmix64(x u64) u64 {
	mut z := x + u64(0x9e3779b97f4a7c15)
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	return z ^ (z >> 31)
}

struct LawStepOracle {
	key    string
	name   string
	input  []u8
	output []u8
	calls  int
}

struct LawState {
mut:
	calls        int
	fail_next    bool
	fail_code    int
	comp_log     []string
	comp_fail_at string
}

fn law_step_fn(mut ctx bctx.Context, att StepAttempt, ud voidptr) !StepResult {
	ctx.check()!
	mut st := unsafe { &LawState(ud) }
	st.calls++
	if st.fail_next {
		st.fail_next = false
		return errors.new_literal(st.fail_code, .unavailable, 'law transient error')
	}
	mut out := []u8{len: att.input.len + 1, cap: att.input.len + 1}
	defer {
		unsafe { out.free() }
	}
	for i in 0 .. att.input.len {
		out[i] = att.input[i] ^ u8(0x5a)
	}
	out[att.input.len] = u8(att.attempt)
	return step_result_from_bytes(out)
}

fn law_comp_fn(mut ctx bctx.Context, key string, target string, payload []u8, ud voidptr) ! {
	ctx.check()!
	_ = target
	_ = payload
	mut st := unsafe { &LawState(ud) }
	if st.comp_fail_at != '' && key == st.comp_fail_at {
		st.comp_fail_at = ''
		return errors.new_literal(9200, .unavailable, 'law comp failure')
	}
	st.comp_log << key.clone()
}

fn law_cfg(mono bctx.MonotonicClockRef, policy UncertainRecoveryPolicy) RunConfig {
	return RunConfig{
		run_id:            'law-run'
		workflow_name:     'law-wf'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  policy
		clock:             mono
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 16384
			max_total_bytes:  131072
		}
		max_steps:         32
		max_timers:        32
		max_compensations: 32
		max_id_bytes:      64
		max_payload_bytes: 512
	}
}

fn run_law_replay_one_step(mut r Run, mut st LawState, mut oracle []LawStepOracle, i int, seed_init u64) !u64 {
	mut seed := law_splitmix64(seed_init)
	plen := int(seed % 17)
	mut inp := []u8{len: plen, cap: plen}
	mut inp_owned := true
	defer {
		if inp_owned && inp.cap > 0 {
			unsafe { inp.free() }
		}
	}
	for j in 0 .. plen {
		seed = law_splitmix64(seed)
		inp[j] = u8(seed & 0xff)
	}
	key := 'k-${i}'
	name := 'step-${i}'
	defer {
		unsafe {
			key.free()
			name.free()
		}
	}
	mut ctx := bctx.background()
	mut out := r.execute_step(mut ctx, StepSpec{
		step_name:       name
		idempotency_key: key
		idempotency:     .deduplicated_key
		effect_id:       u64(i + 1)
		input:           inp
		retry_match:     .never_retry
	}, law_step_fn, voidptr(st))!
	assert !out.replayed && out.disposition == .executed
	oracle << LawStepOracle{
		key:    key.clone()
		name:   name.clone()
		input:  inp
		output: clone_bytes_wf(out.payload_view())
		calls:  1
	}
	inp_owned = false
	out.destroy()
	return seed
}

fn run_law_replay_steps(mut r Run, mut st LawState, mut oracle []LawStepOracle, seed_init u64) !u64 {
	mut seed := seed_init
	for i in 0 .. 8 {
		seed = run_law_replay_one_step(mut r, mut st, mut oracle, i, seed)!
	}
	return seed
}

fn run_law_journal_replay(mono bctx.MonotonicClockRef) ! {
	cfg := law_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	mut st := &LawState{}
	mut ctx := bctx.background()
	mut oracle := []LawStepOracle{cap: 8}

	seed := run_law_replay_steps(mut r, mut st, mut oracle, u64(0x123456789abcdef0)) or {
		r.destroy()
		unsafe { free(st) }
		for i in 0 .. oracle.len {
			unsafe {
				oracle[i].key.free()
				oracle[i].name.free()
				oracle[i].input.free()
				oracle[i].output.free()
			}
		}
		unsafe { oracle.free() }
		return err
	}
	assert st.calls == 8

	mut raw := []u8{len: int(r.journal_size_bytes())}
	n := r.copy_journal_bytes_into(mut raw) or {
		unsafe { raw.free() }
		r.destroy()
		unsafe { free(st) }
		return err
	}
	r.destroy()
	mut r2 := resume_memory_from_bytes(raw[..n], cfg) or {
		unsafe { raw.free() }
		unsafe { free(st) }
		return err
	}
	unsafe { raw.free() }

	for i in 0 .. oracle.len {
		mut o := r2.execute_step(mut ctx, StepSpec{
			step_name:       oracle[i].name
			idempotency_key: oracle[i].key
			idempotency:     .deduplicated_key
			effect_id:       u64(i + 1)
			input:           oracle[i].input
			retry_match:     .never_retry
		}, law_step_fn, voidptr(st)) or {
			r2.destroy()
			unsafe { free(st) }
			return err
		}
		assert o.replayed && o.disposition == .replayed
		// Independent oracle payload computation (never trusting SUT output).
		mut exp_out := []u8{len: oracle[i].input.len + 1, cap: oracle[i].input.len + 1}
		for b_idx in 0 .. oracle[i].input.len {
			exp_out[b_idx] = oracle[i].input[b_idx] ^ u8(0x5a)
		}
		exp_out[oracle[i].input.len] = u8(1)
		assert bytes_equal_wf(o.payload_view(), exp_out)
		unsafe { exp_out.free() }
		o.destroy()

		if oracle[i].input.len > 0 {
			mut mutated := clone_bytes_wf(oracle[i].input)
			mutated[0] = mutated[0] ^ u8(1)
			if mut bad := r2.execute_step(mut ctx, StepSpec{
				step_name:       oracle[i].name
				idempotency_key: oracle[i].key
				idempotency:     .deduplicated_key
				effect_id:       u64(i + 1)
				input:           mutated
				retry_match:     .never_retry
			}, law_step_fn, voidptr(st)) {
				bad.destroy()
				assert false, 'seed=${seed}: single-bit mutation must fail'
			} else {
				assert errors.code_of(err) == err_nondeterministic_replay
				errors.destroy_error(err)
			}
			unsafe { mutated.free() }
		}
	}
	assert st.calls == 8
	r2.destroy()
	unsafe { free(st) }
	for i in 0 .. oracle.len {
		unsafe {
			oracle[i].key.free()
			oracle[i].name.free()
			oracle[i].input.free()
			oracle[i].output.free()
		}
	}
	unsafe { oracle.free() }
}

fn test_law_journal_replay_idempotency_and_exact_input_identity() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	run_law_journal_replay(mono)!
}

fn test_law_retry_backoff_bounds_seed_determinism_and_budget() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := law_cfg(mono, .mark_uncertain)

	backoffs := [resilience.BackoffKind.fixed, .linear, .exponential]!
	jitters := [resilience.JitterKind.none, .full, .equal]!
	mut seed := u64(0xdeadbeefcafe0001)
	for bk in backoffs {
		for jk in jitters {
			seed = law_splitmix64(seed)
			pol := resilience.RetryPolicy{
				max_attempts:  5
				base_delay_ns: 1000
				max_delay_ns:  16000
				backoff:       bk
				jitter:        jk
				seed:          seed
				idempotency:   .deduplicated_key
				clock:         mono
				poll_step:     100
			}
			mut rng := seed
			for att in 1 .. 6 {
				d1, r1 := compute_retry_delay_ns(pol, att, rng)!
				d2, r2 := resilience.compute_backoff_ns(pol, att, rng)!
				assert d1 == d2 && r1 == r2
				assert d1 <= pol.max_delay_ns
				rng = r1
			}
		}
	}

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut st := LawState{
		fail_next: true
		fail_code: 9101
	}
	mut quota := resources.new_quota(resources.finite_limit(1))!
	pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 500
		max_delay_ns:  4000
		backoff:       .exponential
		jitter:        .full
		seed:          777
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     50
	}
	spec := StepSpec{
		step_name:       'retryable'
		idempotency_key: 'k-r1'
		idempotency:     .deduplicated_key
		retry:           pol
		retry_match:     .retry_transient_categories
	}
	mut o1 := r.execute_step_with_budget(mut ctx, spec, mut quota, law_step_fn, voidptr(&st))!
	defer {
		o1.destroy()
	}
	assert o1.disposition == .scheduled_retry && st.calls == 1
	exp_delay, _ := resilience.compute_backoff_ns(pol, 1, 777)!
	assert o1.next_retry_at_ns == 1_000_000 + exp_delay

	// Reopen and verify early retry is a 0-call, 0-quota-debit no-op.
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	mut o_early := r2.execute_step_with_budget(mut ctx, spec, mut quota, law_step_fn,
		voidptr(&st))!
	defer {
		o_early.destroy()
	}
	assert o_early.disposition == .scheduled_retry && st.calls == 1

	clk.advance(exp_delay)!
	mut o2 := r2.execute_step_with_budget(mut ctx, spec, mut quota, law_step_fn, voidptr(&st))!
	defer {
		o2.destroy()
	}
	assert o2.disposition == .executed && o2.attempt == 2 && st.calls == 2
}

fn run_crash_honesty_one(mono bctx.MonotonicClockRef, fk pages.FaultKind) ! {
	cfg_mark := law_cfg(mono, .mark_uncertain)
	mut r := start_memory(cfg_mark)!
	r.set_journal_fault(pages.FaultSpec{
		kind:       fk
		lifetime:   .one_shot
		after_ops:  2
		torn_bytes: 8
	})!
	mut st := LawState{}
	mut ctx := bctx.background()
	spec := StepSpec{
		step_name:       'crash-step'
		idempotency_key: 'k-crash'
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
	if mut o := r.execute_step(mut ctx, spec, law_step_fn, voidptr(&st)) {
		o.destroy()
		r.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert st.calls == 1 && r.status() == .awaiting_reconciliation
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	r.destroy()

	// Under .mark_uncertain, blocks until reconciled.
	mut cfg_reopen_m := cfg_mark
	if fk == .torn_write {
		cfg_reopen_m = RunConfig{
			...cfg_mark
			journal: journal.JournalConfig{
				...cfg_mark.journal
				recovery: .truncate_corrupt_tail
			}
		}
	}
	mut r_m := resume_memory_from_bytes(raw[..n], cfg_reopen_m)!
	if mut o := r_m.execute_step(mut ctx, spec, law_step_fn, voidptr(&st)) {
		o.destroy()
		r_m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uncertain_step
		errors.destroy_error(err)
	}
	assert st.calls == 1
	r_m.destroy()

	// Under .retry_if_deduplicated, retries cleanly as attempt 2.
	mut cfg_d := law_cfg(mono, .retry_if_deduplicated)
	if fk == .torn_write {
		cfg_d = RunConfig{
			...cfg_d
			journal: journal.JournalConfig{
				...cfg_d.journal
				recovery: .truncate_corrupt_tail
			}
		}
	}
	mut r_d := resume_memory_from_bytes(raw[..n], cfg_d)!
	mut o2 := r_d.execute_step(mut ctx, spec, law_step_fn, voidptr(&st))!
	assert o2.disposition == .executed && o2.attempt == 2 && st.calls == 2
	o2.destroy()
	r_d.destroy()
}

fn test_law_crash_after_dispatch_honesty() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	faults := [pages.FaultKind.io_write_error, .torn_write]!
	for fk in faults {
		run_crash_honesty_one(mono, fk)!
	}
}

fn test_law_persistent_timer_epoch_and_deterministic_order() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := law_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	// Equal deadlines fire in timer_seq order: t-b (500) before t-a (500) before t-c (1000).
	_ = r.schedule_timer(mut ctx, 't-b', 500)!
	_ = r.schedule_timer(mut ctx, 't-a', 500)!
	_ = r.schedule_timer(mut ctx, 't-c', 1000)!
	_ = r.schedule_timer(mut ctx, 't-cancel', 200)!
	r.cancel_timer(mut ctx, 't-cancel')!

	clk.advance(500)!
	mut p1 := r.poll_timers(mut ctx)!
	defer {
		p1.destroy()
	}
	assert p1.fired_count == 2
	assert p1.fired_id_at(0)! == 't-b'
	assert p1.fired_id_at(1)! == 't-a'

	// Never fire twice.
	mut p2 := r.poll_timers(mut ctx)!
	defer {
		p2.destroy()
	}
	assert p2.fired_count == 0
}

fn register_law_comp_i(mut r Run, mut ctx bctx.Context, i int, empty_p []u8) ! {
	k := 'c-${i}'
	defer {
		unsafe { k.free() }
	}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: k
		idempotency:     .deduplicated_key
		target:          'undo'
		payload:         empty_p
	})!
}

fn check_law_comp_log_i(log []string, i int, n_comp int) {
	expected := 'c-${n_comp - 1 - i}'
	assert log[i] == expected
	unsafe { expected.free() }
}

fn run_law_saga_case(cfg RunConfig, n_comp int, fail_pos int) ! {
	mut ctx := bctx.background()
	empty_p := []u8{}
	mut r := start_memory(cfg)!
	mut r_owned := true
	defer {
		if r_owned {
			r.destroy()
		}
	}
	for i in 0 .. n_comp {
		register_law_comp_i(mut r, mut ctx, i, empty_p)!
	}
	mut st := LawState{
		comp_log: []string{cap: 8}
	}
	defer {
		unsafe {
			if st.comp_log.cap > 0 {
				st.comp_log.free()
			}
		}
	}
	if n_comp > 0 {
		fail_k := 'c-${fail_pos}'
		defer {
			unsafe { fail_k.free() }
		}
		st.comp_fail_at = fail_k
		if _ := r.compensate(mut ctx, law_comp_fn, voidptr(&st)) {
			assert false
		} else {
			assert errors.code_of(err) == err_step_failed
			errors.destroy_error(err)
		}
		assert r.status() == .compensating
	}
	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe {
			if raw.cap > 0 {
				raw.free()
			}
		}
	}
	n := r.copy_journal_bytes_into(mut raw)!
	r.destroy()
	r_owned = false
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	rep := r2.compensate(mut ctx, law_comp_fn, voidptr(&st))!
	assert r2.status() == .compensated && rep.total_count == n_comp
	assert st.comp_log.len == n_comp
	for i in 0 .. n_comp {
		check_law_comp_log_i(st.comp_log, i, n_comp)
	}
}

fn test_law_lifo_saga_compensation_and_resume() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := law_cfg(mono, .mark_uncertain)

	for n_comp in 0 .. 6 {
		fail_limit := if n_comp == 0 { 1 } else { n_comp }
		for fail_pos in 0 .. fail_limit {
			run_law_saga_case(cfg, n_comp, fail_pos)!
		}
	}
}

fn test_law_wfs1_checkpoint_compaction_equivalence() ! {
	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := law_cfg(mono, .mark_uncertain)

	mut r := start_memory(cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut st := LawState{}
	inp1 := [u8(`1`), `2`]
	defer {
		unsafe { inp1.free() }
	}
	mut o1 := r.execute_step(mut ctx, StepSpec{
		step_name:       's1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		effect_id:       11
		input:           inp1
		retry_match:     .never_retry
	}, law_step_fn, voidptr(&st))!
	o1.destroy()
	_ = r.schedule_timer(mut ctx, 'tm1', 5000)!
	empty_p := []u8{}
	r.register_compensation(mut ctx, CompensationSpec{
		idempotency_key: 'cp1'
		idempotency:     .deduplicated_key
		target:          'undo1'
		payload:         empty_p
	})!

	before_sz := r.journal_size_bytes()
	_ = r.checkpoint()!
	_ = r.compact()!
	after_sz := r.journal_size_bytes()
	assert after_sz < before_sz

	// Post-checkpoint tail step.
	mut o2 := r.execute_step(mut ctx, StepSpec{
		step_name:       's2'
		idempotency_key: 'k2'
		idempotency:     .deduplicated_key
		effect_id:       12
		input:           inp1
		retry_match:     .never_retry
	}, law_step_fn, voidptr(&st))!
	o2.destroy()
	last_seq := r.journal_last_seq()

	mut raw := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := r.copy_journal_bytes_into(mut raw)!
	mut r2 := resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		r2.destroy()
	}
	assert r2.journal_last_seq() == last_seq
	assert r2.timer_status('tm1') or { TimerStatus.unset } == .pending
	assert r2.step_receipt('k1') or { state.ReceiptView{} }.effect_id == 11
	mut o1_rep := r2.execute_step(mut ctx, StepSpec{
		step_name:       's1'
		idempotency_key: 'k1'
		idempotency:     .deduplicated_key
		effect_id:       11
		input:           inp1
		retry_match:     .never_retry
	}, law_step_fn, voidptr(&st))!
	assert o1_rep.replayed && st.calls == 2
	o1_rep.destroy()

	// Corrupting compacted WFS1 payload fails err_corrupt_history (70110).
	if n > 72 {
		raw[72] = raw[72] ^ u8(0xff)
		if mut r_bad := resume_memory_from_bytes(raw[..n], cfg) {
			r_bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_corrupt_history
			errors.destroy_error(err)
		}
	}
}

struct RebuildRetryState {
mut:
	calls       int
	fail_before bool
}

fn rebuild_retry_step_fn(mut ctx bctx.Context, att StepAttempt, ud voidptr) !StepResult {
	ctx.check()!
	mut st := unsafe { &RebuildRetryState(ud) }
	st.calls++
	if st.fail_before && att.idempotency_key == 'step-retry' && att.attempt == 1 {
		return errors.new_literal(503, .unavailable, 'transient retryable error')
	}
	if att.idempotency_key == 'step-reconcile-retry' && att.attempt == 2 {
		return errors.new_literal(503, .unavailable, 'post-reconcile retryable error')
	}
	return step_result_from_bytes(att.input)
}

fn fmt_rec_step_key(i int) string {
	return 'rec-step-${i:02d}'
}

fn fmt_rebuild_test_path(tmp_dir string, pid int) string {
	return '${tmp_dir}${os.path_separator}radoxv_state_receipt_rebuild_${pid}.wfj'
}

fn test_law_receipt_index_rebuild_compaction_and_retry_after_reopen() ! {
	// File-backed recovery in os.temp_dir() verifying deterministic receipt index
	// rebuild across WFS1 checkpoint + compaction + tail records + post-reopen retry
	// + reconciled retryable payload parity across reopen.
	tmp_dir := os.temp_dir()
	defer {
		unsafe {
			tmp_dir.free()
		}
	}
	path := fmt_rebuild_test_path(tmp_dir, os.getpid())
	if os.exists(path) {
		os.rm(path) or { errors.destroy_error(err) }
	}
	defer {
		if os.exists(path) {
			os.rm(path) or { errors.destroy_error(err) }
		}
		unsafe {
			path.free()
		}
	}

	mut clk := clock.new_manual_clock(clock.now_utc(), 1000)!
	defer {
		clk.destroy()
	}
	mono := clk.monotonic_source()!
	cfg := RunConfig{
		run_id:            'rebuild-run-1'
		workflow_name:     'rebuild-wf'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  .mark_uncertain
		clock:             mono
		journal:           journal.JournalConfig{
			durability:       .buffered_write
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 32768
			max_total_bytes:  262144
		}
		max_steps:         64
		max_timers:        8
		max_compensations: 8
		max_id_bytes:      64
		max_payload_bytes: 64
	}

	mut r := start_file(path, cfg)!
	defer {
		r.destroy()
	}
	mut ctx := bctx.background()
	mut st := RebuildRetryState{
		fail_before: true
	}
	mut keys := []string{cap: 36}
	for i in 0 .. 36 {
		keys << fmt_rec_step_key(i)
	}
	defer {
		unsafe {
			keys.free()
		}
	}
	mut inp := []u8{len: 4, cap: 4}
	inp[0] = 0x41
	inp[1] = 0x42
	inp[2] = 0x43
	inp[3] = 0x44
	defer {
		unsafe {
			inp.free()
		}
	}

	// Execute 30 steps before checkpoint+compact (crosses hash index growth 8 -> 16 -> 32 -> 64).
	for i in 0 .. 30 {
		mut o := r.execute_step(mut ctx, StepSpec{
			step_name:       's'
			idempotency_key: keys[i]
			idempotency:     .deduplicated_key
			effect_id:       u64(i + 1)
			input:           inp
			retry_match:     .never_retry
		}, rebuild_retry_step_fn, voidptr(&st))!
		assert !o.replayed && o.disposition == .executed
		o.destroy()
	}
	assert st.calls == 30

	_ = r.checkpoint()!
	_ = r.compact()!

	// Execute 6 tail steps after compaction, plus 1 retryable failure step.
	for i in 30 .. 36 {
		mut o := r.execute_step(mut ctx, StepSpec{
			step_name:       's'
			idempotency_key: keys[i]
			idempotency:     .deduplicated_key
			effect_id:       u64(i + 1)
			input:           inp
			retry_match:     .never_retry
		}, rebuild_retry_step_fn, voidptr(&st))!
		assert !o.replayed && o.disposition == .executed
		o.destroy()
	}
	retry_pol := resilience.RetryPolicy{
		max_attempts:  3
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .fixed
		jitter:        .none
		seed:          1
		idempotency:   .deduplicated_key
		clock:         mono
		poll_step:     10
	}
	mut o_fail := r.execute_step(mut ctx, StepSpec{
		step_name:       'retry-op'
		idempotency_key: 'step-retry'
		idempotency:     .deduplicated_key
		effect_id:       500
		input:           inp
		retry:           retry_pol
		retry_match:     .retry_transient_categories
	}, rebuild_retry_step_fn, voidptr(&st))!
	assert o_fail.disposition == .scheduled_retry
	o_fail.destroy()
	assert st.calls == 37
	r.sync()!
	r.close()!
	r.destroy()

	// Reopen from file (triggers rebuild_receipts() across compacted WFS1 + tail WFJ1).
	mut r2 := resume_file(path, cfg)!
	defer {
		r2.destroy()
	}
	for i in 0 .. 36 {
		rv := r2.step_receipt(keys[i]) or {
			assert false
			return
		}
		assert rv.effect_id == u64(i + 1)
		assert rv.status == .succeeded
		assert rv.attempt == 1
		assert rv.result_payload == inp
		// Replaying every succeeded step must execute 0 extra StepFn calls.
		mut rep := r2.execute_step(mut ctx, StepSpec{
			step_name:       's'
			idempotency_key: keys[i]
			idempotency:     .deduplicated_key
			effect_id:       u64(i + 1)
			input:           inp
			retry_match:     .never_retry
		}, rebuild_retry_step_fn, voidptr(&st))!
		assert rep.replayed && rep.disposition == .replayed
		rep.destroy()
	}
	assert st.calls == 37
	if _ := r2.step_receipt('absent-key') {
		assert false
	}

	// Advance clock past backoff timer and retry 'step-retry' after reopen:
	// must invoke StepFn exactly once (calls: 37 -> 38) and update indexed receipt to attempt 2.
	clk.advance(500)!
	mut pr := r2.poll_timers(mut ctx)!
	pr.destroy()
	st.fail_before = false
	mut o_retry := r2.execute_step(mut ctx, StepSpec{
		step_name:       'retry-op'
		idempotency_key: 'step-retry'
		idempotency:     .deduplicated_key
		effect_id:       500
		input:           inp
		retry:           retry_pol
		retry_match:     .retry_transient_categories
	}, rebuild_retry_step_fn, voidptr(&st))!
	assert !o_retry.replayed && o_retry.disposition == .executed && o_retry.attempt == 2
	o_retry.destroy()
	assert st.calls == 38

	rv_retry := r2.step_receipt('step-retry') or {
		assert false
		return
	}
	assert rv_retry.status == .succeeded && rv_retry.attempt == 2 && rv_retry.effect_id == 500

	// Reconciled .failed_retryable with non-empty payload -> retry fails -> reopen must keep
	// exact byte-for-byte parity between live step_receipt and journal-rebuilt step_receipt.
	r2.set_journal_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2
	})!
	if mut o_unc := r2.execute_step(mut ctx, StepSpec{
		step_name:       'reconcile-op'
		idempotency_key: 'step-reconcile-retry'
		idempotency:     .deduplicated_key
		effect_id:       600
		input:           inp
		retry:           retry_pol
		retry_match:     .retry_transient_categories
	}, rebuild_retry_step_fn, voidptr(&st)) {
		o_unc.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	r2.clear_journal_fault()
	assert st.calls == 39

	mut stale_p := []u8{len: 2, cap: 2}
	stale_p[0] = 0xde
	stale_p[1] = 0xad
	defer {
		unsafe {
			stale_p.free()
		}
	}
	r2.reconcile_step(mut ctx, 'step-reconcile-retry', .failed_retryable, 503, stale_p)!
	mut o_rf := r2.execute_step(mut ctx, StepSpec{
		step_name:       'reconcile-op'
		idempotency_key: 'step-reconcile-retry'
		idempotency:     .deduplicated_key
		effect_id:       600
		input:           inp
		retry:           retry_pol
		retry_match:     .retry_transient_categories
	}, rebuild_retry_step_fn, voidptr(&st))!
	assert o_rf.disposition == .scheduled_retry && o_rf.attempt == 2
	o_rf.destroy()
	assert st.calls == 40

	live_rv := r2.step_receipt('step-reconcile-retry') or {
		assert false
		return
	}
	assert live_rv.status == .failed_retryable && live_rv.attempt == 2
		&& live_rv.result_payload.len == 0
	live_eff := live_rv.effect_id
	live_att := live_rv.attempt
	live_st := live_rv.status
	live_ec := live_rv.error_code
	r2.sync()!
	r2.close()!
	r2.destroy()

	mut r3 := resume_file(path, cfg)!
	defer {
		r3.destroy()
	}
	rebuilt_rv := r3.step_receipt('step-reconcile-retry') or {
		assert false
		return
	}
	assert rebuilt_rv.effect_id == live_eff
	assert rebuilt_rv.attempt == live_att
	assert rebuilt_rv.status == live_st
	assert rebuilt_rv.error_code == live_ec
	assert rebuilt_rv.result_payload.len == 0
}
