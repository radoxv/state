module main

import base.clock
import base.context as bctx
import base.errors
import os
import state.workflow
import storage.journal
import time

fn crash_cut() IError {
	println('READY')
	flush_stdout()
	_ = os.get_line()
	return error('crash cut returned without SIGKILL')
}

fn echo_step(mut _ctx bctx.Context, attempt workflow.StepAttempt, _data voidptr) !workflow.StepResult {
	return workflow.step_result_from_bytes(attempt.input)
}

fn crash_in_step(mut _ctx bctx.Context, attempt workflow.StepAttempt, _data voidptr) !workflow.StepResult {
	assert attempt.attempt == 1
	// The callback runs after the dispatch record is durable, before completion.
	return crash_cut()
}

fn unexpected_callback(mut _ctx bctx.Context, _attempt workflow.StepAttempt, _data voidptr) !workflow.StepResult {
	panic('recovery re-executed a step')
}

fn expect_replay(mut run workflow.Run, mut ctx bctx.Context, spec workflow.StepSpec, payload []u8) ! {
	seq := run.journal_last_seq()
	mut replay := run.execute_step(mut ctx, spec, unexpected_callback, unsafe { nil })!
	defer {
		replay.destroy()
	}
	assert replay.disposition == .replayed && replay.replayed && replay.attempt == 1
	assert replay.payload_view() == payload
	assert run.journal_last_seq() == seq
}

fn run_probe() ! {
	phase := os.args[1]
	path := '${os.args[2]}/workflow.journal'
	defer {
		unsafe { path.free() }
	}
	wall := clock.from_v_time(time.unix(1700000000), .manual)!
	mut clk := clock.new_manual_clock(wall, 1000)!
	defer {
		clk.destroy()
	}
	cfg := workflow.RunConfig{
		run_id:            'restart-check'
		workflow_name:     'restart-probe'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  .mark_uncertain
		clock:             clk.monotonic_source()!
		journal:           journal.JournalConfig{
			durability:       .fsync_full
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
		max_steps:         8
		max_timers:        8
		max_compensations: 8
		max_id_bytes:      64
		max_payload_bytes: 128
	}
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	done := 'completed output'.bytes()
	reconciled := 'confirmed output'.bytes()
	defer {
		unsafe {
			done.free()
			reconciled.free()
		}
	}
	completed := workflow.StepSpec{
		step_name:       'prepare'
		idempotency_key: 'prepare-1'
		idempotency:     .deduplicated_key
		input:           done
		retry_match:     .never_retry
	}
	interrupted := workflow.StepSpec{
		step_name:       'dispatch'
		idempotency_key: 'dispatch-1'
		idempotency:     .non_idempotent
		retry_match:     .never_retry
	}
	if phase == 'write' {
		mut run := workflow.start_file(path, cfg)!
		defer {
			run.destroy()
		}
		mut result := run.execute_step(mut ctx, completed, echo_step, unsafe { nil })!
		defer {
			result.destroy()
		}
		assert result.disposition == .executed && result.payload_view() == done
		mut unexpected := run.execute_step(mut ctx, interrupted, crash_in_step, unsafe { nil })!
		unexpected.destroy()
		return error('dispatch returned without SIGKILL')
	}
	mut run := workflow.resume_file(path, cfg)!
	defer {
		run.destroy()
	}
	if phase == 'recover' {
		assert run.status() == .awaiting_reconciliation
		seq := run.journal_last_seq()
		if mut unexpected := run.execute_step(mut ctx, interrupted, unexpected_callback, unsafe { nil }) {
			unexpected.destroy()
			return error('unreconciled step was not rejected')
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == workflow.err_uncertain_step
		}
		assert run.journal_last_seq() == seq
		run.reconcile_step(mut ctx, interrupted.idempotency_key, .succeeded, 0, reconciled)!
		assert run.status() == .running
		return crash_cut()
	}
	assert phase == 'verify' && run.status() == .running
	expect_replay(mut run, mut ctx, completed, done)!
	expect_replay(mut run, mut ctx, interrupted, reconciled)!
	run.close()!
}

fn main() {
	run_probe() or {
		eprintln(err.msg())
		errors.destroy_error(err)
		exit(1)
	}
}
