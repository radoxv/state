module main

import base.clock
import base.context as bctx
import base.errors
import state
import state.workflow
import storage.journal

struct OrderState {
	total_cents i64
	charged     bool
}

fn reduce_order(cur &OrderState, ev &state.Event[i64], mut fx state.EffectCollector, _ voidptr) !OrderState {
	if ev.payload <= 0 {
		return errors.new_literal(state.err_transition_rejected, .conflict, 'amount must be positive')
	}
	payload := [u8(`c`), `h`, `g`]
	defer {
		unsafe { payload.free() }
	}
	_ = fx.emit(state.EffectSpec{
		kind:            .command
		target:          'charge_card'
		idempotency_key: 'ord-1-charge'
		payload:         payload
	})!
	return OrderState{
		total_cents: cur.total_cents + ev.payload
		charged:     true
	}
}

fn check_order_invariant(s &OrderState, _ voidptr) ! {
	if s.total_cents < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative order total')
	}
}

fn charge_step(mut ctx bctx.Context, att workflow.StepAttempt, ud voidptr) !workflow.StepResult {
	ctx.check()!
	assert att.step_name == 'charge_card' && att.idempotency_key == 'ord-1-charge'
	unsafe {
		mut calls := &int(ud)
		*calls = *calls + 1
	}
	return workflow.step_result_from_bytes(att.input)
}

fn comp_refund(mut ctx bctx.Context, key string, target string, payload []u8, ud voidptr) ! {
	ctx.check()!
	assert key == 'comp-1' && target == 'refund_card' && payload.len == 3
	unsafe {
		mut calls := &int(ud)
		*calls = *calls + 1
	}
}

fn run() ! {
	mut m := state.new_machine[OrderState, i64](OrderState{}, state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .ignore_idempotent
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              16
		max_effects_per_transition: 4
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}, reduce_order, check_order_invariant, unsafe { nil })!
	defer {
		m.destroy()
	}
	mut tr := m.step(state.Event[i64]{
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-1'
		}
		payload: 1000
	})!
	defer {
		tr.destroy()
	}
	assert tr.state.total_cents == 1000 && tr.state.charged

	mut ledger := state.new_receipt_ledger(state.ReceiptLedgerConfig{
		max_entries:       8
		max_id_bytes:      64
		max_payload_bytes: 256
		capacity_policy:   .reject_when_full
	})!
	defer {
		ledger.destroy()
	}
	empty_p := []u8{}
	rec_out := ledger.record(state.ReceiptSpec{
		idempotency_key: 'ord-1-charge'
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	})!
	assert rec_out == .recorded

	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono_clk := clk.monotonic_source()!
	cfg := workflow.RunConfig{
		run_id:            'run-1'
		workflow_name:     'order_checkout'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  .mark_uncertain
		clock:             mono_clk
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
		max_steps:         16
		max_timers:        16
		max_compensations: 16
		max_id_bytes:      64
		max_payload_bytes: 512
	}
	mut wf := workflow.start_memory(cfg)!
	defer {
		wf.destroy()
	}
	mut calls := 0
	mut ctx := bctx.background()
	eff := tr.effect_at(0)!
	mut out := wf.apply_effect(mut ctx, eff, workflow.EffectApplyOptions{
		idempotency: .deduplicated_key
		retry_match: .never_retry
		step_fn:     charge_step
		user_data:   voidptr(&calls)
	})!
	defer {
		out.destroy()
	}
	assert out.disposition == .executed && calls == 1

	fire_at := wf.schedule_timer(mut ctx, 'hold-expire', 500_000)!
	assert fire_at == 1_500_000
	comp_p := [u8(`r`), `e`, `f`]
	defer {
		unsafe { comp_p.free() }
	}
	wf.register_compensation(mut ctx, workflow.CompensationSpec{
		idempotency_key: 'comp-1'
		idempotency:     .deduplicated_key
		target:          'refund_card'
		payload:         comp_p
	})!

	// Reopen from journal bytes and replay step idempotently (0 extra calls).
	mut raw := []u8{len: int(wf.journal_size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	n := wf.copy_journal_bytes_into(mut raw)!
	mut wf2 := workflow.resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		wf2.destroy()
	}
	mut out2 := wf2.apply_effect(mut ctx, eff, workflow.EffectApplyOptions{
		idempotency: .deduplicated_key
		retry_match: .never_retry
		step_fn:     charge_step
		user_data:   voidptr(&calls)
	})!
	defer {
		out2.destroy()
	}
	assert out2.disposition == .replayed && out2.replayed && calls == 1

	clk.advance(500_000)!
	mut polled := wf2.poll_timers(mut ctx)!
	defer {
		polled.destroy()
	}
	assert polled.fired_count == 1
	assert wf2.timer_status('hold-expire') or { workflow.TimerStatus.unset } == .fired

	mut comp_calls := 0
	creport := wf2.compensate(mut ctx, comp_refund, voidptr(&comp_calls))!
	assert creport.executed_count == 1 && comp_calls == 1 && wf2.status() == .compensated
	println('state ok')
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('state example failed')
		exit(1)
	}
}
