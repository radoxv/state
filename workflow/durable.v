// Persistent monotonic timers, LIFO saga compensations, and WFS1 checkpoint /
// compaction operations on workflow.Run.
module workflow

import base.context as bctx
import base.errors
import state

// timer_status returns the persisted TimerStatus for user timer_id, or none if absent.
pub fn (r &Run) timer_status(timer_id string) ?TimerStatus {
	_ = timer_id
	return none
}

// next_timer_due_ns returns the earliest pending user or retry timer deadline, or none.
pub fn (r &Run) next_timer_due_ns() ?u64 {
	return none
}

// schedule_timer persists a user monotonic timer firing at now_ns + delay_ns and returns fire_at_ns.
// Re-scheduling the same timer_id with identical delay_ns returns its original fire_at_ns idempotently.
pub fn (mut r Run) schedule_timer(mut ctx bctx.Context, timer_id string, delay_ns u64) !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = timer_id
	_ = delay_ns
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// cancel_timer durably cancels a pending user workflow timer.
pub fn (mut r Run) cancel_timer(mut ctx bctx.Context, timer_id string) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = timer_id
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// poll_timers fires all pending user timers due at or before clock.now_ns() in deterministic order.
pub fn (mut r Run) poll_timers(mut ctx bctx.Context) !TimerPollReport {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// register_compensation durably appends a saga compensation action to the LIFO stack.
pub fn (mut r Run) register_compensation(mut ctx bctx.Context, spec CompensationSpec) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = spec
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// reconcile_compensation explicitly resolves an .uncertain saga compensation.
pub fn (mut r Run) reconcile_compensation(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = idempotency_key
	_ = resolved
	_ = error_code
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// compensate executes pending saga compensations strictly in reverse (LIFO) order.
pub fn (mut r Run) compensate(mut ctx bctx.Context, handler CompensationFn, user_data voidptr) !CompensationReport {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	_ = ctx
	_ = handler
	_ = user_data
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// checkpoint encodes full workflow state as a WFS1 snapshot in the underlying journal.
pub fn (mut r Run) checkpoint() !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	return errors.new_literal(70199, .unsupported, 'not implemented')
}

// compact trims journal records prior to the latest persisted checkpoint snapshot.
pub fn (mut r Run) compact() !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	return errors.new_literal(70199, .unsupported, 'not implemented')
}
