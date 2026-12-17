// Persistent monotonic timers, LIFO saga compensations, and WFS1 checkpoint /
// compaction operations on workflow.Run.
module workflow

import base.context as bctx
import base.errors
import memory
import state

// timer_status returns the persisted TimerStatus for user timer_id, or none if absent.
pub fn (r &Run) timer_status(timer_id string) ?TimerStatus {
	if !r.initialized || r.closed || timer_id == '' {
		return none
	}
	idx := r.find_timer_idx(timer_id)
	if idx < 0 {
		return none
	}
	return r.timers[idx].status
}

// next_timer_due_ns returns the earliest pending user or retry timer deadline, or none.
pub fn (r &Run) next_timer_due_ns() ?u64 {
	if !r.initialized || r.closed {
		return none
	}
	mut has := false
	mut min_ns := u64(0)
	for i in 0 .. r.timers.len {
		if r.timers[i].status == .pending {
			if !has || r.timers[i].fire_at_ns < min_ns {
				min_ns = r.timers[i].fire_at_ns
				has = true
			}
		}
	}
	for i in 0 .. r.steps.len {
		if r.steps[i].status == .failed_retryable {
			if !has || r.steps[i].next_retry_at_ns < min_ns {
				min_ns = r.steps[i].next_retry_at_ns
				has = true
			}
		}
	}
	if !has {
		return none
	}
	return min_ns
}

fn (mut r Run) schedule_timer_internal(mut ctx bctx.Context, timer_id string, delay_ns u64) !(u64, CheckpointOutcome) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	check_wf_ctx(&ctx)!
	if r.status_val == .awaiting_reconciliation {
		return errors.new_literal(err_uncertain_step, .conflict, 'workflow run awaiting reconciliation')
	}
	if r.status_val != .running {
		return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
	}
	if timer_id == '' || timer_id.len > r.max_id_bytes {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid timer_id')
	}
	idx := r.find_timer_idx(timer_id)
	if idx >= 0 {
		if r.timers[idx].delay_ns == delay_ns {
			return r.timers[idx].fire_at_ns, CheckpointOutcome{
				status: .not_needed
			}
		}
		return errors.new_literal(err_timer_conflict, .conflict, 'timer already exists with different delay_ns')
	}
	if r.timers.len >= r.max_timers {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_timers exceeded')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	fire_at_ns := memory.checked_add_u64(now_ns, delay_ns) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'timer fire_at_ns overflow')
	}
	next_seq := memory.checked_add_u64(r.next_timer_seq, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'timer sequence overflow')
	}
	r.timer_index.ensure_timer_cap(r.timers, r.timers.len + 1)!
	rec := WfRecord{
		kind:            .timer_scheduled
		timer_id:        timer_id
		timer_seq:       r.next_timer_seq
		delay_ns:        delay_ns
		fire_at_ns:      fire_at_ns
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	th := wf_hash_str(timer_id)
	new_tidx := r.timers.len
	r.timers << TimerEntry{
		timer_id:   timer_id.clone()
		id_hash:    th
		timer_seq:  r.next_timer_seq
		delay_ns:   delay_ns
		fire_at_ns: fire_at_ns
		status:     .pending
	}
	wf_insert_bucket(mut r.timer_index.buckets, th, new_tidx)
	r.wfs1_timers_bytes = sat_add_u64(r.wfs1_timers_bytes, wfs1_timer_entry_len(&r.timers[new_tidx]))
	r.next_timer_seq = next_seq
	ckpt := r.evaluate_and_run_checkpoint()
	return fire_at_ns, ckpt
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
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	fire_at_ns, _ := r.schedule_timer_internal(mut ctx, timer_id, delay_ns)!
	return fire_at_ns
}

// cancel_timer durably cancels a pending user workflow timer.
pub fn (mut r Run) cancel_timer(mut ctx bctx.Context, timer_id string) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if r.status_val == .awaiting_reconciliation {
		return errors.new_literal(err_uncertain_step, .conflict, 'workflow run awaiting reconciliation')
	}
	if r.status_val != .running {
		return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
	}
	if timer_id == '' || timer_id.len > r.max_id_bytes {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid timer_id')
	}
	idx := r.find_timer_idx(timer_id)
	if idx < 0 || r.timers[idx].status != .pending {
		return errors.new_literal(err_timer_conflict, .conflict, 'timer missing or not pending')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .timer_canceled
		timer_id:        timer_id
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	r.timers[idx].status = .canceled
	_ = r.evaluate_and_run_checkpoint()
}

// poll_timers fires all pending user timers due at or before clock.now_ns() in deterministic order.
pub fn (mut r Run) poll_timers(mut ctx bctx.Context) !TimerPollReport {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if r.status_val == .awaiting_reconciliation {
		return errors.new_literal(err_uncertain_step, .conflict, 'workflow run awaiting reconciliation')
	}
	if r.status_val != .running {
		return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	mut due := []int{cap: r.timers.len}
	defer {
		unsafe {
			if due.cap > 0 {
				due.free()
			}
		}
	}
	for i in 0 .. r.timers.len {
		if r.timers[i].status == .pending && r.timers[i].fire_at_ns <= now_ns {
			due << i
		}
	}
	// Deterministic insertion sort by (fire_at_ns, timer_seq).
	for i := 1; i < due.len; i++ {
		key_idx := due[i]
		key_fire := r.timers[key_idx].fire_at_ns
		key_seq := r.timers[key_idx].timer_seq
		mut j := i - 1
		for j >= 0 {
			cur_idx := due[j]
			cur_fire := r.timers[cur_idx].fire_at_ns
			cur_seq := r.timers[cur_idx].timer_seq
			if cur_fire > key_fire || (cur_fire == key_fire && cur_seq > key_seq) {
				due[j + 1] = cur_idx
				j--
			} else {
				break
			}
		}
		due[j + 1] = key_idx
	}
	mut fired_ids := []string{cap: due.len}
	mut ok := false
	defer {
		if !ok {
			unsafe {
				if fired_ids.cap > 0 {
					fired_ids.free()
				}
			}
		}
	}
	for k in 0 .. due.len {
		idx := due[k]
		rec := WfRecord{
			kind:            .timer_fired
			timer_id:        r.timers[idx].timer_id
			observed_now_ns: now_ns
		}
		_ = r.append_wf_record(rec)!
		r.last_observed_now_ns = now_ns
		r.timers[idx].status = .fired
		if r.timers[idx].timer_id != '' {
			fired_ids << r.timers[idx].timer_id.clone()
		}
	}
	ckpt := if fired_ids.len > 0 {
		r.evaluate_and_run_checkpoint()
	} else {
		CheckpointOutcome{
			status: .not_needed
		}
	}
	ok = true
	return TimerPollReport{
		fired_count: fired_ids.len
		checkpoint:  ckpt
		fired_ids:   fired_ids
	}
}

fn (mut r Run) register_compensation_internal(mut ctx bctx.Context, spec CompensationSpec) !CheckpointOutcome {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	check_wf_ctx(&ctx)!
	if r.status_val == .awaiting_reconciliation {
		return errors.new_literal(err_uncertain_step, .conflict, 'workflow run awaiting reconciliation')
	}
	if r.status_val != .running {
		return errors.new_literal(err_invalid_state, .conflict, 'workflow run is not running')
	}
	if spec.idempotency_key == '' || spec.idempotency_key.len > r.max_id_bytes
		|| spec.target == '' || spec.target.len > r.max_id_bytes {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid compensation spec')
	}
	if spec.idempotency == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'compensation idempotency must be set')
	}
	if spec.payload.len > r.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'compensation payload exceeds max_payload_bytes')
	}
	idx := r.find_comp_idx(spec.idempotency_key)
	if idx >= 0 {
		existing := &r.compensations[idx]
		if existing.idempotency == spec.idempotency && existing.target == spec.target
			&& bytes_equal_wf(existing.payload, spec.payload) {
			return CheckpointOutcome{
				status: .not_needed
			}
		}
		return errors.new_literal(err_nondeterministic_replay, .conflict, 'conflicting compensation registration')
	}
	if r.compensations.len >= r.max_compensations {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_compensations exceeded')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	next_seq := memory.checked_add_u64(r.next_comp_seq, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'compensation sequence overflow')
	}
	r.comp_index.ensure_comp_cap(r.compensations, r.compensations.len + 1)!
	rec := WfRecord{
		kind:            .comp_registered
		comp_seq:        r.next_comp_seq
		idempotency_key: spec.idempotency_key
		idempotency:     spec.idempotency
		target:          spec.target
		observed_now_ns: now_ns
		payload:         spec.payload
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	ch := wf_hash_str(spec.idempotency_key)
	new_cidx := r.compensations.len
	r.compensations << CompEntry{
		comp_seq:        r.next_comp_seq
		idempotency_key: spec.idempotency_key.clone()
		key_hash:        ch
		idempotency:     spec.idempotency
		target:          spec.target.clone()
		payload:         clone_bytes_wf(spec.payload)
		status:          .registered
	}
	wf_insert_bucket(mut r.comp_index.buckets, ch, new_cidx)
	r.wfs1_comps_bytes = sat_add_u64(r.wfs1_comps_bytes, wfs1_comp_entry_len(&r.compensations[new_cidx]))
	r.next_comp_seq = next_seq
	return r.evaluate_and_run_checkpoint()
}

// register_compensation durably appends a saga compensation action to the LIFO stack.
pub fn (mut r Run) register_compensation(mut ctx bctx.Context, spec CompensationSpec) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	_ = r.register_compensation_internal(mut ctx, spec)!
}

// reconcile_compensation explicitly resolves an .uncertain saga compensation.
pub fn (mut r Run) reconcile_compensation(mut ctx bctx.Context, idempotency_key string, resolved state.ReceiptStatus, error_code int) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if !error_code_fits_i32(error_code) {
		return errors.new_literal(err_overflow, .invalid_input, 'compensation error_code outside i32 range')
	}
	if idempotency_key == '' || idempotency_key.len > r.max_id_bytes {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid compensation idempotency_key')
	}
	if resolved != .succeeded && resolved != .failed_permanent && resolved != .failed_retryable {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid compensation reconcile target status')
	}
	idx := r.find_comp_idx(idempotency_key)
	if idx < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'compensation not found for reconciliation')
	}
	if r.compensations[idx].status != .uncertain {
		return errors.new_literal(err_invalid_state, .conflict, 'compensation is not uncertain')
	}
	now_ns := r.clock.now_ns()
	if now_ns < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	rec := WfRecord{
		kind:            .comp_reconciled
		idempotency_key: idempotency_key
		resolved_status: resolved
		error_code:      i32(error_code)
		observed_now_ns: now_ns
	}
	_ = r.append_wf_record(rec)!
	r.last_observed_now_ns = now_ns
	r.compensations[idx].error_code = error_code
	if resolved == .succeeded {
		r.compensations[idx].status = .completed
	} else if resolved == .failed_permanent {
		r.compensations[idx].status = .failed
	} else {
		r.compensations[idx].status = .registered
	}
	r.resolve_reconciliation_status()
	_ = r.evaluate_and_run_checkpoint()
}

// compensate executes pending saga compensations strictly in reverse (LIFO) order.
pub fn (mut r Run) compensate(mut ctx bctx.Context, handler CompensationFn, user_data voidptr) !CompensationReport {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	check_wf_ctx(&ctx)!
	if r.status_val == .compensated {
		return CompensationReport{
			executed_count: 0
			skipped_count:  r.compensations.len
			total_count:    r.compensations.len
			checkpoint:     CheckpointOutcome{
				status: .not_needed
			}
		}
	}
	if r.status_val == .awaiting_reconciliation {
		for i in 0 .. r.compensations.len {
			if r.compensations[i].status == .uncertain
				&& (r.compensations[i].idempotency == .non_idempotent
					|| r.uncertain_policy == .mark_uncertain) {
				return errors.new_literal(err_uncertain_step, .conflict, 'uncertain compensation requires reconciliation')
			}
		}
		return errors.new_literal(err_invalid_state, .conflict, 'workflow run awaiting reconciliation of unrelated step')
	}
	if r.status_val != .running && r.status_val != .failed && r.status_val != .compensating {
		return errors.new_literal(err_invalid_state, .conflict, 'cannot compensate workflow in current state')
	}
	if handler == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'compensation handler must not be nil')
	}
	for i in 0 .. r.compensations.len {
		if r.compensations[i].status == .uncertain {
			if r.compensations[i].idempotency == .non_idempotent
				|| r.uncertain_policy == .mark_uncertain {
				return errors.new_literal(err_uncertain_step, .conflict, 'uncertain compensation requires reconciliation')
			}
		}
	}
	mut executed := 0
	mut skipped := 0
	for idx := r.compensations.len - 1; idx >= 0; idx-- {
		if r.compensations[idx].status == .completed {
			skipped++
			continue
		}
		check_wf_ctx(&ctx)!
		if r.compensations[idx].attempts == max_u32 {
			return errors.new_literal(err_overflow, .invalid_input, 'compensation attempt overflow')
		}
		next_att := r.compensations[idx].attempts + 1
		now_ns := r.clock.now_ns()
		if now_ns < r.last_observed_now_ns {
			return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
		}
		disp_rec := WfRecord{
			kind:            .comp_dispatched
			idempotency_key: r.compensations[idx].idempotency_key
			attempt:         next_att
			observed_now_ns: now_ns
		}
		_ = r.append_wf_record(disp_rec)!
		r.last_observed_now_ns = now_ns
		r.status_val = .compensating
		r.had_comp_started = true
		r.compensations[idx].attempts = next_att
		r.compensations[idx].status = .in_flight

		mut comp_ok := false
		mut comp_cb_code := 0
		if _ := handler(mut ctx, r.compensations[idx].idempotency_key, r.compensations[idx].target,
			r.compensations[idx].payload, user_data) {
			comp_ok = true
		} else {
			comp_cb_code = errors.code_of(err)
			errors.destroy_error(err)
		}
		if comp_ok {
			after_now := r.clock.now_ns()
			if after_now < r.last_observed_now_ns {
				r.compensations[idx].status = .uncertain
				if r.compensations[idx].idempotency == .non_idempotent
					|| r.uncertain_policy == .mark_uncertain {
					r.status_val = .awaiting_reconciliation
				}
				return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
			}
			comp_rec := WfRecord{
				kind:            .comp_completed
				idempotency_key: r.compensations[idx].idempotency_key
				attempt:         next_att
				observed_now_ns: after_now
			}
			_ = r.append_wf_record(comp_rec) or {
				r.compensations[idx].status = .uncertain
				if r.compensations[idx].idempotency == .non_idempotent
					|| r.uncertain_policy == .mark_uncertain {
					r.status_val = .awaiting_reconciliation
				}
				return err
			}
			r.last_observed_now_ns = after_now
			r.compensations[idx].status = .completed
			r.compensations[idx].error_code = 0
			executed++
		} else {
			persisted_cb_code := clamp_error_code_i32(comp_cb_code)
			after_now := r.clock.now_ns()
			if after_now < r.last_observed_now_ns {
				r.compensations[idx].status = .uncertain
				if r.compensations[idx].idempotency == .non_idempotent
					|| r.uncertain_policy == .mark_uncertain {
					r.status_val = .awaiting_reconciliation
				}
				return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
			}
			fail_rec := WfRecord{
				kind:            .comp_failed
				idempotency_key: r.compensations[idx].idempotency_key
				attempt:         next_att
				error_code:      persisted_cb_code
				observed_now_ns: after_now
			}
			_ = r.append_wf_record(fail_rec) or {
				r.compensations[idx].status = .uncertain
				if r.compensations[idx].idempotency == .non_idempotent
					|| r.uncertain_policy == .mark_uncertain {
					r.status_val = .awaiting_reconciliation
				}
				return err
			}
			r.last_observed_now_ns = after_now
			r.compensations[idx].status = .failed
			r.compensations[idx].error_code = int(persisted_cb_code)
			return errors.new_literal(err_step_failed, .unavailable, 'saga compensation handler failed')
		}
	}
	end_now := r.clock.now_ns()
	if end_now < r.last_observed_now_ns {
		return errors.new_literal(err_clock_mismatch, .conflict, 'workflow clock regressed')
	}
	done_rec := WfRecord{
		kind:            .run_compensated
		observed_now_ns: end_now
	}
	_ = r.append_wf_record(done_rec)!
	r.last_observed_now_ns = end_now
	r.status_val = .compensated
	ckpt := r.evaluate_and_run_checkpoint()
	return CompensationReport{
		executed_count: executed
		skipped_count:  skipped
		total_count:    r.compensations.len
		checkpoint:     ckpt
	}
}

// checkpoint encodes full workflow state as a WFS1 snapshot in the underlying journal.
pub fn (mut r Run) checkpoint() !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	snap_seq, _, _ := r.checkpoint_internal()!
	return snap_seq
}

// compact trims journal records prior to the latest persisted checkpoint snapshot.
pub fn (mut r Run) compact() !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized workflow run')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'workflow run is closed')
	}
	if r.in_callback {
		return errors.new_literal(err_invalid_state, .conflict, 're-entrant workflow call')
	}
	r.in_callback = true
	defer {
		r.in_callback = false
	}
	reclaimed, _ := r.compact_internal()!
	return reclaimed
}
