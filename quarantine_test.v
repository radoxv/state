module state

import base.errors

fn quarantine_config(policy PurgePolicy, capacity int) QuarantineConfig {
	return QuarantineConfig{
		max_entries:         capacity
		max_target_id_bytes: 8
		max_reason_bytes:    8
		default_ttl_ns:      5
		max_ttl_ns:          10
		purge_policy:        policy
	}
}

fn test_quarantine_validates_config_and_zero_ledger() {
	cfg := quarantine_config(.manual_gc_only, 1)
	cfg.validate() or { panic(err) }
	invalid_configs := [
		QuarantineConfig{},
		QuarantineConfig{ ...cfg, purge_policy: .unset },
		QuarantineConfig{ ...cfg, max_entries: max_int },
		QuarantineConfig{ ...cfg, max_target_id_bytes: 0 },
		QuarantineConfig{ ...cfg, max_reason_bytes: -1 },
		QuarantineConfig{ ...cfg, default_ttl_ns: 0 },
		QuarantineConfig{ ...cfg, max_ttl_ns: 0 },
		QuarantineConfig{ ...cfg, default_ttl_ns: 11 },
	]
	defer {
		unsafe { invalid_configs.free() }
	}
	for invalid in invalid_configs {
		if _ := invalid.validate() {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
	}
	mut zero := QuarantineLedger{}
	zero.destroy()
	zero.logical_delete('key', 'target', 'reason', 1, 0) or {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
		return
	}
	assert false
}

struct InvalidQuarantine {
	key    string = 'key'
	target string = 'target'
	reason string = 'reason'
	now    i64    = 1
	ttl    i64    = 5
	code   int    = err_invalid_event
}

fn test_quarantine_rejects_bad_inputs_without_reserving_keys_or_capacity() ! {
	mut l := new_quarantine_ledger(quarantine_config(.strict_ttl_required, 1))!
	defer {
		l.destroy()
		l.destroy()
	}
	bad := [
		InvalidQuarantine{ key: '' },
		InvalidQuarantine{ key: 'overbound' },
		InvalidQuarantine{ target: '' },
		InvalidQuarantine{ target: 'overbound' },
		InvalidQuarantine{ reason: '' },
		InvalidQuarantine{ reason: 'overbound' },
		InvalidQuarantine{ now: -1 },
		InvalidQuarantine{ ttl: 0 },
		InvalidQuarantine{ ttl: -1 },
		InvalidQuarantine{ ttl: 11 },
		InvalidQuarantine{ now: max_i64 - 4, code: err_overflow },
	]
	defer {
		unsafe { bad.free() }
	}
	for spec in bad {
		if _ := l.logical_delete(spec.key, spec.target, spec.reason, spec.now, spec.ttl) {
			assert false
		} else {
			assert errors.code_of(err) == spec.code
			errors.destroy_error(err)
		}
		assert l.get(spec.target) == none && l.receipt(spec.key, .quarantined) == none
	}
	a := l.logical_delete('key', 'target', 'reason', max_i64 - 5, 5)!
	assert a.expires_at_ns == max_i64
	assert l.receipt('key', .unset) == none
	assert l.receipt('unknown', .quarantined) == none
}

fn test_quarantine_idempotency_survives_restore_and_capacity_pressure() ! {
	mut l := new_quarantine_ledger(quarantine_config(.manual_gc_only, 2))!
	defer {
		l.destroy()
	}
	first := l.logical_delete('first', 'target', 'reason', 10, 0)!
	assert first.expires_at_ns == 15
	assert l.logical_delete('first', 'target', 'reason', 12, 5)! == first

	if _ := l.logical_delete('second', 'target', 'reason', 12, 5) {
		assert false
	} else {
		assert errors.code_of(err) == err_receipt_conflict
		errors.destroy_error(err)
	}
	if _ := l.restore('unknown', 12) {
		assert false
	} else {
		assert errors.code_of(err) == err_quarantine_not_found
		errors.destroy_error(err)
	}
	if _ := l.restore('target', 9) {
		assert false
	} else {
		assert errors.code_of(err) == err_transition_rejected
		errors.destroy_error(err)
	}
	restored := l.restore('target', 14)!
	logical := l.receipt('first', .quarantined) or { return error('missing logical receipt') }
	resolved := l.receipt('first', .restored) or { return error('missing restore receipt') }
	assert restored.state == .restored && resolved.effect_id == logical.effect_id
	assert logical.result_payload[0] == u8(QuarantineState.quarantined)
	assert resolved.result_payload[0] == u8(QuarantineState.restored)
	if _ := l.restore('target', 14) {
		assert false
	} else {
		assert errors.code_of(err) == err_transition_rejected
		errors.destroy_error(err)
	}
	second := l.logical_delete('second', 'target', 'reason', 15, 5)!
	if _ := l.logical_delete('third', 'other', 'reason', 15, 5) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert l.logical_delete('first', 'target', 'reason', 16, 5)! == restored
	assert l.logical_delete('second', 'target', 'reason', 16, 5)! == second
	assert l.get('target')? == second && l.receipt('third', .quarantined) == none
}

struct QuarantineTestPurger {
mut:
	calls int
	fail  bool
}

fn quarantine_test_purge(user_data voidptr, target string) ! {
	mut purger := unsafe { &QuarantineTestPurger(user_data) }
	assert target == 'target'
	purger.calls++
	if purger.fail {
		return errors.new_literal(err_transition_rejected, .conflict, 'purge did not complete')
	}
}

fn test_quarantine_law_restore_window_and_purge_are_disjoint_at_boundary() ! {
	// Each trial crosses the same one-nanosecond boundary at a different epoch.
	for i in 0 .. 10 {
		now := i64(i * 10)
		mut l := new_quarantine_ledger(quarantine_config(.strict_ttl_required, 1))!
		defer {
			l.destroy()
		}
		mut purger := QuarantineTestPurger{
			fail: true
		}
		before := l.logical_delete('key', 'target', 'reason', now, 5)!
		early := l.purge_expired(now + 4, 1, quarantine_test_purge, &purger)!
		assert early.scanned == 0 && early.remaining_quarantined == 1 && purger.calls == 0
		if _ := l.restore('target', now + 5) {
			assert false
		} else {
			assert errors.code_of(err) == err_quarantine_expired
			errors.destroy_error(err)
		}
		failed := l.purge_expired(now + 5, 1, quarantine_test_purge, &purger)!
		assert failed.scanned == 1 && failed.purged == 0 && failed.failed == 1
		assert failed.remaining_quarantined == 1 && l.get('target')? == before
		assert l.receipt('key', .physically_purged) == none

		purger.fail = false
		retried := l.purge_expired(now + 5, 1, quarantine_test_purge, &purger)!
		assert retried.scanned == 1 && retried.purged == 1 && retried.remaining_quarantined == 0
		terminal := l.receipt('key', .physically_purged) or { return error('missing purge receipt') }
		assert terminal.status == .succeeded
		assert terminal.result_payload[0] == u8(QuarantineState.physically_purged)
		after := l.purge_expired(now + 6, 1, quarantine_test_purge, &purger)!
		assert after.scanned == 0 && purger.calls == 2
		assert l.logical_delete('key', 'target', 'reason', now + 6, 5)!.state == .physically_purged
		if _ := l.logical_delete('new-key', 'target', 'reason', now + 6, 5) {
			assert false
		} else {
			assert errors.code_of(err) == err_already_purged
			errors.destroy_error(err)
		}
	}
}

struct QuarantineBatchProbe {
mut:
	attempts int
}

fn quarantine_mixed_batch_purge(user_data voidptr, target string) ! {
	mut probe := unsafe { &QuarantineBatchProbe(user_data) }
	probe.attempts++
	if probe.attempts == 1 {
		assert target == 'first'
		return errors.new_literal(err_transition_rejected, .conflict, 'first purge failed')
	}
	assert probe.attempts == 2 && target == 'second'
}

fn test_quarantine_batch_continues_after_failure_without_exceeding_limit() ! {
	mut l := new_quarantine_ledger(quarantine_config(.strict_ttl_required, 3))!
	defer {
		l.destroy()
	}
	first := l.logical_delete('k1', 'first', 'reason', 10, 5)!
	_ = l.logical_delete('k2', 'second', 'reason', 10, 5)!
	third := l.logical_delete('k3', 'third', 'reason', 10, 5)!
	mut probe := QuarantineBatchProbe{}

	report := l.purge_expired(15, 2, quarantine_mixed_batch_purge, &probe)!
	assert report.scanned == 2 && report.purged == 1 && report.failed == 1
	assert report.remaining_quarantined == 2 && probe.attempts == 2
	assert l.get('first')? == first && l.receipt('k1', .physically_purged) == none
	assert l.get('second')?.state == .physically_purged && l.receipt('k2', .physically_purged) != none
	assert l.get('third')? == third && l.receipt('k3', .physically_purged) == none
}

fn quarantine_fail_first(_ voidptr, target string) ! {
	if target == 'first' {
		return errors.new_literal(err_transition_rejected, .conflict, 'first purge failed')
	}
}

fn test_quarantine_small_batches_rotate_past_persistent_failure() ! {
	mut l := new_quarantine_ledger(quarantine_config(.strict_ttl_required, 3))!
	defer {
		l.destroy()
	}
	first := l.logical_delete('k1', 'first', 'reason', 10, 5)!
	_ = l.logical_delete('k2', 'second', 'reason', 10, 5)!
	_ = l.logical_delete('k3', 'third', 'reason', 10, 5)!

	failed := l.purge_expired(15, 1, quarantine_fail_first, unsafe { nil })!
	assert failed == PurgeReport{ scanned: 1, failed: 1, remaining_quarantined: 3 }
	second := l.purge_expired(15, 1, quarantine_fail_first, unsafe { nil })!
	assert second == PurgeReport{ scanned: 1, purged: 1, remaining_quarantined: 2 }
	assert l.get('second')?.state == .physically_purged
	assert l.get('third')?.state == .quarantined
	third := l.purge_expired(15, 1, quarantine_fail_first, unsafe { nil })!
	assert third == PurgeReport{ scanned: 1, purged: 1, remaining_quarantined: 1 }
	assert l.get('third')?.state == .physically_purged
	retried := l.purge_expired(15, 1, quarantine_fail_first, unsafe { nil })!
	assert retried == PurgeReport{ scanned: 1, failed: 1, remaining_quarantined: 1 }
	assert l.get('first')? == first && l.receipt('k1', .physically_purged) == none
}

fn quarantine_purge_ok(_ voidptr, _ string) ! {}

fn test_quarantine_successful_batches_keep_insertion_order_as_entries_expire() ! {
	mut l := new_quarantine_ledger(quarantine_config(.strict_ttl_required, 3))!
	defer {
		l.destroy()
	}
	_ = l.logical_delete('k1', 'first', 'reason', 10, 6)!
	_ = l.logical_delete('k2', 'second', 'reason', 10, 5)!
	_ = l.logical_delete('k3', 'third', 'reason', 10, 6)!
	_ = l.purge_expired(15, 1, quarantine_purge_ok, unsafe { nil })!
	assert l.get('second')?.state == .physically_purged
	_ = l.purge_expired(16, 1, quarantine_purge_ok, unsafe { nil })!
	assert l.get('first')?.state == .physically_purged
	assert l.get('third')?.state == .quarantined
}

fn quarantine_reentrant_purge(user_data voidptr, target string) ! {
	mut ledger := unsafe { &QuarantineLedger(user_data) }
	ledger.destroy()
	if _ := ledger.restore(target, 4) {
		assert false
	} else {
		assert errors.code_of(err) == err_transition_rejected
		errors.destroy_error(err)
	}
}

fn test_quarantine_rejects_invalid_batch_and_reentrant_mutation() ! {
	mut l := new_quarantine_ledger(quarantine_config(.manual_gc_only, 1))!
	defer {
		l.destroy()
	}
	_ = l.logical_delete('key', 'target', 'reason', 0, 0)!
	if _ := l.purge_expired(5, 0, quarantine_reentrant_purge, &l) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_event
		errors.destroy_error(err)
	}
	if _ := l.purge_expired(5, 1, unsafe { nil }, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_event
		errors.destroy_error(err)
	}
	assert l.get('target')?.state == .quarantined
	report := l.purge_expired(5, 1, quarantine_reentrant_purge, &l)!
	assert report.purged == 1
	assert l.get('target')?.state == .physically_purged
}
