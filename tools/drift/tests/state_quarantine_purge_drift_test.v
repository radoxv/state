module main

import base.errors
import drift_v
import json2
import state

struct QuarantineObservation {
mut:
	ok            bool = true
	error_code    string
	category      string
	int_output    int
	int_secondary int
	int_tertiary  int
	bool_output   bool
	text_output   string
	items         []string
}

fn (mut obs QuarantineObservation) reject(err IError) {
	obs.ok = false
	obs.error_code = '${errors.code_of(err)}'
	obs.category = errors.code_name(errors.category_of(err))
	errors.destroy_error(err)
}

struct QuarantinePurgeProbe {
mut:
	targets []string
	fail    bool
}

fn observe_quarantine_purge(user_data voidptr, target string) ! {
	mut probe := unsafe { &QuarantinePurgeProbe(user_data) }
	probe.targets << target
	if probe.fail {
		return errors.new_literal(state.err_transition_rejected, .conflict, 'purge did not complete')
	}
}

fn quarantine_case_config(policy state.PurgePolicy, ttl i64, max_ttl i64) state.QuarantineConfig {
	return state.QuarantineConfig{
		max_entries:         4
		max_target_id_bytes: 64
		max_reason_bytes:    64
		default_ttl_ns:      ttl
		max_ttl_ns:          max_ttl
		purge_policy:        policy
	}
}

fn terminal_quarantine_receipt(l &state.QuarantineLedger, key string, phase state.QuarantineState) !state.ReceiptView {
	receipt := l.receipt(key, phase) or { return error('missing phase receipt') }
	return receipt
}

fn run_quarantine_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut obs := QuarantineObservation{}
	mut writes := []string{cap: 2}
	mut probe := QuarantinePurgeProbe{
		targets: []string{cap: 4}
	}
	defer {
		unsafe {
			writes.free()
			probe.targets.trim(0)
			probe.targets.free()
			if obs.error_code != '' {
				obs.error_code.free()
			}
		}
	}
	if op == 'config_rejection' {
		ttl := ctx.when_int(case_id, 'int_arg')!
		max_ttl := ctx.when_int(case_id, 'int_limit')!
		if mut invalid := state.new_quarantine_ledger(quarantine_case_config(.manual_gc_only, ttl,
			max_ttl)) {
			invalid.destroy()
			writes << 'quarantine_ledger'
		} else {
			obs.reject(err)
		}
		if mut invalid := state.new_quarantine_ledger(quarantine_case_config(.unset, max_ttl,
			max_ttl)) {
			invalid.destroy()
			writes << 'quarantine_ledger'
		} else {
			obs.bool_output = errors.code_of(err) == state.err_invalid_config
			errors.destroy_error(err)
		}
	} else {
		mut l := state.new_quarantine_ledger(quarantine_case_config(.strict_ttl_required, 25,
			100))!
		defer {
			l.destroy()
		}
		now := ctx.when_int(case_id, 'int_input')!
		ttl := ctx.when_int(case_id, 'int_arg')!
		match op {
			'purge_batch' {
				_ = l.logical_delete('fresh-key', 'fresh', 'proof', now + 1, ttl)!
				_ = l.logical_delete('first-key', 'expired-first', 'proof', now, ttl)!
				_ = l.logical_delete('second-key', 'expired-second', 'proof', now, ttl)!
				boundary := ctx.when_int(case_id, 'int_extra')!
				limit := int(ctx.when_int(case_id, 'int_limit')!)
				early := l.purge_expired(boundary - 1, limit, observe_quarantine_purge, &probe)!
				report := l.purge_expired(boundary, limit, observe_quarantine_purge, &probe)!
				obs.int_output = report.scanned
				obs.int_secondary = report.purged
				obs.int_tertiary = report.remaining_quarantined
				obs.items = probe.targets
				fresh := l.get('fresh') or { return error('missing fresh target') }
				second := l.get('expired-second') or { return error('missing expired target') }
				obs.bool_output = early.scanned == 0 && report.failed == 0
					&& fresh.state == .quarantined && second.state == .quarantined
				if report.purged > 0 {
					writes << 'quarantine_ledger'
				}
				if _ := l.receipt('first-key', .physically_purged) {
					writes << 'receipt_ledger'
				}
			}
			'logical_delete', 'retry_conflict', 'restore', 'restore_after_purge', 'callback_failure' {
				target := ctx.when_str(case_id, 'text_arg')!
				key := if op == 'logical_delete' || op == 'retry_conflict' {
					ctx.when_str(case_id, 'text_extra')!
				} else {
					'delete-key'
				}
				before := l.logical_delete(key, target, 'proof', now, ttl)!
				logical := terminal_quarantine_receipt(&l, key, .quarantined)!
				match op {
					'logical_delete' {
						obs.text_output = before.state.str()
						obs.int_output = int(before.expires_at_ns)
						obs.bool_output = before.target_id == target && before.idempotency_key == key
							&& before.quarantined_at_ns == now && before.receipt_status == .succeeded
							&& logical.status == .succeeded && logical.idempotency_key == key
							&& l.receipt(key, .physically_purged) == none
						if _ := l.get(target) {
							writes << 'quarantine_ledger'
						}
						writes << 'receipt_ledger'
					}
					'retry_conflict' {
						retry := l.logical_delete(key, target, 'proof', now + 1, ttl)!
						if _ := l.logical_delete(key, target, 'different reason', now, ttl) {
						} else {
							obs.reject(err)
						}
						after := l.get(target) or { return error('missing retried target') }
						receipt := terminal_quarantine_receipt(&l, key, .quarantined)!
						obs.int_output = int(after.expires_at_ns)
						obs.bool_output = retry == before && after == before && receipt == logical
						if retry != before || after != before {
							writes << 'quarantine_ledger'
						}
						if receipt != logical || l.receipt(key, .restored) != none
							|| l.receipt(key, .physically_purged) != none {
							writes << 'receipt_ledger'
						}
					}
					'restore' {
						at := ctx.when_int(case_id, 'int_extra')!
						restored := l.restore(target, at)!
						resolution := terminal_quarantine_receipt(&l, key, .restored)!
						obs.text_output = restored.state.str()
						obs.bool_output = restored.receipt_status == .succeeded
							&& resolution.status == .succeeded && resolution.effect_id == logical.effect_id
							&& l.receipt(key, .physically_purged) == none
						if restored != before {
							writes << 'quarantine_ledger'
						}
						writes << 'receipt_ledger'
					}
					'restore_after_purge', 'callback_failure' {
						at := ctx.when_int(case_id, 'int_extra')!
						probe.fail = op == 'callback_failure'
						report := l.purge_expired(at, 1, observe_quarantine_purge, &probe)!
						purged := l.get(target) or { return error('missing target after callback') }
						if probe.fail {
							obs.int_output = report.scanned
							obs.int_secondary = report.failed
							obs.int_tertiary = report.remaining_quarantined
							receipt := terminal_quarantine_receipt(&l, key, .quarantined)!
							obs.bool_output = purged == before && receipt == logical
								&& l.receipt(key, .physically_purged) == none && report.purged == 0
								&& probe.targets.len == 1 && probe.targets[0] == target
							if purged != before || report.remaining_quarantined != 1 {
								writes << 'quarantine_ledger'
							}
							if receipt != logical || l.receipt(key, .physically_purged) != none {
								writes << 'receipt_ledger'
							}
						} else {
							terminal := terminal_quarantine_receipt(&l, key, .physically_purged)!
							if _ := l.restore(target, at) {
							} else {
								obs.reject(err)
							}
							after := l.get(target) or { return error('missing purged target') }
							obs.bool_output = purged == after && report.purged == 1
								&& terminal.status == .succeeded && terminal.effect_id == logical.effect_id
								&& l.receipt(key, .restored) == none
							if purged != after {
								writes << 'quarantine_ledger'
							}
							terminal_after := terminal_quarantine_receipt(&l, key, .physically_purged)!
							if terminal_after != terminal || l.receipt(key, .restored) != none {
								writes << 'receipt_ledger'
							}
						}
						obs.text_output = purged.state.str()
					}
					else {}
				}
			}
			else {
				return error('unknown quarantine proof case')
			}
		}
		// Target views in the probe borrow from l, so encode before destroying l.
		emit_quarantine_observation(mut ctx, case_id, obs, writes)!
		return
	}
	emit_quarantine_observation(mut ctx, case_id, obs, writes)!
}

fn emit_quarantine_observation(mut ctx drift_v.DriftContext, case_id string, obs QuarantineObservation, writes []string) ! {
	encoded := json2.encode(obs)
	entry_writes := if 'quarantine_ledger' in writes { 1 } else { 0 }
	receipt_writes := if 'receipt_ledger' in writes { 1 } else { 0 }
	frame := '{"quarantine_ledger":{"writes":${entry_writes}},"receipt_ledger":{"writes":${receipt_writes}}}'
	defer {
		unsafe {
			encoded.free()
			frame.free()
		}
	}
	ctx.check_projection(case_id, encoded)!
	ctx.check_frame(case_id, frame)!
	if !ctx.in_mutation {
		ctx.record_observation_with_writes(case_id, json2.decode[json2.Any](encoded)!, writes.clone())
	}
}

fn test_state_quarantine_purge_contract() ! {
	cases := [
		'quarantine-records-logical-receipt',
		'quarantine-retry-is-idempotent-and-conflict-is-atomic',
		'quarantine-restore-before-expiry-records-receipt',
		'quarantine-restore-after-purge-is-rejected',
		'quarantine-purge-respects-expiry-and-batch',
		'quarantine-purge-callback-error-preserves-entry',
		'quarantine-config-rejects-unset-and-invalid-bounds',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'state-quarantine-purge'
		test:     'tools.drift.tests.state_quarantine_purge_drift_test#test_state_quarantine_purge_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for case_id in ctx.cases {
			run_quarantine_case(mut ctx, case_id)!
		}
	})!
	assert outcome == 'passed'
}
