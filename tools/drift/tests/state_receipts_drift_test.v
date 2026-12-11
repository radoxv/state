module main

import base.errors
import drift_v
import state
import x.json2

fn r_bytes_from_text(s string) []u8 {
	mut out := []u8{len: s.len, cap: s.len}
	for i in 0 .. s.len {
		out[i] = s[i]
	}
	return out
}

fn r_text_from_bytes(b []u8) string {
	if b.len == 0 {
		return ''
	}
	mut buf := []u8{len: b.len, cap: b.len}
	for i in 0 .. b.len {
		buf[i] = b[i]
	}
	return unsafe { buf.bytestr() }
}

fn run_state_receipts_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'receipt_idempotent_conflict' {
			key := ctx.when_str(case_id, 'text_arg')!
			ok_str := ctx.when_str(case_id, 'text_extra')!
			mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
				max_entries:       4
				max_id_bytes:      64
				max_payload_bytes: 64
				capacity_policy:   .reject_when_full
			})!
			defer {
				l.destroy()
			}
			p_ok := r_bytes_from_text(ok_str)
			defer {
				unsafe {
					p_ok.free()
				}
			}
			p_bad := r_bytes_from_text('divergent')
			defer {
				unsafe {
					p_bad.free()
				}
			}
			_ = l.record(state.ReceiptSpec{
				idempotency_key: key
				effect_id:       1
				attempt:         1
				status:          .succeeded
				result_payload:  p_ok
			})!
			hit := l.record(state.ReceiptSpec{
				idempotency_key: key
				effect_id:       1
				attempt:         1
				status:          .succeeded
				result_payload:  p_ok
			})!
			bool_out = hit == .idempotent_hit
			if _ := l.record(state.ReceiptSpec{
				idempotency_key: key
				effect_id:       1
				attempt:         1
				status:          .succeeded
				result_payload:  p_bad
			}) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			v := l.get(key) or { return error('missing receipt') }
			text_out = r_text_from_bytes(v.result_payload)
		}
		'receipt_uncertain_reconcile' {
			key := ctx.when_str(case_id, 'text_arg')!
			mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
				max_entries:       4
				max_id_bytes:      64
				max_payload_bytes: 64
				capacity_policy:   .reject_when_full
			})!
			defer {
				l.destroy()
			}
			empty_p := []u8{}
			_ = l.record(state.ReceiptSpec{
				idempotency_key: key
				effect_id:       1
				attempt:         1
				status:          .uncertain
				result_payload:  empty_p
			})!
			if _ := l.record(state.ReceiptSpec{
				idempotency_key: key
				effect_id:       1
				attempt:         1
				status:          .succeeded
				result_payload:  empty_p
			}) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			p_res := r_bytes_from_text('resolved')
			defer {
				unsafe {
					p_res.free()
				}
			}
			l.reconcile(key, .succeeded, 1, 0, p_res)!
			v := l.get(key) or { return error('missing receipt') }
			bool_out = v.status == .succeeded
			text_out = r_text_from_bytes(v.result_payload)
		}
		'receipt_absent_and_evict_guard' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut l := state.new_receipt_ledger(state.ReceiptLedgerConfig{
				max_entries:       lim
				max_id_bytes:      64
				max_payload_bytes: 64
				capacity_policy:   .evict_oldest
			})!
			defer {
				l.destroy()
			}
			empty_p := []u8{}
			if _ := l.reconcile('missing', .succeeded, 1, 0, empty_p) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			_ = l.record(state.ReceiptSpec{
				idempotency_key: 'u-1'
				effect_id:       1
				attempt:         1
				status:          .uncertain
				result_payload:  empty_p
			})!
			if _ := l.reconcile('u-1', .uncertain, 1, 0, empty_p) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			_ = l.record(state.ReceiptSpec{
				idempotency_key: 'p-2'
				effect_id:       2
				attempt:         1
				status:          .pending
				result_payload:  empty_p
			})!
			if _ := l.record(state.ReceiptSpec{
				idempotency_key: 's-3'
				effect_id:       3
				attempt:         1
				status:          .succeeded
				result_payload:  empty_p
			}) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(l.len())
			bool_out = l.contains('u-1') && l.contains('p-2') && !l.contains('s-3')
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_state_receipts_contract() ! {
	cases := [
		'state-receipt-ledger-idempotent-and-conflict-rejected',
		'state-receipt-uncertain-requires-explicit-reconcile',
		'state-receipt-reconcile-absent-and-evict-protects-nonterminal',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'state-receipts'
		test:     'tools.drift.tests.state_receipts_drift_test#test_state_receipts_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_state_receipts_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
