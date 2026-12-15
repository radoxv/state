module state

import base.errors

// assert_receipt_index_invariants verifies strict 1-to-1 structural parity between
// the canonical entries slice and the open-addressing hash index.
fn assert_receipt_index_invariants(l &ReceiptLedger, check_hashes bool) {
	if !l.initialized {
		assert l.entries.len == 0
		assert l.buckets.len == 0
		return
	}
	if l.entries.len == 0 {
		if l.buckets.len > 0 {
			assert l.buckets.len >= receipt_index_min_cap
			assert (l.buckets.len & (l.buckets.len - 1)) == 0
			for b in 0 .. l.buckets.len {
				assert l.buckets[b] == -1
			}
		}
		return
	}
	assert l.buckets.len >= receipt_index_min_cap
	assert (l.buckets.len & (l.buckets.len - 1)) == 0
	assert u64(l.entries.len) <= (u64(l.buckets.len) * 7) / 10

	mut seen := []bool{len: l.entries.len, cap: l.entries.len, init: false}
	defer {
		unsafe {
			seen.free()
		}
	}
	mut occupied := 0
	for b in 0 .. l.buckets.len {
		e_idx := l.buckets[b]
		if e_idx == -1 {
			continue
		}
		assert e_idx >= 0 && e_idx < l.entries.len
		assert !seen[e_idx]
		seen[e_idx] = true
		occupied++
	}
	assert occupied == l.entries.len

	for i in 0 .. l.entries.len {
		assert seen[i]
		if check_hashes {
			assert l.entries[i].key_hash == receipt_key_hash(l.entries[i].key)
		}
		assert l.find_index_with_hash(l.entries[i].key, l.entries[i].key_hash) == i
	}
}

fn fmt_col_key(salt int, n int) string {
	return 'col-${salt}-${n}'
}

fn fmt_grow_key(i int) string {
	return 'grow-${i}'
}

fn find_keys_for_slot(target_slot int, mask u64, count int, salt int) []string {
	mut out := []string{cap: count}
	mut n := 0
	for out.len < count {
		cand := fmt_col_key(salt, n)
		if int(receipt_key_hash(cand) & mask) == target_slot {
			out << cand
		} else {
			unsafe {
				cand.free()
			}
		}
		n++
	}
	return out
}

fn test_receipt_index_forced_bucket_and_wraparound_collisions() ! {
	// Target initial table cap = 8 (mask = 7): force keys to home slot 7 (wrap-around 7 -> 0 -> 1 -> 2),
	// home slot 0, and home slot 6 to exercise every backward-shift deletion wrap-around branch.
	mut s7 := find_keys_for_slot(7, u64(7), 5, 70)
	defer {
		unsafe {
			s7.free()
		}
	}
	mut s6 := find_keys_for_slot(6, u64(7), 3, 60)
	defer {
		unsafe {
			s6.free()
		}
	}
	mut s0 := find_keys_for_slot(0, u64(7), 3, 10)
	defer {
		unsafe {
			s0.free()
		}
	}

	mut l := new_receipt_ledger(ReceiptLedgerConfig{
		max_entries:       5
		max_id_bytes:      64
		max_payload_bytes: 32
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
		assert_receipt_index_invariants(&l, true)
		l.destroy()
	}
	assert_receipt_index_invariants(&l, true)

	mut p := []u8{len: 3, cap: 3}
	p[0] = 0x10
	p[1] = 0x20
	p[2] = 0x30
	defer {
		unsafe {
			p.free()
		}
	}
	empty_p := []u8{}

	// Fill 5 entries (stays at buckets.len == 8 since 5 <= (8*7)/10 = 5):
	// [0]=s6[0](pending), [1]=s7[0](succeeded), [2]=s6[1](uncertain), [3]=s7[1](succeeded), [4]=s0[0](failed_permanent)
	// Slot layout forms a contiguous wrap-around cluster across 6 -> 7 -> 0 -> 1 -> 2.
	assert l.record(ReceiptSpec{
		idempotency_key: s6[0]
		effect_id:       1
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	})! == .recorded
	assert l.buckets.len == 8
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s7[0]
		effect_id:       2
		attempt:         1
		status:          .succeeded
		result_payload:  p
	})! == .recorded
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s6[1]
		effect_id:       3
		attempt:         1
		status:          .uncertain
		result_payload:  empty_p
	})! == .recorded
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s7[1]
		effect_id:       4
		attempt:         1
		status:          .succeeded
		result_payload:  p
	})! == .recorded
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s0[0]
		effect_id:       5
		attempt:         1
		status:          .failed_permanent
		error_code:      422
		result_payload:  empty_p
	})! == .recorded
	assert l.buckets.len == 8
	assert_receipt_index_invariants(&l, true)

	// Evict first terminal (index 1: s7[0]) while aliasing victim's payload;
	// s6[0] (.pending) stays at index 0, indices 2..4 shift left by 1, wrap-around chain repairs.
	v_vic := l.get(s7[0]) or {
		assert false
		return
	}
	assert l.record(ReceiptSpec{
		idempotency_key: s7[2]
		effect_id:       6
		attempt:         1
		status:          .succeeded
		result_payload:  v_vic.result_payload
	})! == .recorded
	assert l.evictions() == 1
	assert !l.contains(s7[0])
	assert (l.get(s7[2]) or {
		assert false
		return
	}).result_payload == p
	assert_receipt_index_invariants(&l, true)

	// Transition s6[0] (.pending -> .succeeded) so index 0 becomes the oldest terminal,
	// then evict head of cluster (slot 6) while s7[1] (slot 7) and s6[1] (wrapped slot 0) sit behind it.
	assert l.record(ReceiptSpec{
		idempotency_key: s6[0]
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  p
	})! == .recorded
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s0[1]
		effect_id:       7
		attempt:         1
		status:          .failed_retryable
		error_code:      503
		result_payload:  empty_p
	})! == .recorded
	assert l.evictions() == 2
	assert !l.contains(s6[0])
	assert l.contains(s6[1])
	assert l.contains(s7[1])
	assert l.contains(s0[0])
	assert l.contains(s7[2])
	assert l.contains(s0[1])
	assert_receipt_index_invariants(&l, true)

	// Reconcile s6[1] (.uncertain -> .succeeded) and perform two more evictions through wrap-around.
	l.reconcile(s6[1], .succeeded, 2, 0, p)!
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s7[3]
		effect_id:       8
		attempt:         1
		status:          .pending
		result_payload:  empty_p
	})! == .recorded
	assert !l.contains(s6[1])
	assert_receipt_index_invariants(&l, true)

	assert l.record(ReceiptSpec{
		idempotency_key: s6[2]
		effect_id:       9
		attempt:         1
		status:          .uncertain
		result_payload:  empty_p
	})! == .recorded
	assert !l.contains(s7[1])
	assert_receipt_index_invariants(&l, true)

	// Re-insert previously evicted key s7[0] with a brand-new effect_id (evicts s0[0]).
	assert l.record(ReceiptSpec{
		idempotency_key: s7[0]
		effect_id:       999
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	})! == .recorded
	assert !l.contains(s0[0])
	assert (l.get(s7[0]) or {
		assert false
		return
	}).effect_id == 999
	assert_receipt_index_invariants(&l, true)

	// Verify multi-step rehash growth (8 -> 16 -> 32 -> 64 -> 128) preserves all invariants.
	mut lg := new_receipt_ledger(ReceiptLedgerConfig{
		max_entries:       80
		max_id_bytes:      64
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		lg.destroy()
		assert_receipt_index_invariants(&lg, true)
	}
	for i in 0 .. 110 {
		mut k := fmt_grow_key(i)
		st := if i % 7 == 0 { ReceiptStatus.pending } else { ReceiptStatus.succeeded }
		_ = lg.record(ReceiptSpec{
			idempotency_key: k
			effect_id:       u64(i + 1)
			attempt:         1
			status:          st
			result_payload:  empty_p
		})!
		unsafe {
			k.free()
		}
		assert_receipt_index_invariants(&lg, true)
	}
	assert lg.len() == 80
	assert lg.evictions() == 30
	assert lg.buckets.len == 128
}

fn test_receipt_index_forced_identical_64bit_hash_collision() ! {
	// Directly test exact key disambiguation and backward-shift deletion when multiple
	// distinct keys share the exact same 64-bit key_hash (wrapping across slot 7 -> 0 -> 1).
	mut l := new_receipt_ledger(ReceiptLedgerConfig{
		max_entries:       4
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
		assert_receipt_index_invariants(&l, false)
	}
	l.ensure_index_capacity(3)!
	assert l.buckets.len == 8

	// Forced 64-bit hash whose low 3 bits are 7 (slot 7 -> 0 -> 1 wrap-around).
	forced_h := u64(0xdeadbeefcafebabf)
	assert (forced_h & u64(7)) == 7

	l.entries << ReceiptEntry{
		key:       'alpha'.clone()
		key_hash:  forced_h
		effect_id: 1
		attempt:   1
		status:    .succeeded
		payload:   []u8{}
	}
	insert_bucket_entry(mut l.buckets, forced_h, 0)

	l.entries << ReceiptEntry{
		key:       'beta'.clone()
		key_hash:  forced_h
		effect_id: 2
		attempt:   1
		status:    .uncertain
		payload:   []u8{}
	}
	insert_bucket_entry(mut l.buckets, forced_h, 1)

	l.entries << ReceiptEntry{
		key:       'gamma'.clone()
		key_hash:  forced_h
		effect_id: 3
		attempt:   1
		status:    .pending
		payload:   []u8{}
	}
	insert_bucket_entry(mut l.buckets, forced_h, 2)

	assert_receipt_index_invariants(&l, false)
	assert l.buckets[7] == 0
	assert l.buckets[0] == 1
	assert l.buckets[1] == 2
	assert l.find_index_with_hash('alpha', forced_h) == 0
	assert l.find_index_with_hash('beta', forced_h) == 1
	assert l.find_index_with_hash('gamma', forced_h) == 2
	assert l.find_index_with_hash('delta', forced_h) == -1

	// Remove middle colliding entry (idx=1, 'beta' at slot 0): 'gamma' must shift back into slot 0.
	l.index_remove_entry(1)
	unsafe {
		l.entries[1].key.free()
	}
	l.entries[1] = l.entries[2]
	l.entries.trim(2)
	for b in 0 .. l.buckets.len {
		if l.buckets[b] > 1 {
			l.buckets[b]--
		}
	}
	assert_receipt_index_invariants(&l, false)
	assert l.buckets[7] == 0
	assert l.buckets[0] == 1
	assert l.buckets[1] == -1
	assert l.find_index_with_hash('alpha', forced_h) == 0
	assert l.find_index_with_hash('beta', forced_h) == -1
	assert l.find_index_with_hash('gamma', forced_h) == 1

	// Remove head colliding entry (idx=0, 'alpha' at slot 7): 'gamma' must shift back into slot 7.
	l.index_remove_entry(0)
	unsafe {
		l.entries[0].key.free()
	}
	l.entries[0] = l.entries[1]
	l.entries.trim(1)
	for b in 0 .. l.buckets.len {
		if l.buckets[b] > 0 {
			l.buckets[b]--
		}
	}
	assert_receipt_index_invariants(&l, false)
	assert l.buckets[7] == 0
	assert l.buckets[0] == -1
	assert l.find_index_with_hash('alpha', forced_h) == -1
	assert l.find_index_with_hash('gamma', forced_h) == 0

	// Verify failed record on uninitialized ledger leaves zero state untouched.
	mut uninit := ReceiptLedger{}
	empty_p := []u8{}
	if _ := uninit.record(ReceiptSpec{
		idempotency_key: 'x'
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	assert_receipt_index_invariants(&uninit, true)
}

fn make_bytes_string(raw []u8) string {
	return unsafe { tos(raw.data, raw.len).clone() }
}

fn test_receipt_index_representability_and_boundary_keys() ! {
	// Arithmetic representability checks without allocating giant buffers.
	assert index_max_load(-1) == 0
	assert index_max_load(0) == 0
	assert index_max_load(8) == 5
	assert index_max_load(16) == 11
	assert index_max_load(2048) == 1433
	expected_max_load := (u64(max_int) / 10) * 7 + ((u64(max_int) % 10) * 7) / 10
	assert index_max_load(max_int) == expected_max_load
	assert (next_index_capacity(5, 0)!) == 8
	assert (next_index_capacity(6, 8)!) == 16

	if _ := next_index_capacity(-1, 8) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := next_index_capacity(max_int, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	if _ := (ReceiptLedgerConfig{
		max_entries:       max_int
		max_id_bytes:      32
		max_payload_bytes: 16
		capacity_policy:   .reject_when_full
	}).validate()
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Capacity-6 growth threshold (len 5 -> buckets 8, len 6 -> buckets 16),
	// binary keys with embedded NUL and high-bit UTF-8 bytes, exact max_id_bytes,
	// oversized lookup key early rejection, self-aliasing record() update, and
	// borrowed victim key substring + payload during eviction.
	mut l := new_receipt_ledger(ReceiptLedgerConfig{
		max_entries:       6
		max_id_bytes:      16
		max_payload_bytes: 16
		capacity_policy:   .evict_oldest
	})!
	defer {
		l.destroy()
		assert_receipt_index_invariants(&l, true)
	}
	mut nul_raw := []u8{len: 5, cap: 5}
	nul_raw[0] = `a`
	nul_raw[1] = 0x00
	nul_raw[2] = `b`
	nul_raw[3] = 0x00
	nul_raw[4] = `c`
	defer {
		unsafe {
			nul_raw.free()
		}
	}
	nul_key := make_bytes_string(nul_raw)
	defer {
		unsafe {
			nul_key.free()
		}
	}

	mut hi_raw := []u8{len: 6, cap: 6}
	hi_raw[0] = 0xc3
	hi_raw[1] = 0xa9
	hi_raw[2] = 0xf0
	hi_raw[3] = 0x9f
	hi_raw[4] = 0x9a
	hi_raw[5] = 0x80
	defer {
		unsafe {
			hi_raw.free()
		}
	}
	hi_key := make_bytes_string(hi_raw)
	defer {
		unsafe {
			hi_key.free()
		}
	}

	exact_max_key := '0123456789abcdef' // exact max_id_bytes == 16
	oversized_key := '0123456789abcdefX' // 17 > max_id_bytes
	mut p := []u8{len: 4, cap: 4}
	p[0] = 0xca
	p[1] = 0xfe
	p[2] = 0xba
	p[3] = 0xbe
	defer {
		unsafe {
			p.free()
		}
	}
	empty_p := []u8{}

	// Insert 5 entries -> stays at initial 8 buckets.
	assert l.record(ReceiptSpec{
		idempotency_key: exact_max_key
		effect_id:       1
		attempt:         1
		status:          .succeeded
		result_payload:  p
	})! == .recorded
	assert l.record(ReceiptSpec{
		idempotency_key: nul_key
		effect_id:       2
		attempt:         1
		status:          .pending
		result_payload:  p
	})! == .recorded
	assert l.record(ReceiptSpec{
		idempotency_key: hi_key
		effect_id:       3
		attempt:         1
		status:          .succeeded
		result_payload:  p
	})! == .recorded
	assert l.record(ReceiptSpec{
		idempotency_key: 'k4'
		effect_id:       4
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	})! == .recorded
	assert l.record(ReceiptSpec{
		idempotency_key: 'k5'
		effect_id:       5
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	})! == .recorded
	assert l.len() == 5 && l.buckets.len == 8
	assert_receipt_index_invariants(&l, true)

	// Self-aliasing record() update (.pending -> .succeeded passing own borrowed payload).
	v_nul := l.get(nul_key) or {
		assert false
		return
	}
	assert l.record(ReceiptSpec{
		idempotency_key: nul_key
		effect_id:       2
		attempt:         1
		status:          .succeeded
		result_payload:  v_nul.result_payload
	})! == .recorded
	assert (l.get(nul_key) or {
		assert false
		return
	}).result_payload == p
	assert_receipt_index_invariants(&l, true)

	// 6th entry triggers first growth: buckets 8 -> 16.
	assert l.record(ReceiptSpec{
		idempotency_key: 'k6'
		effect_id:       6
		attempt:         1
		status:          .succeeded
		result_payload:  empty_p
	})! == .recorded
	assert l.len() == 6 && l.buckets.len == 16
	assert l.contains(nul_key) && l.contains(hi_key) && l.contains(exact_max_key)
	assert !l.contains(oversized_key)
	if _ := l.get(oversized_key) {
		assert false
	}
	assert_receipt_index_invariants(&l, true)

	// Evict exact_max_key (index 0) while passing a true zero-copy borrowed view
	// overlapping the victim's key buffer AND its borrowed payload (ASan verifies
	// stage-before-evict aliasing safety for both key and payload).
	v_vic := l.get(exact_max_key) or {
		assert false
		return
	}
	borrowed_sub := unsafe { tos(v_vic.idempotency_key.str, 12) }
	assert l.record(ReceiptSpec{
		idempotency_key: borrowed_sub
		effect_id:       77
		attempt:         1
		status:          .succeeded
		result_payload:  v_vic.result_payload
	})! == .recorded
	assert l.evictions() == 1
	assert !l.contains(exact_max_key)
	v_sub := l.get('0123456789ab') or {
		assert false
		return
	}
	assert v_sub.effect_id == 77 && v_sub.result_payload == p
	assert_receipt_index_invariants(&l, true)
}
