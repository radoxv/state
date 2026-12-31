module state

import base.errors
import memory

pub const err_already_purged = 70015
pub const err_quarantine_expired = 70016
pub const err_quarantine_not_found = 70017

// QuarantineState is the lifecycle of one logical deletion.
pub enum QuarantineState {
	unset
	quarantined
	restored
	physically_purged
}

// PurgePolicy controls whether logical_delete may use the configured default TTL.
// Both policies require an explicit purge call and an expired entry.
pub enum PurgePolicy {
	unset
	manual_gc_only
	strict_ttl_required
}

// QuarantineConfig bounds retained generations, target IDs, receipt keys, reasons, and TTLs.
pub struct QuarantineConfig {
pub:
	max_entries         int
	max_target_id_bytes int
	max_reason_bytes    int
	default_ttl_ns      i64
	max_ttl_ns          i64
	purge_policy        PurgePolicy
}

fn (c QuarantineConfig) receipt_config() ReceiptLedgerConfig {
	return ReceiptLedgerConfig{
		max_entries:       c.max_entries
		max_id_bytes:      c.max_target_id_bytes
		max_payload_bytes: 1
		capacity_policy:   .reject_when_full
	}
}

// validate rejects missing policies and non-positive, inconsistent, or unrepresentable limits.
pub fn (c QuarantineConfig) validate() ! {
	if (c.purge_policy != .manual_gc_only && c.purge_policy != .strict_ttl_required)
		|| c.max_entries <= 0 || c.max_target_id_bytes <= 0 || c.max_reason_bytes <= 0
		|| c.default_ttl_ns <= 0 || c.max_ttl_ns < c.default_ttl_ns
		|| !memory.check_array_metadata_cap(c.max_entries, u64(sizeof(QuarantineEntry))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid quarantine config')
	}
	c.receipt_config().validate()!
}

// QuarantineEntryView borrows its strings from the ledger until destroy.
pub struct QuarantineEntryView {
pub:
	target_id         string
	state             QuarantineState
	quarantined_at_ns i64
	expires_at_ns     i64
	idempotency_key   string
	receipt_status    ReceiptStatus
}

// PurgeReport counts attempted expired entries, their outcomes, and all still quarantined entries.
pub struct PurgeReport {
pub:
	scanned               int
	purged                int
	failed                int
	remaining_quarantined int
}

// PurgeCallbackFn performs caller-owned physical deletion. Return an error only if
// retry remains safe; the ledger cannot roll back external side effects.
// Return uniquely owned errors (prefer base.errors); purge_expired consumes them with errors.destroy_error.
pub type PurgeCallbackFn = fn (user_data voidptr, target_id string) !

struct QuarantineEntry {
	target_id         string
	key               string
	reason            string
	quarantined_at_ns i64
	expires_at_ns     i64
mut:
	state QuarantineState
}

// QuarantineLedger owns bounded, non-evicting entry and receipt history in memory.
// Do not copy it or access it concurrently. The caller owns persistence and synchronization.
pub struct QuarantineLedger {
	cfg QuarantineConfig
mut:
	entries           []QuarantineEntry
	logical           ReceiptLedger
	resolutions       ReceiptLedger
	quarantined       int
	in_purge          bool
	next_purge_cursor int
}

// new_quarantine_ledger constructs a bounded ledger with no disk I/O.
pub fn new_quarantine_ledger(cfg QuarantineConfig) !QuarantineLedger {
	cfg.validate()!
	mut logical := new_receipt_ledger(cfg.receipt_config())!
	resolutions := new_receipt_ledger(cfg.receipt_config()) or {
		logical.destroy()
		return err
	}
	return QuarantineLedger{
		cfg:         cfg
		entries:     []QuarantineEntry{cap: cfg.max_entries}
		logical:     logical
		resolutions: resolutions
	}
}

fn (l &QuarantineLedger) check_mutation(now_ns i64) ! {
	if !l.logical.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized quarantine ledger')
	}
	if l.in_purge {
		return errors.new_literal(err_transition_rejected, .conflict, 'cannot mutate quarantine during purge callback')
	}
	if now_ns < 0 {
		return errors.new_literal(err_invalid_event, .invalid_input, 'negative quarantine time')
	}
}

fn (l &QuarantineLedger) target_index(target_id string) int {
	for i := l.entries.len - 1; i >= 0; i-- {
		if l.entries[i].target_id == target_id {
			return i
		}
	}
	return -1
}

fn (e QuarantineEntry) view() QuarantineEntryView {
	return QuarantineEntryView{
		target_id:         e.target_id
		state:             e.state
		quarantined_at_ns: e.quarantined_at_ns
		expires_at_ns:     e.expires_at_ns
		idempotency_key:   e.key
		receipt_status:    .succeeded
	}
}

// get returns the latest generation for target_id, or none if it is absent.
pub fn (l &QuarantineLedger) get(target_id string) ?QuarantineEntryView {
	idx := l.target_index(target_id)
	if idx < 0 {
		return none
	}
	return l.entries[idx].view()
}

// receipt returns the borrowed receipt for a completed phase of a logical deletion.
// The one-byte result_payload is the QuarantineState value; effect_id correlates phases.
pub fn (l &QuarantineLedger) receipt(idempotency_key string, phase QuarantineState) ?ReceiptView {
	logical := l.logical.get(idempotency_key)?
	if phase == .quarantined {
		return logical
	}
	if phase != .unset && l.entries[int(logical.effect_id) - 1].state == phase {
		return l.resolutions.get(idempotency_key)
	}
	return none
}

fn record_quarantine_phase(mut ledger ReceiptLedger, key string, idx int, phase QuarantineState) ! {
	payload := [u8(phase)]
	defer {
		unsafe { payload.free() }
	}
	_ = ledger.record(ReceiptSpec{
		idempotency_key: key
		effect_id:       u64(idx) + 1
		attempt:         1
		status:          .succeeded
		result_payload:  payload
	})!
}

// logical_delete records quarantine and its receipt without invoking a purge callback.
// A retry with the same target, reason and effective TTL returns that generation without extending it.
pub fn (mut l QuarantineLedger) logical_delete(idempotency_key string, target_id string, reason string, now_ns i64, ttl_ns i64) !QuarantineEntryView {
	l.check_mutation(now_ns)!
	if idempotency_key == '' || idempotency_key.len > l.cfg.max_target_id_bytes || target_id == ''
		|| target_id.len > l.cfg.max_target_id_bytes || reason == ''
		|| reason.len > l.cfg.max_reason_bytes {
		return errors.new_literal(err_invalid_event, .invalid_input, 'invalid quarantine key, target or reason')
	}
	ttl := if ttl_ns == 0 && l.cfg.purge_policy == .manual_gc_only {
		l.cfg.default_ttl_ns
	} else {
		ttl_ns
	}
	if ttl <= 0 || ttl > l.cfg.max_ttl_ns {
		return errors.new_literal(err_invalid_event, .invalid_input, 'invalid quarantine TTL')
	}
	if r := l.logical.get(idempotency_key) {
		entry := l.entries[int(r.effect_id) - 1]
		if target_id != entry.target_id || reason != entry.reason
			|| ttl != entry.expires_at_ns - entry.quarantined_at_ns {
			return errors.new_literal(err_receipt_conflict, .conflict, 'conflicting quarantine retry')
		}
		return entry.view()
	}
	if now_ns > max_i64 - ttl {
		return errors.new_literal(err_overflow, .invalid_input, 'quarantine expiration overflow')
	}
	previous := l.target_index(target_id)
	if previous >= 0 {
		if l.entries[previous].state == .physically_purged {
			return errors.new_literal(err_already_purged, .conflict, 'target already physically purged')
		}
		if l.entries[previous].state == .quarantined {
			return errors.new_literal(err_receipt_conflict, .conflict, 'target already quarantined with a different key')
		}
	}
	idx := l.entries.len
	if idx >= l.cfg.max_entries {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'quarantine ledger full')
	}
	// Reserve one resolution slot per generation before accepting it, including index capacity.
	l.resolutions.ensure_index_capacity(idx + 1)!
	record_quarantine_phase(mut l.logical, idempotency_key, idx, .quarantined)!
	l.entries << QuarantineEntry{
		target_id:         clone_string_copy(target_id)
		key:               clone_string_copy(idempotency_key)
		reason:            clone_string_copy(reason)
		quarantined_at_ns: now_ns
		expires_at_ns:     now_ns + ttl
		state:             .quarantined
	}
	l.quarantined++
	return l.entries[idx].view()
}

fn (mut l QuarantineLedger) resolve(idx int, phase QuarantineState) ! {
	// The receipt key is unique, its slot is reserved, and only quarantined entries resolve.
	record_quarantine_phase(mut l.resolutions, l.entries[idx].key, idx, phase)!
	l.entries[idx].state = phase
	l.quarantined--
}

// restore reverses the latest quarantine strictly before expiry without invoking a callback.
pub fn (mut l QuarantineLedger) restore(target_id string, now_ns i64) !QuarantineEntryView {
	l.check_mutation(now_ns)!
	idx := l.target_index(target_id)
	if idx < 0 {
		return errors.new_literal(err_quarantine_not_found, .not_found, 'quarantine target not found')
	}
	e := l.entries[idx]
	if e.state == .physically_purged {
		return errors.new_literal(err_already_purged, .conflict, 'target already physically purged')
	}
	if e.state != .quarantined || now_ns < e.quarantined_at_ns {
		return errors.new_literal(err_transition_rejected, .conflict, 'target cannot be restored')
	}
	if now_ns >= e.expires_at_ns {
		return errors.new_literal(err_quarantine_expired, .conflict, 'quarantine has expired')
	}
	l.resolve(idx, .restored)!
	return l.entries[idx].view()
}

// purge_expired attempts at most max_batch expired entries in insertion order
// until a callback fails, then rotates the starting position across batches.
// A failed callback consumes a batch slot and leaves that entry and its receipts unchanged.
// The ledger consumes the uniquely owned callback error with errors.destroy_error,
// then continues with later expired entries if the batch still has room.
pub fn (mut l QuarantineLedger) purge_expired(now_ns i64, max_batch int, purge_cb PurgeCallbackFn, user_data voidptr) !PurgeReport {
	l.check_mutation(now_ns)!
	if max_batch <= 0 || unsafe { purge_cb == nil } {
		return errors.new_literal(err_invalid_event, .invalid_input, 'invalid purge batch or callback')
	}
	l.in_purge = true
	defer {
		l.in_purge = false
	}
	mut scanned := 0
	mut purged := 0
	mut failed := 0
	mut next := l.next_purge_cursor
	for _ in 0 .. l.entries.len {
		if scanned == max_batch {
			break
		}
		i := next
		next++
		if next == l.entries.len {
			next = 0
		}
		if l.entries[i].state != .quarantined || now_ns < l.entries[i].expires_at_ns {
			continue
		}
		scanned++
		purge_cb(user_data, l.entries[i].target_id) or {
			errors.destroy_error(err)
			failed++
			continue
		}
		l.resolve(i, .physically_purged)!
		purged++
	}
	if failed > 0 || l.next_purge_cursor != 0 {
		l.next_purge_cursor = next
	}
	return PurgeReport{
		scanned:               scanned
		purged:                purged
		failed:                failed
		remaining_quarantined: l.quarantined
	}
}

// destroy releases all owned strings and receipts. Repeated calls are safe.
// A callback cannot destroy the ledger while its purge call is active.
pub fn (mut l QuarantineLedger) destroy() {
	if l.in_purge || !l.logical.is_initialized() {
		return
	}
	unsafe {
		for i in 0 .. l.entries.len {
			l.entries[i].target_id.free()
			l.entries[i].key.free()
			l.entries[i].reason.free()
		}
		l.entries.free()
	}
	l.resolutions.destroy()
	l.logical.destroy()
	l = QuarantineLedger{}
}
