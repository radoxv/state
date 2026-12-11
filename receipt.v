// Bounded ReceiptLedger correlating declarative effect idempotency keys to
// observed outcomes with terminal idempotency, non-terminal eviction protection,
// and explicit reconciliation for .uncertain outcomes.
module state

import base.errors

// ReceiptStatus classifies the observed execution outcome of an effect.
// Zero value .unset fails closed.
pub enum ReceiptStatus {
	unset
	pending
	succeeded
	failed_retryable
	failed_permanent
	uncertain
}

// is_terminal reports whether s is an immutable terminal outcome.
pub fn (s ReceiptStatus) is_terminal() bool {
	return s == .succeeded || s == .failed_permanent
}

// RecordOutcome reports how ReceiptLedger.record handled a ReceiptSpec.
pub enum RecordOutcome {
	unset
	recorded
	idempotent_hit
}

// ReceiptSpec is the borrowed input passed to ReceiptLedger.record.
pub struct ReceiptSpec {
pub:
	idempotency_key string
	effect_id       u64
	attempt         u32
	status          ReceiptStatus
	error_code      int
	result_payload  []u8
}

// ReceiptView is a zero-allocation borrowed view of a stored Receipt.
pub struct ReceiptView {
pub:
	idempotency_key string
	effect_id       u64
	attempt         u32
	status          ReceiptStatus
	error_code      int
	result_payload  []u8
}

// ReceiptLedgerConfig configures bounds and eviction policy for ReceiptLedger.
pub struct ReceiptLedgerConfig {
pub:
	max_entries       int
	max_id_bytes      int
	max_payload_bytes int
	capacity_policy   CapacityPolicy
}

// validate verifies that all ReceiptLedgerConfig bounds and policies are explicitly set.
pub fn (c ReceiptLedgerConfig) validate() ! {
	if c.capacity_policy == .unset || c.max_entries <= 0 || c.max_id_bytes <= 0
		|| c.max_payload_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid receipt ledger config')
	}
}

struct ReceiptEntry {
mut:
	key        string
	effect_id  u64
	attempt    u32
	status     ReceiptStatus
	error_code int
	payload    []u8
}

// ReceiptLedger is a bounded, single-owner ledger correlating effect idempotency keys
// to observed outcomes with terminal idempotency and explicit uncertain reconciliation.
pub struct ReceiptLedger {
	cfg         ReceiptLedgerConfig
	initialized bool
mut:
	entries     []ReceiptEntry
	evict_count u64
}

// new_receipt_ledger constructs a bounded ReceiptLedger after validating cfg.
pub fn new_receipt_ledger(cfg ReceiptLedgerConfig) !ReceiptLedger {
	cfg.validate()!
	return ReceiptLedger{
		cfg:         cfg
		initialized: true
		entries:     []ReceiptEntry{cap: cfg.max_entries}
	}
}

// is_initialized reports whether l was constructed by new_receipt_ledger and not destroyed.
pub fn (l &ReceiptLedger) is_initialized() bool {
	return l.initialized
}

// len returns the current number of stored receipt entries.
pub fn (l &ReceiptLedger) len() int {
	return l.entries.len
}

// cap returns the maximum number of entries configured for l.
pub fn (l &ReceiptLedger) cap() int {
	return l.cfg.max_entries
}

// evictions returns the count of FIFO terminal evictions performed under .evict_oldest.
pub fn (l &ReceiptLedger) evictions() u64 {
	return l.evict_count
}

// get returns a borrowed ReceiptView for idempotency_key, or none if absent or uninitialized.
pub fn (l &ReceiptLedger) get(idempotency_key string) ?ReceiptView {
	if !l.initialized || idempotency_key == '' {
		return none
	}
	for i in 0 .. l.entries.len {
		if l.entries[i].key == idempotency_key {
			return ReceiptView{
				idempotency_key: l.entries[i].key
				effect_id:       l.entries[i].effect_id
				attempt:         l.entries[i].attempt
				status:          l.entries[i].status
				error_code:      l.entries[i].error_code
				result_payload:  l.entries[i].payload
			}
		}
	}
	return none
}

// contains reports whether idempotency_key is currently recorded in l.
pub fn (l &ReceiptLedger) contains(idempotency_key string) bool {
	if _ := l.get(idempotency_key) {
		return true
	}
	return false
}

fn bytes_equal(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// record inserts or advances a receipt entry while enforcing terminal idempotency,
// blocking blind overwrites of .uncertain receipts, and never evicting non-terminal entries.
pub fn (mut l ReceiptLedger) record(spec ReceiptSpec) !RecordOutcome {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized receipt ledger')
	}
	if spec.idempotency_key == '' || spec.idempotency_key.len > l.cfg.max_id_bytes
		|| spec.attempt == 0 || spec.status == .unset {
		return errors.new_literal(err_receipt_conflict, .conflict, 'invalid receipt spec')
	}
	if spec.result_payload.len > l.cfg.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'receipt payload exceeds max_payload_bytes')
	}
	mut idx := -1
	for i in 0 .. l.entries.len {
		if l.entries[i].key == spec.idempotency_key {
			idx = i
			break
		}
	}
	if idx >= 0 {
		if spec.effect_id != l.entries[idx].effect_id {
			return errors.new_literal(err_receipt_conflict, .conflict, 'receipt effect_id mismatch')
		}
		if l.entries[idx].status.is_terminal() {
			if spec.status == l.entries[idx].status && spec.attempt == l.entries[idx].attempt
				&& spec.error_code == l.entries[idx].error_code
				&& bytes_equal(spec.result_payload, l.entries[idx].payload) {
				return .idempotent_hit
			}
			return errors.new_literal(err_receipt_conflict, .conflict, 'conflicting overwrite of terminal receipt')
		}
		if l.entries[idx].status == .uncertain {
			return errors.new_literal(err_receipt_conflict, .conflict, 'uncertain receipt requires explicit reconcile')
		}
		if l.entries[idx].status == .pending {
			if spec.status == .pending || spec.attempt != l.entries[idx].attempt {
				return errors.new_literal(err_receipt_conflict, .conflict, 'invalid transition from pending receipt')
			}
			new_payload := clone_u8_slice(spec.result_payload)
			unsafe {
				if l.entries[idx].payload.cap > 0 {
					l.entries[idx].payload.free()
				}
			}
			l.entries[idx].payload = new_payload
			l.entries[idx].status = spec.status
			l.entries[idx].error_code = spec.error_code
			return .recorded
		}
		// Existing status is .failed_retryable.
		if l.entries[idx].attempt == max_u32 {
			return errors.new_literal(err_overflow, .invalid_input, 'receipt attempt overflow')
		}
		if spec.attempt != l.entries[idx].attempt + 1 {
			return errors.new_literal(err_receipt_conflict, .conflict, 'retry attempt must be previous + 1')
		}
		new_payload := clone_u8_slice(spec.result_payload)
		unsafe {
			if l.entries[idx].payload.cap > 0 {
				l.entries[idx].payload.free()
			}
		}
		l.entries[idx].payload = new_payload
		l.entries[idx].attempt = spec.attempt
		l.entries[idx].status = spec.status
		l.entries[idx].error_code = spec.error_code
		return .recorded
	}
	mut victim := -1
	if l.entries.len >= l.cfg.max_entries {
		if l.cfg.capacity_policy == .reject_when_full {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'receipt ledger full')
		}
		for i in 0 .. l.entries.len {
			if l.entries[i].status.is_terminal() {
				victim = i
				break
			}
		}
		if victim < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'no evictable terminal receipt')
		}
	}
	// Stage owned copies before freeing any evicted victim entry (safe if spec aliases victim's ReceiptView).
	new_key := clone_string_copy(spec.idempotency_key)
	new_payload := clone_u8_slice(spec.result_payload)
	if victim >= 0 {
		unsafe {
			if l.entries[victim].key.len > 0 {
				l.entries[victim].key.free()
			}
			if l.entries[victim].payload.cap > 0 {
				l.entries[victim].payload.free()
			}
		}
		for j := victim; j + 1 < l.entries.len; j++ {
			l.entries[j] = l.entries[j + 1]
		}
		l.entries.trim(l.entries.len - 1)
		l.evict_count++
	}
	l.entries << ReceiptEntry{
		key:        new_key
		effect_id:  spec.effect_id
		attempt:    spec.attempt
		status:     spec.status
		error_code: spec.error_code
		payload:    new_payload
	}
	return .recorded
}

// reconcile explicitly resolves an existing .uncertain receipt to .succeeded,
// .failed_permanent, or .failed_retryable.
pub fn (mut l ReceiptLedger) reconcile(idempotency_key string, resolved_status ReceiptStatus, attempt u32, error_code int, result_payload []u8) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized receipt ledger')
	}
	if idempotency_key == '' || idempotency_key.len > l.cfg.max_id_bytes {
		return errors.new_literal(err_receipt_conflict, .conflict, 'invalid receipt key')
	}
	if result_payload.len > l.cfg.max_payload_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'receipt payload exceeds max_payload_bytes')
	}
	mut idx := -1
	for i in 0 .. l.entries.len {
		if l.entries[i].key == idempotency_key {
			idx = i
			break
		}
	}
	if idx < 0 {
		return errors.new_literal(err_receipt_not_found, .not_found, 'receipt not found')
	}
	if l.entries[idx].status != .uncertain {
		return errors.new_literal(err_receipt_conflict, .conflict, 'reconcile requires uncertain receipt')
	}
	if resolved_status != .succeeded && resolved_status != .failed_permanent
		&& resolved_status != .failed_retryable {
		return errors.new_literal(err_receipt_conflict, .conflict, 'invalid reconcile target status')
	}
	if attempt < l.entries[idx].attempt {
		return errors.new_literal(err_receipt_conflict, .conflict, 'reconcile attempt cannot regress')
	}
	new_payload := clone_u8_slice(result_payload)
	unsafe {
		if l.entries[idx].payload.cap > 0 {
			l.entries[idx].payload.free()
		}
	}
	l.entries[idx].payload = new_payload
	l.entries[idx].status = resolved_status
	l.entries[idx].attempt = attempt
	l.entries[idx].error_code = error_code
}

// destroy frees all owned receipt strings and payloads idempotently under -gc none.
pub fn (mut l ReceiptLedger) destroy() {
	if !l.initialized {
		return
	}
	for i in 0 .. l.entries.len {
		unsafe {
			if l.entries[i].key.len > 0 {
				l.entries[i].key.free()
			}
			if l.entries[i].payload.cap > 0 {
				l.entries[i].payload.free()
			}
		}
	}
	unsafe {
		if l.entries.cap > 0 {
			l.entries.free()
		}
	}
	l = ReceiptLedger{}
}
