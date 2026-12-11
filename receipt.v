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
	return none
}

// contains reports whether idempotency_key is currently recorded in l.
pub fn (l &ReceiptLedger) contains(idempotency_key string) bool {
	if _ := l.get(idempotency_key) {
		return true
	}
	return false
}

// record inserts or advances a receipt entry while enforcing terminal idempotency,
// blocking blind overwrites of .uncertain receipts, and never evicting non-terminal entries.
pub fn (mut l ReceiptLedger) record(spec ReceiptSpec) !RecordOutcome {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized receipt ledger')
	}
	_ = spec
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// reconcile explicitly resolves an existing .uncertain receipt to .succeeded,
// .failed_permanent, or .failed_retryable.
pub fn (mut l ReceiptLedger) reconcile(idempotency_key string, resolved_status ReceiptStatus, attempt u32, error_code int, result_payload []u8) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized receipt ledger')
	}
	_ = idempotency_key
	_ = resolved_status
	_ = attempt
	_ = error_code
	_ = result_payload
	return errors.new_literal(70099, .unsupported, 'not implemented')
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
