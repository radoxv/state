// Bounded ReceiptLedger correlating declarative effect idempotency keys to
// observed outcomes with terminal idempotency, non-terminal eviction protection,
// and explicit reconciliation for .uncertain outcomes.
module state

import base.errors
import memory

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

// validate verifies that all ReceiptLedgerConfig bounds and policies are explicitly set
// and representable by the backing entry and hash-index arrays without integer overflow.
pub fn (c ReceiptLedgerConfig) validate() ! {
	if c.capacity_policy == .unset || c.max_entries <= 0 || c.max_id_bytes <= 0
		|| c.max_payload_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid receipt ledger config')
	}
	if !memory.check_array_metadata_cap(c.max_entries, u64(sizeof(ReceiptEntry))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'receipt ledger max_entries exceeds representable array capacity')
	}
	_ = next_index_capacity(c.max_entries, 0) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'receipt ledger index capacity exceeds representable array size')
	}
}

const receipt_index_min_cap = 8
const fnv1a_offset_64 = u64(14695981039346656037)
const fnv1a_prime_64 = u64(1099511628211)
const splitmix64_mul1 = u64(0xbf58476d1ce4e5b9)
const splitmix64_mul2 = u64(0x94d049bb133111eb)

struct ReceiptEntry {
mut:
	key        string
	key_hash   u64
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
	buckets     []int
	evict_count u64
}

// receipt_key_hash computes a deterministic 64-bit hash (FNV-1a with SplitMix64 avalanche)
// over the raw UTF-8 bytes of key with zero allocations.
fn receipt_key_hash(key string) u64 {
	mut h := fnv1a_offset_64
	for i in 0 .. key.len {
		h ^= u64(key[i])
		h *= fnv1a_prime_64
	}
	h ^= h >> 30
	h *= splitmix64_mul1
	h ^= h >> 27
	h *= splitmix64_mul2
	h ^= h >> 31
	return h
}

// index_max_load computes floor(cap * 0.70) without intermediate multiplication overflow.
fn index_max_load(cap int) u64 {
	if cap <= 0 {
		return 0
	}
	c := u64(cap)
	return (c / 10) * 7 + ((c % 10) * 7) / 10
}

fn index_needs_grow(next_len int, cur_cap int) bool {
	if cur_cap <= 0 {
		return true
	}
	if next_len < 0 {
		return true
	}
	return u64(next_len) > index_max_load(cur_cap)
}

fn next_index_capacity(next_len int, cur_cap int) !int {
	if next_len < 0 {
		return errors.new_literal(err_overflow, .invalid_input, 'invalid receipt index length')
	}
	mut new_cap := if cur_cap < receipt_index_min_cap {
		receipt_index_min_cap
	} else {
		cur_cap
	}
	for index_needs_grow(next_len, new_cap) {
		if new_cap > max_int / 2 {
			return errors.new_literal(err_overflow, .invalid_input, 'receipt index capacity overflow')
		}
		cand := new_cap * 2
		if !memory.check_array_metadata_cap(cand, u64(sizeof(int))) {
			return errors.new_literal(err_overflow, .invalid_input, 'receipt index capacity exceeds representable array size')
		}
		new_cap = cand
	}
	if !memory.check_array_metadata_cap(new_cap, u64(sizeof(int))) {
		return errors.new_literal(err_overflow, .invalid_input, 'receipt index capacity exceeds representable array size')
	}
	return new_cap
}

fn insert_bucket_entry(mut buckets []int, h u64, entry_idx int) {
	mask := u64(buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. buckets.len {
		if buckets[slot] < 0 {
			buckets[slot] = entry_idx
			return
		}
		slot = int((u64(slot) + 1) & mask)
	}
}

fn (l &ReceiptLedger) find_index_with_hash(key string, h u64) int {
	if l.buckets.len == 0 {
		return -1
	}
	mask := u64(l.buckets.len - 1)
	mut slot := int(h & mask)
	for _ in 0 .. l.buckets.len {
		e_idx := l.buckets[slot]
		if e_idx < 0 {
			return -1
		}
		if l.entries[e_idx].key_hash == h && l.entries[e_idx].key == key {
			return e_idx
		}
		slot = int((u64(slot) + 1) & mask)
	}
	return -1
}

fn (l &ReceiptLedger) find_index(key string) int {
	if l.buckets.len == 0 {
		return -1
	}
	return l.find_index_with_hash(key, receipt_key_hash(key))
}

fn (mut l ReceiptLedger) ensure_index_capacity(next_len int) ! {
	if !index_needs_grow(next_len, l.buckets.len) {
		return
	}
	new_cap := next_index_capacity(next_len, l.buckets.len)!
	mut next_buckets := []int{len: new_cap, cap: new_cap, init: -1}
	for i in 0 .. l.entries.len {
		insert_bucket_entry(mut next_buckets, l.entries[i].key_hash, i)
	}
	unsafe {
		if l.buckets.cap > 0 {
			l.buckets.free()
		}
	}
	l.buckets = next_buckets
}

// index_remove_entry removes victim from l.buckets via tombstone-free backward-shift
// deletion while l.entries is still unshifted so every entry's key_hash remains valid.
fn (mut l ReceiptLedger) index_remove_entry(victim int) {
	if l.buckets.len == 0 {
		return
	}
	mask := u64(l.buckets.len - 1)
	mut slot := int(l.entries[victim].key_hash & mask)
	mut hole := -1
	for _ in 0 .. l.buckets.len {
		e_idx := l.buckets[slot]
		if e_idx < 0 {
			return
		}
		if e_idx == victim {
			hole = slot
			break
		}
		slot = int((u64(slot) + 1) & mask)
	}
	if hole < 0 {
		return
	}
	mut cur := int((u64(hole) + 1) & mask)
	for _ in 0 .. l.buckets.len {
		e_idx := l.buckets[cur]
		if e_idx < 0 {
			break
		}
		home := int(l.entries[e_idx].key_hash & mask)
		dist_hole := (u64(hole) - u64(home)) & mask
		dist_cur := (u64(cur) - u64(home)) & mask
		if dist_hole < dist_cur {
			l.buckets[hole] = e_idx
			hole = cur
		}
		cur = int((u64(cur) + 1) & mask)
	}
	l.buckets[hole] = -1
}

// new_receipt_ledger constructs a bounded ReceiptLedger after validating cfg.
pub fn new_receipt_ledger(cfg ReceiptLedgerConfig) !ReceiptLedger {
	cfg.validate()!
	return ReceiptLedger{
		cfg:         cfg
		initialized: true
		entries:     []ReceiptEntry{cap: cfg.max_entries}
		buckets:     []int{}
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
	if !l.initialized || idempotency_key == '' || idempotency_key.len > l.cfg.max_id_bytes {
		return none
	}
	idx := l.find_index(idempotency_key)
	if idx < 0 {
		return none
	}
	return ReceiptView{
		idempotency_key: l.entries[idx].key
		effect_id:       l.entries[idx].effect_id
		attempt:         l.entries[idx].attempt
		status:          l.entries[idx].status
		error_code:      l.entries[idx].error_code
		result_payload:  l.entries[idx].payload
	}
}

// contains reports whether idempotency_key is currently recorded in l.
pub fn (l &ReceiptLedger) contains(idempotency_key string) bool {
	if !l.initialized || idempotency_key == '' || idempotency_key.len > l.cfg.max_id_bytes {
		return false
	}
	return l.find_index(idempotency_key) >= 0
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
	key_hash := receipt_key_hash(spec.idempotency_key)
	idx := l.find_index_with_hash(spec.idempotency_key, key_hash)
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
	if victim < 0 {
		l.ensure_index_capacity(l.entries.len + 1)!
	}
	// Stage owned copies before freeing any evicted victim entry (safe if spec aliases victim's ReceiptView).
	new_key := clone_string_copy(spec.idempotency_key)
	new_payload := clone_u8_slice(spec.result_payload)
	if victim >= 0 {
		l.index_remove_entry(victim)
		old_len := l.entries.len
		unsafe {
			if l.entries[victim].key.len > 0 {
				l.entries[victim].key.free()
			}
			if l.entries[victim].payload.cap > 0 {
				l.entries[victim].payload.free()
			}
		}
		for j := victim; j + 1 < old_len; j++ {
			l.entries[j] = l.entries[j + 1]
		}
		l.entries.trim(old_len - 1)
		if victim < old_len - 1 {
			for b in 0 .. l.buckets.len {
				if l.buckets[b] > victim {
					l.buckets[b]--
				}
			}
		}
		if l.evict_count < max_u64 {
			l.evict_count++
		}
	}
	new_idx := l.entries.len
	l.entries << ReceiptEntry{
		key:        new_key
		key_hash:   key_hash
		effect_id:  spec.effect_id
		attempt:    spec.attempt
		status:     spec.status
		error_code: spec.error_code
		payload:    new_payload
	}
	insert_bucket_entry(mut l.buckets, key_hash, new_idx)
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
	idx := l.find_index(idempotency_key)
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

// destroy frees all owned receipt strings, payloads, and the hash index idempotently under -gc none.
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
		if l.buckets.cap > 0 {
			l.buckets.free()
		}
	}
	l = ReceiptLedger{}
}
