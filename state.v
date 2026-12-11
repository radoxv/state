// Module state provides pure deterministic state transitions, bounded FSM
// execution, declarative effects, versioned snapshots, deterministic fold
// replay, and an idempotent receipt ledger with explicit reconciliation for
// uncertain outcomes.
// Layer 0: strictly pure (base.errors + memory ONLY; zero I/O, zero storage, zero tasks).
module state

import base.errors
import memory

// version matches v.mod.
pub const version = '0.1.0'

// Local stable error codes for module state (70000..70099).
pub const err_invalid_config = 70001
pub const err_uninitialized = 70002
pub const err_invalid_event = 70003
pub const err_schema_mismatch = 70004
pub const err_sequence_gap = 70005
pub const err_duplicate_event = 70006
pub const err_invalid_effect = 70007
pub const err_limit_exceeded = 70008
pub const err_invariant_violated = 70009
pub const err_transition_rejected = 70010
pub const err_overflow = 70011
pub const err_receipt_conflict = 70012
pub const err_receipt_not_found = 70013
pub const err_snapshot_invalid = 70014

// SequencePolicy governs event sequence number progression during step() and replay().
// Zero value .unset fails closed with err_invalid_config.
pub enum SequencePolicy {
	unset
	strict_contiguous
	strict_monotonic
}

// DuplicatePolicy governs handling of an already-seen event_id.
// Zero value .unset fails closed with err_invalid_config.
pub enum DuplicatePolicy {
	unset
	reject
	ignore_idempotent
}

// CapacityPolicy governs bounded dedup and receipt tables when at capacity.
// Zero value .unset fails closed with err_invalid_config.
pub enum CapacityPolicy {
	unset
	reject_when_full
	evict_oldest
}

// InvariantPolicy controls whether an InvariantFn is mandatory.
// Zero value .unset fails closed with err_invalid_config.
pub enum InvariantPolicy {
	unset
	required
	none
}

// EffectKind classifies a declarative intent emitted by a pure reducer.
// Zero value .unset fails closed with err_invalid_effect.
pub enum EffectKind {
	unset
	command
	emit_event
	schedule_timer
	compensate
	custom
}

// Revision is a local monotonic state revision counter (distinct from MVCC timestamps).
pub struct Revision {
	val u64
}

// new_revision constructs a Revision from v.
pub fn new_revision(v u64) Revision {
	return Revision{
		val: v
	}
}

// value returns the numeric revision value.
pub fn (r Revision) value() u64 {
	return r.val
}

// is_zero reports whether r is the initial revision 0.
pub fn (r Revision) is_zero() bool {
	return r.val == 0
}

// next returns r + 1 or fails with err_overflow on u64 wraparound.
pub fn (r Revision) next() !Revision {
	n := memory.checked_add_u64(r.val, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'revision overflow')
	}
	return Revision{
		val: n
	}
}

// EventMeta identifies an ordered, versioned domain event.
pub struct EventMeta {
pub:
	seq            u64
	schema_version u32
	event_id       string
}

// validate verifies non-zero seq, non-zero schema_version, and bounded non-empty event_id.
pub fn (m EventMeta) validate(max_id_bytes int) ! {
	if max_id_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_id_bytes must be positive')
	}
	if m.seq == 0 || m.schema_version == 0 || m.event_id == '' || m.event_id.len > max_id_bytes {
		return errors.new_literal(err_invalid_event, .invalid_input, 'invalid event metadata')
	}
}

// Event[E] pairs EventMeta with a typed domain event payload.
pub struct Event[E] {
pub:
	meta    EventMeta
	payload E
}

// EffectSpec is the borrowed input passed to EffectCollector.emit inside a pure reducer.
pub struct EffectSpec {
pub:
	kind            EffectKind
	target          string
	idempotency_key string
	payload         []u8
	delay_ns        u64
}

// EffectView is a zero-allocation borrowed read-only view of an Effect.
pub struct EffectView {
pub:
	effect_id       u64
	origin_revision u64
	kind            EffectKind
	target          string
	idempotency_key string
	payload         []u8
	delay_ns        u64
}

// Effect is an owned declarative intent emitted by a pure reducer (0 I/O).
// Single owner; call destroy() idempotently under -gc none.
pub struct Effect {
	id         u64
	origin_rev u64
	kind_val   EffectKind
	delay      u64
	valid      bool
mut:
	target_str string
	idem_key   string
	data       []u8
}

// is_valid reports whether e was constructed by EffectCollector or clone().
pub fn (e &Effect) is_valid() bool {
	return e.valid
}

// effect_id returns the deterministic per-transition effect sequence ID.
pub fn (e &Effect) effect_id() u64 {
	return e.id
}

// origin_revision returns the target revision that produced e.
pub fn (e &Effect) origin_revision() u64 {
	return e.origin_rev
}

// kind returns the declarative EffectKind.
pub fn (e &Effect) kind() EffectKind {
	return e.kind_val
}

// delay_ns returns the optional monotonic delay in nanoseconds.
pub fn (e &Effect) delay_ns() u64 {
	return e.delay
}

// target returns a borrowed view of the target action/channel name.
pub fn (e &Effect) target() string {
	return e.target_str
}

// idempotency_key returns a borrowed view of the correlation/idempotency key.
pub fn (e &Effect) idempotency_key() string {
	return e.idem_key
}

// payload_view returns a borrowed read-only view of the opaque intent bytes.
pub fn (e &Effect) payload_view() []u8 {
	return e.data
}

// as_view returns a zero-allocation EffectView borrowing from e.
pub fn (e &Effect) as_view() EffectView {
	return EffectView{
		effect_id:       e.id
		origin_revision: e.origin_rev
		kind:            e.kind_val
		target:          e.target_str
		idempotency_key: e.idem_key
		payload:         e.data
		delay_ns:        e.delay
	}
}

// clone creates an independent deep-cloned Effect owned by the caller.
pub fn (e &Effect) clone() Effect {
	if !e.valid {
		return Effect{}
	}
	return Effect{
		id:         e.id
		origin_rev: e.origin_rev
		kind_val:   e.kind_val
		delay:      e.delay
		valid:      true
		target_str: e.target_str.clone()
		idem_key:   e.idem_key.clone()
		data:       clone_u8_slice(e.data)
	}
}

// destroy frees owned heap memory idempotently under -gc none.
pub fn (mut e Effect) destroy() {
	unsafe {
		if e.target_str.len > 0 {
			e.target_str.free()
		}
		if e.idem_key.len > 0 {
			e.idem_key.free()
		}
		if e.data.cap > 0 {
			e.data.free()
		}
	}
	e = Effect{}
}

// EffectCollector stages declarative Effects during a pure reducer call.
pub struct EffectCollector {
	max_effects       int
	max_id_bytes      int
	max_payload_bytes int
	origin_rev        u64
	initialized       bool
mut:
	next_effect_id u64
	items          []Effect
}

// emit validates and stages a declarative EffectSpec, returning its deterministic effect_id.
pub fn (mut c EffectCollector) emit(spec EffectSpec) !u64 {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized effect collector')
	}
	if spec.kind == .unset || spec.target == '' || spec.target.len > c.max_id_bytes
		|| spec.idempotency_key == '' || spec.idempotency_key.len > c.max_id_bytes
		|| (spec.delay_ns != 0 && spec.kind != .schedule_timer) {
		return errors.new_literal(err_invalid_effect, .invalid_input, 'invalid effect spec')
	}
	for i in 0 .. c.items.len {
		if c.items[i].idem_key == spec.idempotency_key {
			return errors.new_literal(err_invalid_effect, .invalid_input, 'duplicate effect idempotency_key')
		}
	}
	if spec.payload.len > c.max_payload_bytes || c.items.len >= c.max_effects {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'effect limit exceeded')
	}
	next_id := memory.checked_add_u64(c.next_effect_id, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'effect id overflow')
	}
	c.next_effect_id = next_id
	c.items << Effect{
		id:         next_id
		origin_rev: c.origin_rev
		kind_val:   spec.kind
		delay:      spec.delay_ns
		valid:      true
		target_str: clone_string_copy(spec.target)
		idem_key:   clone_string_copy(spec.idempotency_key)
		data:       clone_u8_slice(spec.payload)
	}
	return next_id
}

fn (mut c EffectCollector) destroy() {
	for i in 0 .. c.items.len {
		c.items[i].destroy()
	}
	unsafe {
		if c.items.cap > 0 {
			c.items.free()
		}
	}
	c = EffectCollector{}
}

// len returns the number of currently staged effects.
pub fn (c &EffectCollector) len() int {
	return c.items.len
}

// max_effects returns the configured per-transition effect ceiling.
pub fn (c &EffectCollector) max_effects() int {
	return c.max_effects
}

fn clone_string_copy(s string) string {
	return s.clone()
}

fn clone_string_list(src []string) []string {
	if src.len == 0 {
		return []string{}
	}
	mut out := []string{cap: src.len}
	for i in 0 .. src.len {
		out << clone_string_copy(src[i])
	}
	return out
}

fn clone_u64_slice(src []u64) []u64 {
	if src.len == 0 {
		return []u64{}
	}
	mut out := []u64{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn clone_u8_slice(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}
