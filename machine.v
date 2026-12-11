// Pure deterministic transition(), replay(), Snapshot[S], and bounded Machine[S, E].
module state

import base.errors

// ReducerFn[S, E] computes the next state S and stages declarative effects without I/O.
pub type ReducerFn[S, E] = fn (&S, &Event[E], mut EffectCollector, voidptr) !S

// InvariantFn[S] checks domain invariants on an initial, candidate, or restored state S.
pub type InvariantFn[S] = fn (&S, voidptr) !

// TransitionConfig configures stateless transition() validation and bounds.
pub struct TransitionConfig {
pub:
	schema_version             u32
	invariant_policy           InvariantPolicy
	max_effects_per_transition int
	max_id_bytes               int
	max_effect_payload_bytes   int
}

// validate verifies that all TransitionConfig fields are explicitly set and positive.
pub fn (c TransitionConfig) validate() ! {
	if c.schema_version == 0 || c.invariant_policy == .unset || c.max_effects_per_transition <= 0
		|| c.max_id_bytes <= 0 || c.max_effect_payload_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid transition config')
	}
}

// Transition[S] is the owned result of transition() or Machine.step().
// Single owner; call destroy() idempotently under -gc none.
pub struct Transition[S] {
pub:
	prev_revision Revision
	next_revision Revision
	applied       bool
	duplicate     bool
	state         S
mut:
	effects []Effect
}

// effect_count returns the number of owned declarative effects currently held in t.
pub fn (t &Transition[S]) effect_count() int {
	return t.effects.len
}

// effect_at returns a zero-allocation borrowed EffectView at index, or err_invalid_effect if out of bounds.
pub fn (t &Transition[S]) effect_at(index int) !EffectView {
	if index < 0 || index >= t.effects.len {
		return errors.new_literal(err_invalid_effect, .invalid_input, 'effect index out of bounds')
	}
	return t.effects[index].as_view()
}

// clone_effect_at returns an independent deep-cloned Effect at index owned by the caller.
pub fn (t &Transition[S]) clone_effect_at(index int) !Effect {
	if index < 0 || index >= t.effects.len {
		return errors.new_literal(err_invalid_effect, .invalid_input, 'effect index out of bounds')
	}
	return t.effects[index].clone()
}

// take_effects transfers ownership of all held Effects to the caller and empties t.
pub fn (mut t Transition[S]) take_effects() []Effect {
	out := t.effects
	t.effects = []Effect{}
	return out
}

// destroy frees all remaining owned Effects idempotently under -gc none.
pub fn (mut t Transition[S]) destroy() {
	for i in 0 .. t.effects.len {
		t.effects[i].destroy()
	}
	unsafe {
		if t.effects.cap > 0 {
			t.effects.free()
		}
	}
	t.effects = []Effect{}
}

// transition evaluates a single pure deterministic transition without mutating current.
pub fn transition[S, E](current S, rev Revision, event Event[E], cfg TransitionConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !Transition[S] {
	cfg.validate()!
	_ = current
	_ = rev
	_ = event
	_ = reducer
	_ = invariant
	_ = user_data
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// Snapshot[S] is an owned, versioned, revision-aligned state checkpoint carrying
// the ordered deduplication window (event_id, seq) captured from Machine.snapshot().
// Zero value Snapshot[S]{} has is_valid() == false and fails closed with err_snapshot_invalid.
// Requires transitively value-semantic S; single owner — call destroy() idempotently under -gc none.
pub struct Snapshot[S] {
	valid_flag     bool
	rev            Revision
	last_event_seq u64
	schema_ver     u32
	val            S
mut:
	dedup_ids  []string
	dedup_seqs []u64
}

// new_snapshot constructs a history-free seed Snapshot[S] with schema_version >= 1
// and consistent (rev, last_seq) alignment: either (0, 0) or (rev > 0 && last_seq >= rev).
pub fn new_snapshot[S](val S, rev Revision, last_seq u64, schema_version u32) !Snapshot[S] {
	if schema_version == 0 {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'snapshot schema_version must be >= 1')
	}
	if (rev.val == 0 && last_seq != 0) || (rev.val > 0 && last_seq < rev.val) {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'inconsistent snapshot revision and last_seq')
	}
	return Snapshot[S]{
		valid_flag:     true
		rev:            rev
		last_event_seq: last_seq
		schema_ver:     schema_version
		val:            val
	}
}

// is_valid reports whether s was constructed via new_snapshot, Machine.snapshot, or clone.
pub fn (s &Snapshot[S]) is_valid() bool {
	return s.valid_flag
}

// revision returns the state revision captured by s.
pub fn (s &Snapshot[S]) revision() Revision {
	return s.rev
}

// last_seq returns the last applied event sequence captured by s.
pub fn (s &Snapshot[S]) last_seq() u64 {
	return s.last_event_seq
}

// schema_version returns the schema version pinned by s.
pub fn (s &Snapshot[S]) schema_version() u32 {
	return s.schema_ver
}

// dedup_len returns the number of retained deduplication entries captured in s.
pub fn (s &Snapshot[S]) dedup_len() int {
	return s.dedup_ids.len
}

// value returns the state value S or fails with err_snapshot_invalid on zero-value Snapshot.
pub fn (s &Snapshot[S]) value() !S {
	if !s.valid_flag {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'uninitialized snapshot')
	}
	return s.val
}

// clone returns an independent deep-cloned Snapshot[S] owned by the caller.
pub fn (s &Snapshot[S]) clone() Snapshot[S] {
	if !s.valid_flag {
		return Snapshot[S]{}
	}
	return Snapshot[S]{
		valid_flag:     true
		rev:            s.rev
		last_event_seq: s.last_event_seq
		schema_ver:     s.schema_ver
		val:            s.val
		dedup_ids:      clone_string_list(s.dedup_ids)
		dedup_seqs:     clone_u64_slice(s.dedup_seqs)
	}
}

// destroy frees owned dedup strings and buffers idempotently under -gc none.
pub fn (mut s Snapshot[S]) destroy() {
	if !s.valid_flag {
		return
	}
	unsafe {
		if s.dedup_ids.cap > 0 {
			s.dedup_ids.free()
		}
		if s.dedup_seqs.cap > 0 {
			s.dedup_seqs.free()
		}
	}
	s.dedup_ids = []string{}
	s.dedup_seqs = []u64{}
	s.valid_flag = false
}

// ReplayResult[S] reports the deterministic fold outcome of replay() over the supplied events slice.
pub struct ReplayResult[S] {
pub:
	state           S
	revision        Revision
	last_seq        u64
	applied_events  u64
	ignored_events  u64
	emitted_effects u64
}

// MachineConfig configures a bounded deterministic state Machine[S, E].
// Zero value MachineConfig{} fails closed with err_invalid_config.
pub struct MachineConfig {
pub:
	schema_version             u32
	sequence_policy            SequencePolicy
	duplicate_policy           DuplicatePolicy
	dedup_capacity_policy      CapacityPolicy
	invariant_policy           InvariantPolicy
	max_dedup_ids              int
	max_effects_per_transition int
	max_id_bytes               int
	max_effect_payload_bytes   int
}

// validate verifies that all MachineConfig policies and ceilings are explicitly set.
pub fn (c MachineConfig) validate() ! {
	if c.schema_version == 0 || c.sequence_policy == .unset || c.duplicate_policy == .unset
		|| c.dedup_capacity_policy == .unset || c.invariant_policy == .unset
		|| c.max_dedup_ids <= 0 || c.max_effects_per_transition <= 0 || c.max_id_bytes <= 0
		|| c.max_effect_payload_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid machine config')
	}
}

// MachineStats exposes descriptive counters for a Machine[S, E].
// Strictly error-atomic: rejected calls mutate zero fields.
pub struct MachineStats {
pub:
	revision        u64
	last_seq        u64
	applied_events  u64
	ignored_events  u64
	emitted_effects u64
	dedup_entries   int
	dedup_evictions u64
}

// Machine[S, E] is a single-owner bounded deterministic state machine with pure
// reducer execution, explicit sequence/duplicate/invariant policies, and owned checkpoints.
// Requires transitively value-semantic S for non-aliasing snapshots and atomic rollback.
pub struct Machine[S, E] {
	cfg         MachineConfig
	reducer     ReducerFn[S, E] = unsafe { nil }
	invariant   InvariantFn[S]  = unsafe { nil }
	user_data   voidptr
	initialized bool
mut:
	cur_state       S
	cur_rev         Revision
	cur_last_seq    u64
	applied_count   u64
	ignored_count   u64
	effects_count   u64
	dedup_ids       []string
	dedup_seqs      []u64
	dedup_evictions u64
}

// new_machine constructs a validated Machine[S, E] and checks initial invariant if required.
pub fn new_machine[S, E](initial S, cfg MachineConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !Machine[S, E] {
	cfg.validate()!
	_ = initial
	_ = reducer
	_ = invariant
	_ = user_data
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// is_initialized reports whether m was constructed by new_machine and not destroyed.
pub fn (m &Machine[S, E]) is_initialized() bool {
	return m.initialized
}

// state returns the current state S or fails with err_uninitialized.
pub fn (m &Machine[S, E]) state() !S {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	return m.cur_state
}

// revision returns the current monotonic Revision.
pub fn (m &Machine[S, E]) revision() Revision {
	return m.cur_rev
}

// last_seq returns the last applied event sequence number (0 if none).
pub fn (m &Machine[S, E]) last_seq() u64 {
	return m.cur_last_seq
}

// schema_version returns the pinned schema version of m.
pub fn (m &Machine[S, E]) schema_version() u32 {
	return m.cfg.schema_version
}

// stats returns descriptive counters for m.
pub fn (m &Machine[S, E]) stats() MachineStats {
	return MachineStats{
		revision:        m.cur_rev.val
		last_seq:        m.cur_last_seq
		applied_events:  m.applied_count
		ignored_events:  m.ignored_count
		emitted_effects: m.effects_count
		dedup_entries:   m.dedup_ids.len
		dedup_evictions: m.dedup_evictions
	}
}

// has_seen_event reports whether event_id is currently present in the dedup ledger.
pub fn (m &Machine[S, E]) has_seen_event(event_id string) bool {
	if !m.initialized || event_id == '' {
		return false
	}
	return false
}

// step validates and applies event atomically, returning an owned Transition[S].
pub fn (mut m Machine[S, E]) step(event Event[E]) !Transition[S] {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	_ = event
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// prune_dedup_before removes retained dedup entries with seq < seq_floor and returns the count pruned.
pub fn (mut m Machine[S, E]) prune_dedup_before(seq_floor u64) !int {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	_ = seq_floor
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// snapshot captures an owned Snapshot[S] aligned to m's current state, revision, and ordered dedup window.
pub fn (m &Machine[S, E]) snapshot() !Snapshot[S] {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	mut snap := new_snapshot[S](m.cur_state, m.cur_rev, m.cur_last_seq, m.cfg.schema_version)!
	snap.dedup_ids = clone_string_list(m.dedup_ids)
	snap.dedup_seqs = clone_u64_slice(m.dedup_seqs)
	return snap
}

// restore atomically replaces m's state, revision, last_seq, and dedup window from snap.
pub fn (mut m Machine[S, E]) restore(snap &Snapshot[S]) ! {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	_ = snap
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// replay folds events atomically onto m, rolling back completely if any event fails.
pub fn (mut m Machine[S, E]) replay(events []Event[E]) !ReplayResult[S] {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	_ = events
	return errors.new_literal(70099, .unsupported, 'not implemented')
}

// destroy frees owned dedup strings and buffers idempotently under -gc none.
pub fn (mut m Machine[S, E]) destroy() {
	if !m.initialized {
		return
	}
	unsafe {
		if m.dedup_ids.cap > 0 {
			m.dedup_ids.free()
		}
		if m.dedup_seqs.cap > 0 {
			m.dedup_seqs.free()
		}
	}
	m.dedup_ids = []string{}
	m.dedup_seqs = []u64{}
	m.initialized = false
}

// replay performs a pure deterministic fold from base Snapshot[S] over events.
pub fn replay[S, E](base &Snapshot[S], events []Event[E], cfg MachineConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !ReplayResult[S] {
	cfg.validate()!
	_ = base
	_ = events
	_ = reducer
	_ = invariant
	_ = user_data
	return errors.new_literal(70099, .unsupported, 'not implemented')
}
