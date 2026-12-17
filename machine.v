// Pure deterministic transition(), replay(), Snapshot[S], and bounded Machine[S, E].
module state

import base.errors
import memory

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
	if !memory.check_array_metadata_cap(c.max_effects_per_transition, u64(sizeof(Effect))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_effects_per_transition exceeds representable array capacity')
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

struct TransitionFns[S, E] {
	reducer   ReducerFn[S, E] = unsafe { nil }
	invariant InvariantFn[S]  = unsafe { nil }
}

struct EventBox[E] {
	ev Event[E]
}

struct StateBox[S] {
	st S
}

// transition evaluates a single pure deterministic transition without mutating current.
pub fn transition[S, E](current S, rev Revision, event Event[E], cfg TransitionConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !Transition[S] {
	cfg.validate()!
	if reducer == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'reducer must not be nil')
	}
	if cfg.invariant_policy == .required && invariant == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invariant must not be nil when required')
	}
	event.meta.validate(cfg.max_id_bytes)!
	if event.meta.schema_version != cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'event schema_version mismatch')
	}
	next_rev := rev.next()!
	cur_box := &StateBox[S]{
		st: current
	}
	defer {
		unsafe {
			free(cur_box)
		}
	}
	ev_box := &EventBox[E]{
		ev: event
	}
	defer {
		unsafe {
			free(ev_box)
		}
	}
	fns := TransitionFns[S, E]{
		reducer:   reducer
		invariant: invariant
	}
	mut col := EffectCollector{
		max_effects:       cfg.max_effects_per_transition
		max_id_bytes:      cfg.max_id_bytes
		max_payload_bytes: cfg.max_effect_payload_bytes
		origin_rev:        next_rev.val
		initialized:       true
		items:             []Effect{cap: cfg.max_effects_per_transition}
	}
	next_state := fns.reducer(&cur_box.st, &ev_box.ev, mut col, user_data) or {
		col.destroy()
		return err
	}
	if cfg.invariant_policy == .required {
		fns.invariant(&next_state, user_data) or {
			errors.destroy_error(err)
			col.destroy()
			return errors.new_literal(err_invariant_violated, .conflict, 'invariant violated')
		}
	}
	return Transition[S]{
		prev_revision: rev
		next_revision: next_rev
		applied:       true
		duplicate:     false
		state:         next_state
		effects:       col.items
	}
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
	for i in 0 .. s.dedup_ids.len {
		unsafe {
			if s.dedup_ids[i].len > 0 {
				s.dedup_ids[i].free()
			}
		}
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
	if !memory.check_array_metadata_cap(c.max_dedup_ids, u64(sizeof(string)))
		|| !memory.check_array_metadata_cap(c.max_dedup_ids, u64(sizeof(u64)))
		|| !memory.check_array_metadata_cap(c.max_effects_per_transition, u64(sizeof(Effect))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'machine config ceiling exceeds representable array capacity')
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
	in_callback     bool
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
	if reducer == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'reducer must not be nil')
	}
	if cfg.invariant_policy == .required && invariant == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invariant must not be nil when required')
	}
	mut m := Machine[S, E]{
		cfg:         cfg
		reducer:     reducer
		invariant:   invariant
		user_data:   user_data
		initialized: true
		cur_state:   initial
		cur_rev:     new_revision(0)
		dedup_ids:   []string{cap: cfg.max_dedup_ids}
		dedup_seqs:  []u64{cap: cfg.max_dedup_ids}
	}
	if cfg.invariant_policy == .required {
		m.invariant(&m.cur_state, user_data) or {
			errors.destroy_error(err)
			m.destroy()
			return errors.new_literal(err_invariant_violated, .conflict, 'initial state invariant violated')
		}
	}
	return m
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
	for i in 0 .. m.dedup_ids.len {
		if m.dedup_ids[i] == event_id {
			return true
		}
	}
	return false
}

// step validates and applies event atomically, returning an owned Transition[S].
pub fn (mut m Machine[S, E]) step(event Event[E]) !Transition[S] {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	if m.in_callback {
		return errors.new_literal(err_transition_rejected, .conflict, 're-entrant machine call')
	}
	event.meta.validate(m.cfg.max_id_bytes)!
	if event.meta.schema_version != m.cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'event schema_version mismatch')
	}
	mut dup_idx := -1
	for i in 0 .. m.dedup_ids.len {
		if m.dedup_ids[i] == event.meta.event_id {
			dup_idx = i
			break
		}
	}
	if dup_idx >= 0 {
		if m.dedup_seqs[dup_idx] != event.meta.seq {
			return errors.new_literal(err_duplicate_event, .conflict, 'duplicate event_id with different seq')
		}
		if m.cfg.duplicate_policy == .reject {
			return errors.new_literal(err_duplicate_event, .conflict, 'duplicate event rejected')
		}
		if m.ignored_count < max_u64 {
			m.ignored_count++
		}
		return Transition[S]{
			prev_revision: m.cur_rev
			next_revision: m.cur_rev
			applied:       false
			duplicate:     true
			state:         m.cur_state
			effects:       []Effect{}
		}
	}
	next_rev := m.cur_rev.next()!
	if m.cfg.sequence_policy == .strict_contiguous {
		if m.cur_last_seq == max_u64 || event.meta.seq != m.cur_last_seq + 1 {
			return errors.new_literal(err_sequence_gap, .conflict, 'event sequence gap')
		}
	} else {
		if event.meta.seq <= m.cur_last_seq {
			return errors.new_literal(err_sequence_gap, .conflict, 'event sequence not monotonic')
		}
	}
	if m.dedup_ids.len >= m.cfg.max_dedup_ids && m.cfg.dedup_capacity_policy == .reject_when_full {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dedup table full')
	}
	mut col := EffectCollector{
		max_effects:       m.cfg.max_effects_per_transition
		max_id_bytes:      m.cfg.max_id_bytes
		max_payload_bytes: m.cfg.max_effect_payload_bytes
		origin_rev:        next_rev.val
		initialized:       true
		items:             []Effect{cap: m.cfg.max_effects_per_transition}
	}
	ev_box := &EventBox[E]{
		ev: event
	}
	defer {
		unsafe {
			free(ev_box)
		}
	}
	m.in_callback = true
	defer {
		m.in_callback = false
	}
	next_state := m.reducer(&m.cur_state, &ev_box.ev, mut col, m.user_data) or {
		col.destroy()
		return err
	}
	if m.cfg.invariant_policy == .required {
		m.invariant(&next_state, m.user_data) or {
			errors.destroy_error(err)
			col.destroy()
			return errors.new_literal(err_invariant_violated, .conflict, 'invariant violated')
		}
	}
	if m.dedup_ids.len >= m.cfg.max_dedup_ids {
		unsafe {
			if m.dedup_ids[0].len > 0 {
				m.dedup_ids[0].free()
			}
		}
		for i := 0; i + 1 < m.dedup_ids.len; i++ {
			m.dedup_ids[i] = m.dedup_ids[i + 1]
			m.dedup_seqs[i] = m.dedup_seqs[i + 1]
		}
		m.dedup_ids[m.dedup_ids.len - 1] = clone_string_copy(event.meta.event_id)
		m.dedup_seqs[m.dedup_seqs.len - 1] = event.meta.seq
		if m.dedup_evictions < max_u64 {
			m.dedup_evictions++
		}
	} else {
		m.dedup_ids << clone_string_copy(event.meta.event_id)
		m.dedup_seqs << event.meta.seq
	}
	prev_rev := m.cur_rev
	m.cur_state = next_state
	m.cur_rev = next_rev
	m.cur_last_seq = event.meta.seq
	if m.applied_count < max_u64 {
		m.applied_count++
	}
	m.effects_count = memory.checked_add_u64(m.effects_count, u64(col.items.len)) or {
		errors.destroy_error(err)
		max_u64
	}
	return Transition[S]{
		prev_revision: prev_rev
		next_revision: next_rev
		applied:       true
		duplicate:     false
		state:         next_state
		effects:       col.items
	}
}

// prune_dedup_before removes retained dedup entries with seq < seq_floor and returns the count pruned.
pub fn (mut m Machine[S, E]) prune_dedup_before(seq_floor u64) !int {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	if m.in_callback {
		return errors.new_literal(err_transition_rejected, .conflict, 're-entrant machine call')
	}
	mut write_idx := 0
	mut removed := 0
	for i in 0 .. m.dedup_ids.len {
		if m.dedup_seqs[i] < seq_floor {
			unsafe {
				if m.dedup_ids[i].len > 0 {
					m.dedup_ids[i].free()
				}
			}
			removed++
		} else {
			if write_idx != i {
				m.dedup_ids[write_idx] = m.dedup_ids[i]
				m.dedup_seqs[write_idx] = m.dedup_seqs[i]
			}
			write_idx++
		}
	}
	if removed > 0 {
		m.dedup_ids.trim(write_idx)
		m.dedup_seqs.trim(write_idx)
	}
	return removed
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
	if m.in_callback {
		return errors.new_literal(err_transition_rejected, .conflict, 're-entrant machine call')
	}
	if !snap.is_valid() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid snapshot')
	}
	if snap.schema_version() != m.cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'snapshot schema_version mismatch')
	}
	if snap.dedup_ids.len != snap.dedup_seqs.len {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'snapshot dedup_ids and dedup_seqs length mismatch')
	}
	if snap.dedup_len() > m.cfg.max_dedup_ids {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot dedup window exceeds max_dedup_ids')
	}
	for i in 0 .. snap.dedup_ids.len {
		if snap.dedup_ids[i] == '' {
			return errors.new_literal(err_snapshot_invalid, .invalid_input, 'snapshot dedup_id must not be empty')
		}
		if snap.dedup_ids[i].len > m.cfg.max_id_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot dedup_id exceeds max_id_bytes')
		}
	}
	if m.cfg.invariant_policy == .required {
		m.in_callback = true
		m.invariant(&snap.val, m.user_data) or {
			m.in_callback = false
			errors.destroy_error(err)
			return errors.new_literal(err_invariant_violated, .conflict, 'snapshot state invariant violated')
		}
		m.in_callback = false
	}
	mut new_ids := []string{cap: m.cfg.max_dedup_ids}
	mut new_seqs := []u64{cap: m.cfg.max_dedup_ids}
	for i in 0 .. snap.dedup_ids.len {
		new_ids << clone_string_copy(snap.dedup_ids[i])
		new_seqs << snap.dedup_seqs[i]
	}
	for i in 0 .. m.dedup_ids.len {
		unsafe {
			if m.dedup_ids[i].len > 0 {
				m.dedup_ids[i].free()
			}
		}
	}
	unsafe {
		if m.dedup_ids.cap > 0 {
			m.dedup_ids.free()
		}
		if m.dedup_seqs.cap > 0 {
			m.dedup_seqs.free()
		}
	}
	m.dedup_ids = new_ids
	m.dedup_seqs = new_seqs
	m.cur_state = snap.val
	m.cur_rev = snap.rev
	m.cur_last_seq = snap.last_event_seq
}

// replay folds events atomically onto m, rolling back completely if any event fails.
pub fn (mut m Machine[S, E]) replay(events []Event[E]) !ReplayResult[S] {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized machine')
	}
	if m.in_callback {
		return errors.new_literal(err_transition_rejected, .conflict, 're-entrant machine call')
	}
	mut snap := m.snapshot()!
	defer {
		snap.destroy()
	}
	m.in_callback = true
	defer {
		m.in_callback = false
	}
	mut scratch := new_machine[S, E](m.cur_state, m.cfg, m.reducer, m.invariant, m.user_data)!
	defer {
		scratch.destroy()
	}
	scratch.restore(&snap)!
	mut applied := u64(0)
	mut ignored := u64(0)
	mut emitted := u64(0)
	for i in 0 .. events.len {
		mut tr := scratch.step(events[i])!
		if tr.applied {
			applied++
			emitted += u64(tr.effect_count())
		} else if tr.duplicate {
			ignored++
		}
		tr.destroy()
	}
	mut final_snap := scratch.snapshot()!
	defer {
		final_snap.destroy()
	}
	m.in_callback = false
	m.restore(&final_snap)!
	m.applied_count = memory.checked_add_u64(m.applied_count, applied) or {
		errors.destroy_error(err)
		max_u64
	}
	m.ignored_count = memory.checked_add_u64(m.ignored_count, ignored) or {
		errors.destroy_error(err)
		max_u64
	}
	m.effects_count = memory.checked_add_u64(m.effects_count, emitted) or {
		errors.destroy_error(err)
		max_u64
	}
	m.dedup_evictions = memory.checked_add_u64(m.dedup_evictions, scratch.dedup_evictions) or {
		errors.destroy_error(err)
		max_u64
	}
	return ReplayResult[S]{
		state:           m.cur_state
		revision:        m.cur_rev
		last_seq:        m.cur_last_seq
		applied_events:  applied
		ignored_events:  ignored
		emitted_effects: emitted
	}
}

// destroy frees owned dedup strings and buffers idempotently under -gc none.
pub fn (mut m Machine[S, E]) destroy() {
	if !m.initialized || m.in_callback {
		return
	}
	for i in 0 .. m.dedup_ids.len {
		unsafe {
			if m.dedup_ids[i].len > 0 {
				m.dedup_ids[i].free()
			}
		}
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
	if !base.is_valid() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid base snapshot')
	}
	if base.schema_version() != cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'snapshot schema_version mismatch')
	}
	if base.dedup_len() > cfg.max_dedup_ids {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot dedup window exceeds max_dedup_ids')
	}
	mut m := new_machine[S, E](base.val, cfg, reducer, invariant, user_data)!
	defer {
		m.destroy()
	}
	m.restore(base)!
	return m.replay(events)
}
