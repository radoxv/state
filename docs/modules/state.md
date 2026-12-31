# Module `state` (`state.v`, `machine.v`, `receipt.v`, `quarantine.v`)

- **Import:** `import state`
- **V6 Atlas Surface:** `state` (P1)
- **DAG Layer:** Layer 0 (zero internal imports; strictly pure)
- **External Runtime Imports:** `base.errors`, `memory` (ONLY — zero I/O, zero `storage`, zero `tasks`, zero `os`, zero `sync`)
- **DRIFT Contracts:** [state core](../../.drift/contracts/state-core.toml), [receipts](../../.drift/contracts/state-receipts.toml), [quarantine purge](../../.drift/contracts/state-quarantine-purge.toml)

## 1. Responsibilities

1. **Pure Deterministic State Transitions (`transition[S, E]`):** evaluates a
   pure `ReducerFn[S, E]` over `(current, event, mut effects, user_data)`,
   enforces `TransitionConfig` bounds and optional `InvariantFn[S]`, advances
   `Revision`, and returns an owned `Transition[S]` without mutating caller
   inputs or performing I/O.
2. **Declarative Effects (`Effect`, `EffectSpec`, `EffectView`,
   `EffectCollector`):** reducers express intended side effects declaratively
   with explicit `EffectKind`, non-empty `target`, non-empty unique
   `idempotency_key`, bounded payload, and optional monotonic `delay_ns`.
   Intra-transition duplicate `idempotency_key`s fail closed; any reducer or
   invariant error frees all staged effects automatically (error atomicity,
   0 leaks under `-gc none`).
3. **Bounded Stateful Machine (`Machine[S, E]`):** wraps `S`, monotonic
   `Revision`, `last_seq`, schema version pinning, explicit `SequencePolicy`
   (`.strict_contiguous` / `.strict_monotonic`), explicit `DuplicatePolicy`
   (`.reject` / `.ignore_idempotent`), explicit bounded dedup `CapacityPolicy`
   (`.reject_when_full` / `.evict_oldest`), and `InvariantPolicy`
   (`.required` / `.none`).
4. **Versioned Snapshots & Deterministic Fold Replay (`Snapshot[S]`,
   `replay[S, E]`):** captures validated point-in-time state aligned to
   `(revision, last_seq, schema_version)`, restores atomically (checking schema
   version and `InvariantFn`), and replays event sequences deterministically
   with exact snapshot-replay equivalence.
5. **Idempotent Receipt Ledger (`ReceiptLedger`, `ReceiptStatus`,
   `ReceiptSpec`, `ReceiptView`):** tracks observed effect outcomes correlated
   by `idempotency_key`, enforces terminal idempotency (`.idempotent_hit` on
   identical re-record; `err_receipt_conflict` on divergent overwrite), and
   blocks blind overwriting of `.uncertain` receipts until explicit
   `reconcile(...)`.
6. **[Quarantine and Deferred Purge](#quarantine-and-deferred-purge):** records a reversible logical deletion separately from explicit, TTL-gated physical cleanup.

## 2. Error Codes (`70000..70099`)

| Constant | Code | `base.errors.Code` | Condition |
|---|---:|---|---|
| `err_invalid_config` | `70001` | `.invalid_input` | `.unset` policy, zero ceilings, `schema_version == 0`, nil reducer, or missing required `InvariantFn` |
| `err_uninitialized` | `70002` | `.invalid_input` | Operation on zero-value `Machine{}`, `ReceiptLedger{}`, or `EffectCollector{}` |
| `err_invalid_event` | `70003` | `.invalid_input` | Empty/oversized `event_id`, `seq == 0`, or `schema_version == 0` |
| `err_schema_mismatch` | `70004` | `.conflict` | Event or Snapshot `schema_version` differs from configured `schema_version` |
| `err_sequence_gap` | `70005` | `.conflict` | Event `seq` violates `SequencePolicy` (not `last_seq + 1` under `.strict_contiguous`, or `<= last_seq` under `.strict_monotonic`) |
| `err_duplicate_event` | `70006` | `.conflict` | Duplicate `event_id` rejected under `DuplicatePolicy.reject` |
| `err_invalid_effect` | `70007` | `.invalid_input` | `.unset` `EffectKind`, empty/oversized `target` or `idempotency_key`, non-zero `delay_ns` when `kind != .schedule_timer`, duplicate `idempotency_key` within one transition, or out-of-bounds effect index |
| `err_limit_exceeded` | `70008` | `.limit_exceeded` | Emitted effects exceed `max_effects_per_transition`, effect/receipt payload exceeds ceiling, snapshot dedup window exceeds `max_dedup_ids`, dedup table full under `.reject_when_full`, or receipt ledger full with no evictable terminal entry |
| `err_invariant_violated` | `70009` | `.conflict` | `InvariantFn` returned error on initial state, candidate transition, or `Machine.restore` |
| `err_transition_rejected` | `70010` | `.conflict` | Canonical semantic code for reducers rejecting an invalid FSM edge |
| `err_overflow` | `70011` | `.invalid_input` | Checked `u64` overflow on `Revision.next()` or effect ID counter |
| `err_receipt_conflict` | `70012` | `.conflict` | Conflicting overwrite of terminal receipt, blind `record()` over `.uncertain`, `pending -> pending`, regressive/non-consecutive attempt number, mismatched `effect_id`, or invalid `reconcile` target/source status |
| `err_receipt_not_found` | `70013` | `.not_found` | `reconcile()` targeting an absent `idempotency_key` |
| `err_snapshot_invalid` | `70014` | `.invalid_input` | Zero-value/invalid `Snapshot[S]`, `schema_version == 0`, or inconsistent `(rev, last_seq)` alignment (`rev == 0 && last_seq != 0` or `rev > last_seq`) |
| `err_already_purged` | `70015` | `.conflict` | Restore or a new logical deletion for a physically purged target |
| `err_quarantine_expired` | `70016` | `.conflict` | Restore at or after the quarantine expiry |
| `err_quarantine_not_found` | `70017` | `.not_found` | Restore for an absent target |

## 3. Public API Surface

```v
pub const version = '0.3.0'

pub enum SequencePolicy { unset, strict_contiguous, strict_monotonic }
pub enum DuplicatePolicy { unset, reject, ignore_idempotent }
pub enum CapacityPolicy { unset, reject_when_full, evict_oldest }
pub enum InvariantPolicy { unset, required, none }
pub enum EffectKind { unset, command, emit_event, schedule_timer, compensate, custom }
pub enum ReceiptStatus { unset, pending, succeeded, failed_retryable, failed_permanent, uncertain }
pub enum RecordOutcome { unset, recorded, idempotent_hit }

pub fn (s ReceiptStatus) is_terminal() bool

pub struct Revision { ... }
pub fn new_revision(v u64) Revision
pub fn (r Revision) value() u64
pub fn (r Revision) is_zero() bool
pub fn (r Revision) next() !Revision

pub struct EventMeta {
pub:
	seq            u64
	schema_version u32
	event_id       string
}
pub fn (m EventMeta) validate(max_id_bytes int) !

pub struct Event[E] {
pub:
	meta    EventMeta
	payload E
}

pub struct EffectSpec {
pub:
	kind            EffectKind
	target          string
	idempotency_key string
	payload         []u8
	delay_ns        u64
}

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

pub struct Effect { ... }
pub fn (e &Effect) is_valid() bool
pub fn (e &Effect) effect_id() u64
pub fn (e &Effect) origin_revision() u64
pub fn (e &Effect) kind() EffectKind
pub fn (e &Effect) delay_ns() u64
pub fn (e &Effect) target() string
pub fn (e &Effect) idempotency_key() string
pub fn (e &Effect) payload_view() []u8
pub fn (e &Effect) as_view() EffectView
pub fn (e &Effect) clone() Effect
pub fn (mut e Effect) destroy()

pub struct EffectCollector { ... }
pub fn (mut c EffectCollector) emit(spec EffectSpec) !u64
pub fn (c &EffectCollector) len() int
pub fn (c &EffectCollector) max_effects() int

pub type ReducerFn[S, E] = fn (current &S, event &Event[E], mut effects EffectCollector, user_data voidptr) !S
pub type InvariantFn[S] = fn (state &S, user_data voidptr) !

pub struct TransitionConfig {
pub:
	schema_version             u32
	invariant_policy           InvariantPolicy
	max_effects_per_transition int
	max_id_bytes               int
	max_effect_payload_bytes   int
}
pub fn (c TransitionConfig) validate() !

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
pub fn (t &Transition[S]) effect_count() int
pub fn (t &Transition[S]) effect_at(index int) !EffectView
pub fn (t &Transition[S]) clone_effect_at(index int) !Effect
pub fn (mut t Transition[S]) take_effects() []Effect
pub fn (mut t Transition[S]) destroy()

pub fn transition[S, E](current S, rev Revision, event Event[E], cfg TransitionConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !Transition[S]

pub struct Snapshot[S] { ... }
pub fn new_snapshot[S](val S, rev Revision, last_seq u64, schema_version u32) !Snapshot[S]
pub fn (s &Snapshot[S]) is_valid() bool
pub fn (s &Snapshot[S]) revision() Revision
pub fn (s &Snapshot[S]) last_seq() u64
pub fn (s &Snapshot[S]) schema_version() u32
pub fn (s &Snapshot[S]) dedup_len() int
pub fn (s &Snapshot[S]) value() !S
pub fn (s &Snapshot[S]) clone() Snapshot[S]
pub fn (mut s Snapshot[S]) destroy()

pub struct ReplayResult[S] {
pub:
	state           S
	revision        Revision
	last_seq        u64
	applied_events  u64
	ignored_events  u64
	emitted_effects u64
}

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
pub fn (c MachineConfig) validate() !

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

pub struct Machine[S, E] { ... }
pub fn new_machine[S, E](initial S, cfg MachineConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !Machine[S, E]
pub fn (m &Machine[S, E]) is_initialized() bool
pub fn (m &Machine[S, E]) state() !S
pub fn (m &Machine[S, E]) revision() Revision
pub fn (m &Machine[S, E]) last_seq() u64
pub fn (m &Machine[S, E]) schema_version() u32
pub fn (m &Machine[S, E]) stats() MachineStats
pub fn (m &Machine[S, E]) has_seen_event(event_id string) bool
pub fn (mut m Machine[S, E]) step(event Event[E]) !Transition[S]
pub fn (mut m Machine[S, E]) prune_dedup_before(seq_floor u64) !int
pub fn (m &Machine[S, E]) snapshot() !Snapshot[S]
pub fn (mut m Machine[S, E]) restore(snap &Snapshot[S]) !
pub fn (mut m Machine[S, E]) replay(events []Event[E]) !ReplayResult[S]
pub fn (mut m Machine[S, E]) destroy()

pub fn replay[S, E](base &Snapshot[S], events []Event[E], cfg MachineConfig, reducer ReducerFn[S, E], invariant InvariantFn[S], user_data voidptr) !ReplayResult[S]

pub struct ReceiptSpec {
pub:
	idempotency_key string
	effect_id       u64
	attempt         u32
	status          ReceiptStatus
	error_code      int
	result_payload  []u8
}

pub struct ReceiptView {
pub:
	idempotency_key string
	effect_id       u64
	attempt         u32
	status          ReceiptStatus
	error_code      int
	result_payload  []u8
}

pub struct ReceiptLedgerConfig {
pub:
	max_entries       int
	max_id_bytes      int
	max_payload_bytes int
	capacity_policy   CapacityPolicy
}
pub fn (c ReceiptLedgerConfig) validate() !

pub struct ReceiptLedger { ... }
pub fn new_receipt_ledger(cfg ReceiptLedgerConfig) !ReceiptLedger
pub fn (l &ReceiptLedger) is_initialized() bool
pub fn (l &ReceiptLedger) len() int
pub fn (l &ReceiptLedger) cap() int
pub fn (l &ReceiptLedger) evictions() u64
pub fn (l &ReceiptLedger) get(idempotency_key string) ?ReceiptView
pub fn (l &ReceiptLedger) contains(idempotency_key string) bool
pub fn (mut l ReceiptLedger) record(spec ReceiptSpec) !RecordOutcome
pub fn (mut l ReceiptLedger) reconcile(idempotency_key string, resolved_status ReceiptStatus, attempt u32, error_code int, result_payload []u8) !
pub fn (mut l ReceiptLedger) destroy()
```

### Quarantine and Deferred Purge

Construct a `QuarantineLedger` with `new_quarantine_ledger(QuarantineConfig)`, specifying positive entry, target/key, reason and TTL limits and an explicit `PurgePolicy`. Use a consistent non-negative nanosecond clock. Both policies require an explicit purge call: `.manual_gc_only` accepts `ttl_ns == 0` to use the configured default; `.strict_ttl_required` requires a positive TTL on every logical deletion.

| API | Behaviour |
|---|---|
| `logical_delete(idempotency_key, target_id, reason, now_ns, ttl_ns) !QuarantineEntryView` | Records quarantine and a success receipt, never invokes physical deletion. Same key, target, reason and effective TTL returns that generation's current state without extending its expiry. Divergent reuse returns `err_receipt_conflict`. |
| `restore(target_id, now_ns) !QuarantineEntryView` | Restores an active quarantine at `quarantined_at_ns <= now_ns < expires_at_ns`, with a separate success receipt. A restored target can be quarantined again with a fresh key; a physically purged target cannot. |
| `purge_expired(now_ns, max_batch, purge_cb, user_data) !PurgeReport` | Attempts at most `max_batch` callbacks for quarantined entries with `now_ns >= expires_at_ns`, in insertion order until a callback fails. After a failure, the next batch resumes after the last entry examined, wrapping as needed. Each failure consumes a slot without changing its entry or recording a purge receipt. `remaining_quarantined` includes entries not yet expired. |
| `get(target_id) ?QuarantineEntryView`, `receipt(idempotency_key, phase) ?ReceiptView` | Return the latest target generation and a completed phase's receipt, respectively; `none` on absence. The receipt's one-byte payload identifies the phase; `effect_id` correlates the original logical receipt with the restore or purge receipt. |

Target lookup and a purge scan are linear in retained history. The ledger does not evict terminal history: `max_entries` bounds all logical deletions, not just active quarantines. It owns its strings and receipts until idempotent `destroy()`; views borrow those bytes. It is single-owner, externally synchronized, and has no scheduler. Purge callbacks must not re-enter mutating methods or retain the borrowed target without copying it.

The root ledger does not persist to disk. To make receipts durable, persist copies with their target and timing metadata in caller-owned storage. A callback error preserves only ledger state, not the external resource: callbacks must fail without deleting or make repeated deletion safe. A process crash between external deletion and receipt persistence is not an exactly-once commit.

## 4. Key Invariants & Exact Transition Matrices

1. **`Machine.step` Validation Precedence (100% Error-Atomic):**
   1. `m.initialized` (`70002`)
   2. `event.meta.validate(max_id_bytes)` (`70003`)
   3. `event.meta.schema_version == cfg.schema_version` (`70004`)
   4. Retained `(event_id, seq)` dedup lookup:
      - Same `event_id` with **different `seq`** -> ALWAYS `err_duplicate_event` (`70006`).
      - Same `event_id` with **same `seq`** -> `70006` under `.reject`, or no-op `Transition{ applied: false, duplicate: true }` (0 effects, no revision increment) under `.ignore_idempotent`.
   5. Checked `cur_rev.next()` overflow (`70011`).
   6. `SequencePolicy` check against `cur_last_seq` (`70005`).
   7. Dedup capacity check (`70008` under `.reject_when_full`, BEFORE calling reducer).
   8. Stage `EffectCollector`, invoke `reducer`, verify `invariant` (`70009`), commit atomically.
2. **Owned `Snapshot[S]` Checkpoint & `restore` Replacement:** `Machine.snapshot()`
   deep-clones the ordered `(dedup_ids, dedup_seqs)` window; `Machine.restore(&snap)`
   validates schema, dedup ceiling, and `InvariantFn` (`70009`) and atomically
   **replaces** state, revision, `last_seq`, and dedup window (never merging or
   silently clearing a checkpoint window). `prune_dedup_before(seq_floor)` lets
   `.reject_when_full` machines explicitly trim entries `< seq_floor`.
3. **`ReceiptLedger` Exhaustive Transition Matrix:**
   - All records require `attempt >= 1`, `status != .unset`, non-empty `idempotency_key <= max_id_bytes`, `result_payload.len <= max_payload_bytes`.
   - `effect_id` is immutable once inserted (mismatch -> `70012`).
   - `absent -> any valid status`: inserts (`RecordOutcome.recorded`). If full under `.evict_oldest`, evicts ONLY the oldest **terminal** entry; fails `70008` atomically if all entries are non-terminal.
   - `terminal (.succeeded | .failed_permanent) -> record`: identical `(status, effect_id, attempt, error_code, result_payload)` returns `.idempotent_hit`; any divergence fails `70012`.
   - `.pending -> record(.succeeded | .failed_retryable | .failed_permanent | .uncertain)`: allowed iff `spec.attempt == existing.attempt`; `.pending -> .pending` fails `70012`.
   - `.failed_retryable -> record(any valid status)`: allowed iff `spec.attempt == existing.attempt + 1` (checked increment); otherwise `70012`.
   - `.uncertain -> record(*)`: ALWAYS fails `70012` (must use `reconcile`).
   - `reconcile(key, resolved, attempt, code, payload)`: key absent -> `70013`; existing != `.uncertain` -> `70012`; `resolved` must be `.succeeded`, `.failed_permanent`, or `.failed_retryable` (`70012` otherwise); `attempt >= existing.attempt` (`70012` otherwise).
4. **Direct-Import Purity:** `tools/check_imports.py` restricts `state` to direct
   imports `base.errors` and `memory` only (zero direct I/O, OS, storage, tasks,
   or sync). `S` must be transitively value-semantic.
