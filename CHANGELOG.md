# Changelog

All notable changes to `radoxv/state` are documented in this file.

## [Unreleased]

## 0.3.1

- Rotate bounded quarantine purge batches after a callback failure so later
  expired entries can be purged even when an earlier callback keeps failing.

## 0.3.0

- **State:** add bounded, reversible logical quarantine with TTLs, phase receipts, and explicit batch-limited physical purge. A failed callback leaves its target quarantined for retry.
- **CI:** pin the reusable workflows to v1.0.12 and require at least 80% line coverage in every expected Linux library source file.
- **CI:** `make restart-check` kills a workflow during step dispatch and verifies durable reconciliation and idempotent replay in fresh processes.
- **Tooling (`vlint.toml`):** enable `vlint 0.3.6` rules `mem-spawn-stack-addr-leak = "error"` (`vlang/v#35004`) and `mem-uninit-voidptr-hazard = "warn"` (76/76 rules).
- **CI & Concurrency (`state_test.v`, `Makefile`, `.github/workflows/ci.yml`, `docs/testing.md`, `README.md`):** add multi-threaded `spawn` ThreadSanitizer tests under `-gc none`, add `make tsan` and `make check-ci`, and enable `run_tsan: true` in CI.
- **CI (`v_deps`):** sync to published BOM pins: `base@v0.4.1`, `collections@v0.3.2`, `memory@v0.4.0`, `kernels@v0.5.0`, `codec@v0.3.2`, `tasks@v0.5.1`, and `storage@v0.2.3`.
- Bump `tools/drift/cli-version` to `0.19.0` and enable `vlint 0.3.5` (74 rules: `build-prod-lto-perf`, `mem-unsafe-mut-alias-hazard`).

## 0.2.1
- Harden `state.TransitionConfig.validate()` and `state.MachineConfig.validate()` with `memory.check_array_metadata_cap` checks so unrepresentable `max_dedup_ids` / `max_effects_per_transition` ceilings fail closed with `err_invalid_config`, and saturate descriptive counters in `Machine` and `ReceiptLedger`.
- Add re-entrancy guards (`in_callback`) across public mutating frames of `state.Machine[S, E]` and `state.workflow.Run` so reducer, invariant, step, retry-classifier, compensation, and custom clock/context callbacks cannot re-enter mutating operations (`err_transition_rejected` / `err_invalid_state`) or destroy active frames (preventing state/policy corruption, double execution, leaks, and UAF/SIGSEGV).
- Harden `state.workflow` bounds, framing, replay, aliasing, and quota safety: enforce `max_steps`/`max_timers`/`max_compensations <= max_u32`, `RetryPolicy.max_attempts <= max_u32`, and `u32` `JRNL`/`JSNP` wire-framing headroom (`max_u32 - 2 * record_overhead_bytes`) in `RunConfig.validate()`/`checkpoint_internal()`; reject malformed/amplified `WFS1` counts before table allocation and enforce O(N) entry, sequence contiguity, deadline, LIFO compensation, and lifecycle consistency invariants across `WFJ1`/`WFS1` decoding and replay (preserving `WFS1` v1 and `0.2.0` v1->v2 migration compatibility and supporting policy changes across checkpoints); construct `StepAttempt` from stable run-owned step storage and clone-before-free in `reconcile_step`/`complete` to eliminate aliasing UAFs; reconcile post-`fail()` compensation crash status consistently across live, journal replay, and snapshot replay; pin a single clock observation for retry dispatch and `resume_file` preflight; charge retry quota on reconciled `.failed_retryable` retries (persisted via `WFS1` v2 step flag bit `0x02` when reconciled retryable, plus legacy v2 `flags == 0` inference; note pre-hardening `0.2.0` readers reject bit `0x02` and legacy `0.2.0` snapshots of second-attempt reconciled steps with `flags == 1` remain indistinguishable from budgeted retries), fail closed without draining quota on fenced journals (without misclassifying transient `compact()` errors as fenced), and release tokens on definite pre-write failures (`err_limit_exceeded`, `io_write_error`, clock/backoff overflow) while conservatively retaining them on ambiguous write/sync errors (`torn_write`, `io_sync_error`, OS I/O errors); bound explicit `error_code` to `i32` with consistent callback clamping; and guard `read_file_bounded` against signed growth overflow.

## 0.2.0

- Add opt-in automatic post-commit checkpoint maintenance (`CheckpointPolicy`,
  `CheckpointStatus`, `CheckpointConfig`, `CheckpointOutcome`, `CheckpointStats`,
  `Run.maybe_checkpoint`, `Run.checkpoint_stats`, and
  `Run.last_checkpoint_outcome`) to `state.workflow`, supporting `.manual`
  (unchanged default for zero drift), `.fixed_interval`, and `.adaptive_cost`
  (cumulative replay-cost ratio and integer Young-Daly `mtbf_cost_bytes`
  threshold with optional record/byte ceilings, proactive `max_total_bytes`
  compaction headroom triggering, and post-checkpoint compaction) evaluated
  after successful mutating transitions and on-demand via `maybe_checkpoint()`.
- Strictly separate committed step durability from post-commit checkpoint
  maintenance outcomes: snapshot/compaction storage, sync, or size-limit errors
  are reported via `CheckpointOutcome` (`.failed` / `.compact_failed`) without
  rolling back, masking, or marking already-committed steps `.uncertain`, and
  preserve uncheckpointed replay debt counters whenever snapshot persistence
  fails (while honestly respecting `storage.journal` fencing and recovery-mode
  rules on snapshot write/sync/torn-write faults).
- Upgrade `WFS1` snapshot encoding to v2 (with backward-compatible decoding of
  `0.1.x` `WFS1` v1 snapshots) to persist explicit per-step `has_rng_state` and
  run history flags losslessly across `.uncertain` and `reconcile_step` paths,
  add exact O(1) incremental `WFS1` encoded-size accounting, tight `WFJ1`
  record staging buffers, append-only open-addressing hash indexes for `Run`
  step/timer/compensation lookups and O(N) `WFS1` duplicate verification,
  explicit backing-array representability validation, strict `WFJ1` sequence
  uniqueness/non-wrap validation, and exact blocking-uncertainty reconciliation
  under `.retry_if_deduplicated`.
- Add comprehensive unit, fault-injection (memory-backed and file-backed
  `.fsync_data`/`.fsync_full`/`torn_write` under both `.truncate_corrupt_tail`
  and `.strict_fail`), and memory + `resume_file` differential oracle tests in
  `workflow/checkpoint_test.v`, plus 4 new cases in
  `.drift/contracts/state-workflow-durable.toml` (34 total cases across 4
  contracts).

## 0.1.1

- Replace linear ID scans in `state.ReceiptLedger` (`get`, `contains`, `record`,
  `reconcile`) with an exact open-addressing hash index (FNV-1a with SplitMix64
  avalanche finalizer, cached 64-bit hashes, overflow-checked power-of-2 growth
  bounded at 70% load, and tombstone-free backward-shift deletion with
  index-shift adjustment preserving first-terminal eviction order), rebuilt via
  `ReceiptLedger.record()` during `workflow.Run.rebuild_receipts()` while
  preserving bit-for-bit duplicate, limit, error-atomicity, and idempotent
  `-gc none` `destroy()` semantics.
- Clear prior `StepEntry.result_payload` on retry dispatch in both live
  execution and journal replay in `state.workflow` so reconciled
  `.failed_retryable` receipts stay byte-identical across live execution and
  journal reopen.
- Add differential linear-scan oracle tests, forced hash-collision,
  representability-boundary, and wrap-around deletion tests, plus file-backed
  journal recovery/retry parity tests.
- Update CI dependency pins (`base@v0.2.4`, `collections@v0.2.0`,
  `memory@v0.2.0`, `kernels@v0.3.0`, `codec@v0.2.0`, `tasks@v0.2.0`,
  `storage@v0.1.5`) and enable DRIFT release evidence attestation
  (`attach_drift_evidence: true`) in `.github/workflows/release.yml`.

## 0.1.0

- Root module `state` (`70000..70099`): pure deterministic `transition[S, E]`,
  bounded `Machine[S, E]` with ordered `(event_id, seq)` dedup checkpoints and
  `prune_dedup_before`, declarative `Effect` / `EffectCollector`, owning
  `Snapshot[S]`, deterministic `replay[S, E]`, and `ReceiptLedger` with
  exhaustive transition rules, terminal idempotency, non-terminal eviction
  protection, stage-before-evict aliasing safety, and explicit reconciliation
  for `.uncertain` outcomes.
- Submodule `state.workflow` (`70100..70199`): journal-backed durable `Run`
  built over `storage.journal`, `storage.pages`, `tasks.resilience`, `codec`,
  `memory`, and `base.{errors,context,resources}` with `WFJ1`/`WFS1` framing,
  `StepAttempt` forwarding, explicit `StepIdempotency`, exact byte-for-byte
  replay verification, persisted `(clock_domain_id, clock_epoch)` timers,
  crash-after-dispatch reconciliation for both steps and LIFO saga
  compensations, lossless `WFS1` checkpoints and compaction, non-destructive
  bounded `resume_file`, and `apply_effect` bridge from `state.EffectView`.
- Verified locally with `make check`: `check-imports`, `check-docs`,
  `ext-probe` (GC + `-gc none` ASan/LSan/UBSan), `fmt`, `vet`, 4 native
  unit/law suites + example, `lsan` (0 leaks), `vlint` schema v2 (0
  diagnostics), `bridge-provenance`, and 4 owner-approved DRIFT 0.3 contracts /
  30 cases (`gate green`, 0 survived mutants).
