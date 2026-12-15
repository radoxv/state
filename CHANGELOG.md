# Changelog

All notable changes to `radoxv/state` are documented in this file.

## [Unreleased]

- No unreleased changes since `0.1.1`.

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
