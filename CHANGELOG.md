# Changelog

All notable changes to `radoxv/state` are documented in this file.

## [Unreleased]

- No unreleased changes since `0.1.0`.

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
