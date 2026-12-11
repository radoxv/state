# Changelog

All notable changes to `radoxv/state` are documented in this file.

## [Unreleased]

- Initial architecture, public interfaces, documentation, and DRIFT 0.3 draft
  contracts (`state-core`, `state-receipts`, `state-workflow-steps`,
  `state-workflow-durable`: 4 contracts / 30 cases) for `radoxv/state` `0.1.0`:
  - Root module `state` (`70000..70099`): pure deterministic `transition[S, E]`,
    bounded `Machine[S, E]` with ordered `(event_id, seq)` dedup checkpoints
    and `prune_dedup_before`, declarative `Effect` / `EffectCollector`,
    owning `Snapshot[S]`, deterministic `replay[S, E]`, and `ReceiptLedger`
    with terminal idempotency, non-terminal eviction protection, and explicit
    reconciliation for `.uncertain` outcomes.
  - Submodule `state.workflow` (`70100..70199`): journal-backed durable `Run`
    built over `storage.journal`, `storage.pages`, `tasks.resilience`, `codec`,
    `memory`, and `base.{errors,context,resources}` with `StepAttempt`
    forwarding, explicit `StepIdempotency`, exact byte-for-byte replay input
    verification, persisted `(clock_domain_id, clock_epoch)` timers, crash-after-
    dispatch reconciliation for both steps and LIFO saga compensations, `WFS1`
    snapshots and compaction, and `apply_effect` bridge from `state.EffectView`.
