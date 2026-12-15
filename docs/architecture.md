# Architecture and Acyclic Import DAG — `radoxv/state`

`radoxv/state` sits in **Phase 07 (Vertical / Domain Infrastructure)** of the
V6 industrial ecosystem DAG. It delivers two cohesive, explicit-lifetime
surfaces — pure deterministic state machines (`state`) and journal-backed
durable workflow execution (`state.workflow`) — composed directly over the
published Phase-01..03 stack (`radoxv/base`, `radoxv/storage`, `radoxv/tasks`,
plus pinned transitive layers `radoxv/collections`, `radoxv/memory`,
`radoxv/kernels`, `radoxv/codec`) with zero circular imports and zero hidden
background threads.

## 1. Repository Layout & Surface Mapping

Root-level V module layout (`v.mod` with `name: 'state'` at repository root
alongside `state.v`, `machine.v`, and the `workflow/` submodule) ensures
identical import paths (`import state`, `import state.workflow`) inside the
repository and for external `VMODULES` consumers (verified by `make ext-probe`).

```text
state.v                         # Layer 0: root module `state` (version, errors, Revision, Event, Effect, EffectCollector)
machine.v                       # Layer 0: pure transition(), replay(), Snapshot[S], bounded Machine[S, E]
receipt.v                       # Layer 0: bounded ReceiptLedger, ReceiptStatus, terminal idempotency, reconcile()
workflow/                       # Layer 1: `state.workflow` (workflow.v, durable.v, codec.v)
docs/
  architecture.md               # This document
  api-design.md                 # Design Standard 0.2 rules and API review checklist
  ownership-lifetime.md         # GC default & -gc none ownership, error atomicity, durability & reconciliation model
  laws.md                       # Mathematical laws and independent reference oracles
  contract.md                   # DRIFT 0.3 assurance boundary and 24-case scenario registry
  testing.md                    # Verification gates (unit, laws, crash/reopen, LSan, vlint, DRIFT)
  governance.md                 # Owner-controlled DRIFT governance activation
  evidence.md                   # Evidence capture and reproducibility
  release.md                    # Release and packaging checklist
  modules/
    state.md                    # Public API & invariant spec for `state`
    workflow.md                 # Public API & invariant spec for `state.workflow`
.drift/
  config.toml                   # Area configuration (owner approval required)
  profiles/state-api@1.toml     # Typed domain profile
  contracts/state-core.toml             # 11 cases for `state` transitions/machine/snapshots
  contracts/state-receipts.toml         # 3 cases for `state` ReceiptLedger
  contracts/state-workflow-steps.toml   # 10 cases for `state.workflow` steps/retries/crash/bridge
  contracts/state-workflow-durable.toml # 6 cases for `state.workflow` timers/clock/saga/checkpoint
vlint.toml                      # Fail-closed schema v2 policy (gc_none = true, v_version = "0.5.3")
examples/basic/                 # Compilable runnable tour across `state` and `state.workflow`
tools/                          # Dev-only scripts, tools/v-commit, and tools/drift/ (bridge, tests, runners)
```

## 2. Strictly Acyclic DAG (External & Internal)

Production runtime imports flow strictly downward and are enforced by an
explicit per-module allow-list, bare-submodule rejection (`import workflow` is
rejected in favor of `import state.workflow`), and forbidden-prefix checks in
`python3 tools/check_imports.py`:

```text
radoxv/state (Phase 07 — Pure State & Durable Workflows):
  Layer 1:  state.workflow   ──► state, base.{errors,context,resources}, memory,
                                 codec, storage.{pages,journal}, tasks.resilience, os
  Layer 0:  state            ──► base.errors, memory   (direct imports ONLY: zero direct I/O, OS, storage, tasks, or sync)

External runtime dependencies (zero cycles):
  radoxv/storage     (v0.1.1) ──► radoxv/{base,memory,kernels,collections,codec,tasks}
  radoxv/tasks       (v0.1.1) ──► radoxv/{base,memory,collections}
  radoxv/codec       (v0.1.1) ──► radoxv/{base,memory,kernels}
  radoxv/collections (v0.1.1) ──► radoxv/{base,memory}
  radoxv/kernels     (v0.2.0) ──► radoxv/{base,memory}
  radoxv/memory      (v0.1.1) ──► radoxv/base
  radoxv/base        (v0.2.2) ──► vlib only
```

### Runtime vs Dev Import Separation

| Relation kind | Modules / artifacts | Enters runtime DAG? |
|---|---|---|
| `runtime_import` | Layer 0 `state` (direct: `base.errors`, `memory`) and Layer 1 `state.workflow` (direct: `state`, `base.{errors,context,resources}`, `memory`, `codec`, `storage.{pages,journal}`, `tasks.resilience`, `os` for non-destructive file preflight) | Yes |
| `test_import` | `state_test.v`, `state_laws_test.v`, `receipt_index_test.v`, `workflow/workflow_test.v`, `workflow/workflow_laws_test.v` (also use `base.clock`, `os`, `time` for virtual time and temp file recovery tests) | No (test build only) |
| `tool` | `tools/*.py`, `vlint`, `drift`, `tools/drift/bridges/drift_v` | No |
| `concept` | Downstream V6 consumers (`syncdata`, `simulation`, `spec`, `ui`, `ai.runs`, `agents`, `iot.twin`, `robotics.tasks`) | No |

## 3. Disjoint Local Error Code Ranges

Following the ecosystem band allocation (`base` `1000..8999`, `memory`
`10000..10999`, `collections`/`kernels` `20000..21199`, `codec`/`tasks`
`30000..30999`, `storage` `40000..40599`), `radoxv/state` allocates Phase-07
band `70000..70199` (100 codes per module), always paired with canonical
`base.errors.Code` categories via `errors.new_literal(...)`:

| Module | Range | Spec |
| --- | --- | --- |
| `state` | `70000..70099` | [docs/modules/state.md](modules/state.md) |
| `state.workflow` | `70100..70199` | [docs/modules/workflow.md](modules/workflow.md) |

## 4. Key Architectural Decisions

### A. Strict Purity Separation (`state` Never Imports `storage` or `tasks`)
Downstream consumers such as `ui`, `simulation`, `spec`, `robotics.tasks`, and
`iot.twin` require deterministic FSMs, declarative effects, snapshots, replay,
and receipt tracking without pulling in disk storage, OS file descriptors, or
task executors. Keeping Layer-0 `state` dependent **exclusively** on
`base.errors` and `memory` makes purity structural, while Layer-1
`state.workflow` bridges `state.EffectView` into durable execution via
`Run.apply_effect(...)`.

### B. Progressive Dogfooding of Published Layers
`radoxv/state` reuses canonical upstream primitives directly instead of
re-inventing parallel types:
1. **`storage.journal` & `storage.pages`:** workflow durability, CRC32C framed
   event storage, `DurabilityMode`, `RecoveryMode`, aligned persisted
   snapshots, retention compaction, and deterministic `FaultSpec` crash/torn
   injection are delegated directly to `storage.journal` and `storage.pages`.
2. **`tasks.resilience.RetryPolicy`:** workflow step retry bounds, backoff
   curves (`.fixed`, `.linear`, `.exponential`), seeded jitter (`.none`,
   `.full`, `.equal`), and explicit `IdempotencyMode` attestation reuse
   `tasks.resilience.RetryPolicy` and `resilience.compute_backoff_ns` directly.
3. **`codec.Writer` / `codec.Reader` / `codec.ChecksumPolicy`:** `WFJ1`
   workflow journal payloads and `WFS1` workflow snapshots reuse bounded
   little-endian framing from `codec`.
4. **`base.context.Context` & `MonotonicClockRef` & `base.resources.Quota`:**
   cancellation, deadlines, deterministic monotonic timers (compatible with
   `base.clock.ManualClock`), and optional retry budgets reuse `base` directly.

### C. Write-Ahead Dispatch, Persisted Authorization & Explicit `.uncertain` Reconciliation
Before invoking an external `StepFn` (or `CompensationFn`), `state.workflow.Run`
persists a `step_dispatched` (or `comp_dispatched`) journal record binding
`(step_name, idempotency_key, idempotency, exact input, attempt)`. Under
`.fsync_data` / `.fsync_full`, `storage.journal` syncs the dispatch barrier to
the OS storage driver before the callback runs; under `.buffered_write`, crash
detection protects against process crashes where the OS page cache survives
(power-loss dispatch durability requires `.fsync_data` or `.fsync_full`). If a
crash or storage fault interrupts execution before `step_completed` /
`comp_completed` is persisted:
- A `.non_idempotent` step or compensation **always** becomes `.uncertain`
  and moves the run to `.awaiting_reconciliation` (`err_uncertain_step`), even
  when `RunConfig.uncertain_policy == .retry_if_deduplicated`.
- Under `UncertainRecoveryPolicy.mark_uncertain`, every unmatched dispatch
  becomes `.uncertain` until explicit `reconcile_step(...)` or
  `reconcile_compensation(...)`.
- Under `UncertainRecoveryPolicy.retry_if_deduplicated`, resume retry is
  permitted **only** when the persisted original `StepIdempotency` is
  `.idempotent_only` or `.deduplicated_key` (and callers cannot silently weaken
  or upgrade persisted idempotency on resume).

### D. Zero-Closure, Single-Owner `-gc none` Architecture
All callbacks (`ReducerFn[S, E]`, `InvariantFn[S]`, `StepFn`, `RetryClassifyFn`,
`CompensationFn`) accept an explicit `user_data voidptr` instead of heap-boxed
closures, and every read-only view (`EffectView`, `ReceiptView`,
`payload_view()`) borrows strictly from its owning container without allocating.
`EffectCollector` stages declarative effects during a reducer call and frees
them deterministically if the reducer or post-transition invariant fails,
enforcing error atomicity with zero leaks under `-gc none`.
