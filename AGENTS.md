# AGENTS.md — radoxv/state

Explicit-lifetime V 0.5.3 state machine and durable workflow library
(pin: `tools/v-commit`). Support default GC and `-gc none`. `state.v` and
`machine.v` form the pure root module (`import state`); `workflow/` is the
durable execution submodule (`import state.workflow`).

## Read only what the change needs

1. Start with `README.md`, the target module, and its nearby tests. When DRIFT
   is active, query `drift recall query` to locate the relevant seam. Do not
   bulk-read `docs/` or all contracts.
2. Public API → `docs/api-design.md` and `docs/modules/<module>.md`
   (`state.md` or `workflow.md`).
3. Manual memory (`-gc none`), lifetimes, and error atomicity →
   `docs/ownership-lifetime.md`.
4. Covered behaviour → only the affected `.drift/contracts/state-*.toml`
   (`state-core.toml`, `state-receipts.toml`, `state-workflow-steps.toml`,
   `state-workflow-durable.toml`) and `docs/contract.md`.
5. V compiler or `vlib` bugs → follow the
   [upstream V guide](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).

## Hard invariants

- Keep imports strictly acyclic: root `state` MUST remain pure (allowed ONLY
  `base.errors` and `memory` — zero I/O, zero `storage`, zero `tasks`, zero
  `os`/`sync`). `state.workflow` may import ONLY `state`,
  `base.{errors,context,resources}`, `memory`, `codec`,
  `storage.{pages,journal}`, and `tasks.resilience`. Downstream/peer/dev
  modules (`drift_v`, `flow`, `query`, `check`, `bench`, `wire`, `security`,
  `syncdata`, `search`, `ai`, `simulation`, `ui`, `iot`, `robotics`, `spec`,
  `agents`) are forbidden in production. Always use qualified imports
  (`import state.workflow`, never bare `import workflow`). Run
  `make check-imports`.
- Fail closed on `.unset` policies, zero values, schema version mismatches,
  sequence regressions/gaps, duplicate effect keys, invariant violations,
  conflicting or uncertain receipts, nondeterministic replays, corrupt journal
  histories, and out-of-bounds limits; never partially mutate observable state
  on rejection.
- Keep durability and side-effect claims honest: never promise exactly-once
  execution of external side effects, never hide `.uncertain` crash-in-flight
  steps as succeeded or silently retry non-idempotent steps, and never claim
  `append` implies `fsync` under `.buffered_write`.
- Keep unsafe code confined and document lifetimes. Under `-gc none`, make
  `close()`/`destroy()` strictly idempotent on all owning types, release caught
  `IError` with `errors.destroy_error(err)`, isolate narrow-scalar Result
  unwraps from functions owning stack structs, never pass anonymous slice
  literals into functions without freeing them, and avoid fixed-size array
  fields in generic structs. Set `V_C_ERROR_BUG_REPORT_DISABLED=1` for V checks.
- Never weaken checks or oracles. Preserve negative, corruption, crash-replay,
  uncertain-reconciliation, and failing-seed tests; report missing or blocked
  evidence. Never fabricate observations, edit trust roots/workflows without
  explicit owner approval, or run `drift approve` on the owner's behalf.
- Update `CHANGELOG.md` under `## [Unreleased]` or use the `skip-changelog`
  label. On green code PRs, consider a
  [Countergreen](https://github.com/rad-ox/countergreen) test-adequacy review
  before merge and an [Assertide](https://github.com/rad-ox/assertide)
  evidence-bound check on completion/release handoffs.

## Verify

- Targeted: `make check-imports`, `make check-docs`, `make ext-probe`,
  `make fmt`, `make vet`, `make test`, `make lsan`, `make lint`.
- Full: `make check` runs all checks plus `drift-check`, `drift-gate`, and
  `bridge-provenance`. Report exactly what passed, failed, or was not run.
