# Behaviour Contracts and DRIFT Assurance — `radoxv/state`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and new contracts start as drafts
requiring explicit owner review and approval (`drift approve` is never executed
by agents on the owner's behalf).

## Contract Plan (5 Contracts / 41 Cases)

All 5 contracts (each `<= 12` cases with disjoint `bind.code`) use the typed
`state-api@1` profile (`.drift/profiles/state-api@1.toml`), where:
- Every case supplies explicit `when.*` inputs and documents its scenario and
  slot mapping below (DRIFT 0.3 canonical TOML forbids inline `#` comments:
  `DR-E004`);
- `then.error_code` records the stable local decimal error code as text (`""`
  on success) and `then.category` records the canonical `base.errors.Code` name
  — never fragile diagnostic prose;
- Rejected/error-atomic cases declare `writes = []`; workflow mutating cases
  declare `writes = ["journal"]` and explicit indirect arrays
  (`indirect = ["caller_step_callbacks"]` / `["caller_compensation_callbacks"]`)
  to qualify external callback effects without blocking approval (`DR-E602`);
- All DRIFT tests under `tools/drift/tests/` use qualified imports
  (`import state`, `import state.workflow`) and execute under `-W -gc none`.

| Contract file | Module | Code binding | Cases |
|---|---|---|---:|
| `.drift/contracts/state-core.toml` | `state` | `state.v`, `machine.v` | 11 |
| `.drift/contracts/state-receipts.toml` | `state` | `receipt.v` | 3 |
| `.drift/contracts/state-quarantine-purge.toml` | `state` | `quarantine.v` | 7 |
| `.drift/contracts/state-workflow-steps.toml` | `state.workflow` | `workflow/workflow.v` | 10 |
| `.drift/contracts/state-workflow-durable.toml` | `state.workflow` | `workflow/durable.v`, `workflow/codec.v`, `workflow/checkpoint.v` | 10 |

## Case Definitions

Individual case scenarios, inputs, and expected observations live exclusively in
`.drift/contracts/*.toml` and are verified via `make drift-check` and
`make drift-gate`. They are intentionally not duplicated in Markdown to avoid drift.
