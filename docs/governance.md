# DRIFT Governance — Owner Activation (`radoxv/state`)

Pinned upstream source revision: see `tools/drift/revision`. Schema `0.3`;
verify CLI release compatibility against `tools/drift/cli-version`. Bridge and
verifier are MIT; CLI binary license is distinct. The mutation gate requires
the `mutation_attest` capability. The local gate uses the vendored bridge in
`tools/drift/bridges/drift_v/`, not an upstream source checkout.

1. Start with `make drift-check` and `make drift-gate`; verify `verified` and
   `killed` mutants after explicit owner approval of `.drift/config.toml` and
   `.drift/contracts/state-*.toml`. Never run `drift approve` on the owner's
   behalf.
2. Read upstream `docs/ci-governance.md`. Use
   `python3 tools/drift_setup.py governance` to inspect upstream MIT templates
   before activating protected workflows. Keep acceptance evidence outside the
   PR write perimeter.
3. Configure `core@1` and `require_signed_approval = true`, create
   `tools/drift/allowed_signers` from real owner public keys outside `.drift/`,
   owner-seal config and owner-sign contracts (`drift approve ... --ssh-sign
   ... --sig-out .drift/signatures`). Never store private keys in the
   repository.
4. Enforce required checks, independent review, signed changes where
   applicable, no stale approvals, and no self-merge. Never run PR code under
   `pull_request_target` with secrets.
5. Run adversarial regressions: deleted test, weakened assertion, unapproved
   contract modification, missing/forged evidence, and attempted policy
   downgrade. Green is not proof of no defects.

Protect `tools/drift/cli.sha256`, `tools/drift/cli-version`,
`tools/drift/revision`, `tools/v-commit`, `tools/verify_drift.py`,
`tools/test.py`, and all evidence generators in the owner-controlled workflow.
