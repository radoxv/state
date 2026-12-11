# DRIFT Bridge & Runners — `radoxv/state`

- `cli-version` / `revision`: pinned DRIFT CLI version and upstream bridge source revision.
- `bridges/drift_v/`: vendored V DRIFT test bridge, integrity-checked via `PROVENANCE.sha256` (`make bridge-provenance`).
- `tests/`: DRIFT bridge test suites using qualified imports (`import state`, `import state.workflow`) executed under `-W -gc none`.
- `run-drift.sh`: local pilot/release evidence runner (retains artifacts under `.drift-work/run.*`).
- `run-pr-tests.sh`: candidate trusted PR runner hook.

Never self-approve `.drift/config.toml` or `.drift/contracts/*.toml` on the owner's behalf, and never fabricate or reuse stale evidence.
