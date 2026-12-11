# Release Checklist — `radoxv/state`

1. Verify pinned compiler baseline (`.v-version`, `tools/v-commit`), pinned
   runtime dependencies in `.github/workflows/ci.yml` (`v_deps`), and DRIFT
   pins (`tools/drift/cli-version`, `tools/drift/revision`). Run
   `V_C_ERROR_BUG_REPORT_DISABLED=1 make check` and confirm native CI passes on
   both Linux and Windows (`ci / ci-gate`).
2. Confirm explicit owner approval on `.drift/config.toml` and both contracts
   in `.drift/contracts/state-*.toml` (`drift status .drift`), then verify
   `make drift-gate` (and `bash tools/drift/run-drift.sh release` where
   authenticated CLI digest `tools/drift/cli.sha256` is provisioned).
3. Review API compatibility, `v.mod` / `state.v` `pub const version` parity,
   and `CHANGELOG.md`. Confirm documentation honestly states pure-reducer
   boundaries, journal durability tiers, and no-magic-exactly-once side-effect
   semantics.
4. Apply repository hardening (`tools/harden-github-repo.sh --repo
   radoxv/state --ci-check "ci / ci-gate" --topics
   "vlang,library,gc-none,state,workflow" --discussions`).
5. Run `make package` and verify the archive with `sha256sum -c SHA256SUMS`
   from `.build/dist`, run an Assertide evidence/SHA verification check against
   HEAD, then create the annotated release tag (`vX.Y.Z`) and publish the
   GitHub Release artifacts.
