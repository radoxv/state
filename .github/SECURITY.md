# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/state/security/advisories/new).
2. Email `rad-ox@users.noreply.github.com` with `[SECURITY] state` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.
Sanitize workflow journals, snapshots, and logs before sharing.

## Security Model and Verification

- **Minimal acyclic dependencies.** Root `state` imports ONLY `base.errors` and
  `memory` (zero I/O); `state.workflow` imports exclusively `state` and
  allow-listed upstream Phase-01..03 modules (`base`, `memory`, `codec`,
  `storage`, `tasks.resilience`), enforced by `python3 tools/check_imports.py`.
- **Fail-closed policies and bounded inputs.** Zero values (`Struct{}`,
  `.unset`), oversized IDs/payloads, schema mismatches, sequence regressions,
  duplicate effect keys, invariant breaches, conflicting or uncertain receipts,
  nondeterministic replays, and corrupt journal histories fail closed rather
  than falling back to hidden defaults.
- **Integrity vs cryptographic authentication.** Underlying `storage.journal`
  CRC32C checksums detect accidental corruption and torn writes; they are
  **not** a cryptographic MAC and do not defend against an attacker with write
  access to journal files.
- **Manual-memory safety.** `make lsan` compiles and runs every module test
  suite and example under `-gc none` with ASan, LSan, and UBSan (`0` leaks),
  and `vlint` enforces the schema v2 policy in [`vlint.toml`](../vlint.toml).
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` so V compiler checks do not send compile
  snippets externally. `make bridge-provenance` checks the vendored MIT DRIFT V
  bridge against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.

See the [release checklist](../docs/release.md) and
[governance guide](../docs/governance.md) for repository controls.
