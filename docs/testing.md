# Verification Strategy — `radoxv/state`

Verification separates native unit/boundary/negative/fault tests, mathematical
law suites with independent reference oracles, Linux `-gc none` ASan/LSan/UBSan
sanitizer checks, static policy linting (`vlint`), import DAG and documentation
audits, external `VMODULES` consumer probes, Windows compile/test checks, and
owner-controlled DRIFT behavioural gates.

## Verification Gates

| Command | Scope | Pass criterion |
|---|---|---|
| `make check-imports` (`python3 tools/check_imports.py`) | All production `.v` files across root `state`, `workflow/`, and `examples/` | 0 cycles, 0 bare `workflow` imports, 0 forbidden prefixes; Layer-0 `state` imports ONLY `base.errors` + `memory`; Layer-1 `state.workflow` imports ONLY allow-listed upstream modules |
| `make check-docs` | Version parity, Markdown links, DRIFT contract/case counts, module doc coverage, and README Quick Start | Documentation checks pass and Quick Start compiles under `-W -gc none -check` |
| `make ext-probe` | External `VMODULES` consumer importing `state` and `state.workflow` | Compiles and **executes** cleanly under both default GC and `-gc none` + ASan/LSan/UBSan (0 leaks) |
| `make fmt` | Root `*.v`, `workflow/`, `examples/` | 0 formatting diffs (`v fmt -verify`) |
| `make vet` | Per-file `v vet` across **all** `.v` files including `*_test.v` | 0 diagnostics (empty stdout/stderr) |
| `make test` (`python3 tools/test.py`) | Every `*_test.v` + `examples/**/main.v` (GC default) | All unit, negative, crash-reopen, law, and example suites pass |
| `make coverage` | Native root and workflow tests with Linux V line coverage | Every expected library source file has instrumented points and at least 80% coverage; missing reports fail |
| `make lsan` | Every `*_test.v` and `examples/*/main.v` compiled under `-gc none` with GCC ASan/LSan/UBSan | **0 leaks** (`LSAN_OPTIONS=exitcode=23`), 0 ASan/UBSan/UAF/OOB findings |
| `make lint` | Complete schema v2 policy in `vlint.toml` (`version = 2`, `gc_none = true`, `v_version = "0.5.3"`) | 0 errors and **0 warnings** |
| `make drift-check` | `.drift/` config, `state-api@1` profile, and 5 contracts | `drift check .drift` passes with 0 findings |
| `make drift-gate` | Local development DRIFT gate (`bridge-provenance` + `tools/drift/tests/` + contract mutants) | All 5 contracts have current approval and verified cases; the gate also reports mutation results |
| `make bridge-provenance` | `tools/drift/bridges/drift_v/PROVENANCE.sha256` | All vendored bridge SHA-256 digests match |

## Test Categories Required per Module

Every module ships both focused unit/boundary/negative/fault tests
(`<module>_test.v`) and mathematical law / stateful model tests
(`<module>_laws_test.v`):

1. **Boundary & negative inputs:** zero values (`Machine{}`, `ReceiptLedger{}`,
   `Snapshot{}`, `Run{}`), `.unset` policy enums, `schema_version == 0`,
   sequence gaps/regressions, empty IDs/keys, duplicate effect keys, oversized
   payloads, `u64` timestamp overflow, canceled/expired contexts, and closed
   runs.
2. **Error atomicity & rollback:** reducer failures after emitting effects,
   invariant failures after emitting effects, full dedup/receipt tables,
   invalid snapshot restores, and nondeterministic replay drift must leave live
   state untouched with 0 leaked bytes.
3. **Crash-reopen & fault injection:** file-backed and memory-backed close +
   reopen, torn-tail recovery (`.strict_fail` vs `.truncate_corrupt_tail`),
   mid-log corruption, `io_write_error` after `step_dispatched` under both
   `.mark_uncertain` and `.retry_if_deduplicated`, partial saga compensation
   crash + resume, and checkpoint + compaction + reopen continuity.
4. **Independent reference oracles:** fixed-seed stateful sequences cross-checked
   against plain independent arrays/accumulators, printing the pinned seed on
   failure.
5. **Memory safety (`make lsan`):** 0 leaked heap bytes and clean teardown
   across normal and error/fault paths under `-gc none`.

## Claim Boundaries

- Fixed-seed model tests and fault injection provide fast falsification, not
  formal machine-checked proofs.
- File-backed workflow durability tests verify OS flush calls via
  `storage.journal`; they cannot certify physical power-loss immunity against
  lying storage controllers or external non-idempotent downstream APIs.
- Ordinary CI is not the protected DRIFT release gate; see `docs/governance.md`
  and `docs/evidence.md`.

## ThreadSanitizer (`make tsan` / `make check-ci`)

- `make tsan` compiles and executes `state_test.v receipt_index_test.v workflow/checkpoint_test.v` under `-gc none -cc gcc -fsanitize=thread` (with `setarch "$(uname -m)" -R` and `TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1`) exercising concurrent `spawn` workers with `0` data races.
- `make check-ci` runs `make check` followed by `make tsan` (matching Linux CI `run_tsan: true`).
