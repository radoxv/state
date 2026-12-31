# state

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/state/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/state/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Pure deterministic state machines, declarative effects, receipt ledgers, and
journal-backed step workflows for V.

- **I/O-free state core (`import state`):** typed reducers (`Machine[S, E]`, `transition`, `replay`), declarative effects, versioned snapshots, receipt ledgers, and [reversible quarantine with explicit TTL-based purge](docs/modules/state.md#quarantine-and-deferred-purge).
- **Crash-recoverable workflows (`import state.workflow`):** journaled `Run` over `storage.journal` with `tasks.resilience.RetryPolicy` backoff, persistent timers, crash-in-flight reconciliation, and LIFO saga compensation.
- **GC and `-gc none`:** owning machines, transitions, and workflow runs release resources via `destroy()`; Linux CI checks 0 leaks under ASan/LSan/UBSan.

## Installation

Add `state` and its dependencies to your `v.mod` (exact tested refs live in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

```v
Module {
	name: 'my_app'
	version: '0.1.0'
	dependencies: [
		'https://github.com/radoxv/state',
		'https://github.com/radoxv/storage',
		'https://github.com/radoxv/tasks',
		'https://github.com/radoxv/codec',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/base',
	]
}
```

For verified multi-module installation from pinned release tarballs, see the
[organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/main/ecosystem/versions.json)
and [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/main/tools/bootstrap_vmodules.py)).

## Quick Start

Step a pure state `Machine` that enforces an invariant and emits a declarative
idempotent `Effect`:

```v
module main

import base.errors
import state

struct OrderState {
	total_cents i64
	charged     bool
}

fn reduce_order(cur &OrderState, ev &state.Event[i64], mut fx state.EffectCollector, _ voidptr) !OrderState {
	if ev.payload <= 0 {
		return errors.new_literal(state.err_transition_rejected, .conflict, 'amount must be positive')
	}
	_ = fx.emit(state.EffectSpec{
		kind:            .command
		target:          'charge_card'
		idempotency_key: 'ord-1-charge'
		payload:         'chg'.bytes()
	})!
	return OrderState{ total_cents: cur.total_cents + ev.payload, charged: true }
}

fn check_order_invariant(s &OrderState, _ voidptr) ! {
	if s.total_cents < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative order total')
	}
}

fn run() ! {
	mut m := state.new_machine[OrderState, i64](OrderState{}, state.MachineConfig{
		schema_version:             1
		sequence_policy:            .strict_contiguous
		duplicate_policy:           .ignore_idempotent
		dedup_capacity_policy:      .reject_when_full
		invariant_policy:           .required
		max_dedup_ids:              16
		max_effects_per_transition: 4
		max_id_bytes:               64
		max_effect_payload_bytes:   256
	}, reduce_order, check_order_invariant, unsafe { nil })!
	defer {
		m.destroy()
	}

	mut tr := m.step(state.Event[i64]{
		meta:    state.EventMeta{ seq: 1, schema_version: 1, event_id: 'ev-order-1' }
		payload: 2500
	})!
	defer {
		tr.destroy()
	}
	assert tr.state.total_cents == 2500 && tr.effect_count() == 1
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('state quick start failed')
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for durable workflow
replay from journal bytes, persistent backoff timers, crash-after-dispatch
reconciliation, and LIFO saga compensation (verified leak-free with `make lsan`).

## Modules

| Module | Import | Summary |
| :--- | :--- | :--- |
| [State](docs/modules/state.md) | `import state` | Pure `transition[S, E]`, `Machine[S, E]`, `Event[E]`, `Effect`/`EffectCollector`, `Snapshot[S]`, `replay`, `ReceiptLedger`, `QuarantineLedger` |
| [Workflow](docs/modules/workflow.md) | `import state.workflow` | Journaled `Run`, `execute_step`, `RetryPolicy` backoff, persistent timers, crash reconciliation, LIFO compensations, opt-in adaptive cost-based checkpointing |

## Scope & Limits

- **Callback purity:** root `state` performs no I/O, but V does not statically check callback purity; `ReducerFn` and `InvariantFn` must avoid side effects and wall-clock reads.
- **No magic exactly-once:** external side effects cannot commit atomically with a local journal. A crash after `step_dispatched` transitions to `.uncertain` / `.awaiting_reconciliation` under `.mark_uncertain` (until `reconcile_step`), or performs attested retries under `.retry_if_deduplicated`.
- **Durability inherits `storage.journal`:** `.buffered_write` is not `fsync`ed, and OS flush barriers cannot override volatile disk caches.
- **Quarantine receipt persistence is caller-owned:** `QuarantineLedger` records receipts in memory; explicit purge invokes caller code and cannot roll back external side effects.

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership & Lifetime (`-gc none`)](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (5 contracts / 41
cases). Install dependencies in `~/.vmodules` or as sibling
checkouts.

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check   # full local verification gate
make package                                  # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

`make check-imports`, `make check-docs`, `make ext-probe`, `make fmt`, `make vet`, `make test`, `make coverage`, `make lsan`, `make tsan`, `make restart-check`, `make check-ci`, `make lint`, `make drift-check`, `make drift-gate`, and `make bridge-provenance`.

</details>

Shared CI in [`radoxv/.github`](https://github.com/radoxv/.github) runs docs
checks, native Linux/Windows tests, Linux ASan/LSan/UBSan checks and per-file line coverage, `vlint`, and
DRIFT schema validation. The mutation-backed DRIFT gate runs locally and on
protected releases.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
