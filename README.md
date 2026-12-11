# state

[![CI](https://github.com/radoxv/state/actions/workflows/ci.yml/badge.svg)](https://github.com/radoxv/state/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![GitHub Sponsors](https://img.shields.io/badge/Sponsor-rad--ox-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Explicit-lifetime pure deterministic state machines, declarative effects,
idempotent receipts, and journal-backed durable workflow execution for **V**.

- **Pure state core (`import state`):** deterministic typed reducers
  (`transition`, `Machine[S, E]`, `replay`), declarative `Effect` /
  `EffectCollector`, versioned `Snapshot[S]`, and `ReceiptLedger` with zero I/O,
  zero OS/storage imports, and zero hidden threads.
- **Durable workflow execution (`import state.workflow`):** journal-backed
  `Run` reusing `storage.journal` (CRC32C framed append-only log, snapshots,
  prefix crash recovery, compaction), `tasks.resilience.RetryPolicy` (capped
  exponential/linear/fixed backoff with seeded jitter and explicit idempotency
  attestation), `codec` binary framing, persistent timers, and LIFO saga
  compensations.
- **Honest durability & side-effect boundaries:** no workflow engine can promise
  exactly-once execution of external side effects without external idempotent
  receivers. In-flight steps interrupted by crash after `step_dispatched` fail
  closed to `ReceiptStatus.uncertain` / `RunStatus.awaiting_reconciliation`
  under `.mark_uncertain` (requiring explicit `reconcile_step`), or perform
  explicitly attested deduplicated retries under `.retry_if_deduplicated`.
- **Mechanism separated from policy:** zero values and `.unset` enums fail
  closed across every policy (`SequencePolicy`, `DuplicatePolicy`,
  `CapacityPolicy`, `InvariantPolicy`, `UncertainRecoveryPolicy`,
  `RetryMatchPolicy`, `DurabilityMode`, `ChecksumPolicy`, `RecoveryMode`).
- **Dual memory mode (GC default & `-gc none`):** designed and gated for **0
  leaks** under GCC ASan/LSan/UBSan (`make lsan`) and **0 static diagnostics**
  under `vlint` (`make lint`).
- **Strictly acyclic Phase-07 DAG:** depends exclusively on
  [`radoxv/base`](https://github.com/radoxv/base),
  [`radoxv/storage`](https://github.com/radoxv/storage), and
  [`radoxv/tasks`](https://github.com/radoxv/tasks) (plus their pinned
  transitive lower layers [`radoxv/collections`](https://github.com/radoxv/collections),
  [`radoxv/memory`](https://github.com/radoxv/memory),
  [`radoxv/kernels`](https://github.com/radoxv/kernels), and
  [`radoxv/codec`](https://github.com/radoxv/codec)), audited by
  `python3 tools/check_imports.py`.

## Installation

Add `state` and its pinned Phase-01..03 runtime dependencies (see exact tags in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml)) to your `v.mod`:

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

## Quick Start

Drive a pure state `Machine` that emits a declarative `Effect`, execute it
durably through `state.workflow.Run`, simulate a reopen from persisted journal
bytes, and observe deterministic replay without re-executing the side effect
under `-gc none`.

```v
module main

import base.clock
import base.context as bctx
import base.errors
import state
import state.workflow
import storage.journal

struct OrderState {
	total_cents i64
	charged     bool
}

fn reduce_order(cur &OrderState, ev &state.Event[i64], mut fx state.EffectCollector, _ voidptr) !OrderState {
	if ev.payload <= 0 {
		return errors.new_literal(state.err_transition_rejected, .conflict, 'amount must be positive')
	}
	payload := [u8(`c`), `h`, `g`]
	defer {
		unsafe { payload.free() }
	}
	_ = fx.emit(state.EffectSpec{
		kind:            .command
		target:          'charge_card'
		idempotency_key: 'ord-1-charge'
		payload:         payload
	})!
	return OrderState{
		total_cents: cur.total_cents + ev.payload
		charged:     true
	}
}

fn check_order_invariant(s &OrderState, _ voidptr) ! {
	if s.total_cents < 0 {
		return errors.new_literal(state.err_invariant_violated, .conflict, 'negative order total')
	}
}

fn charge_step(mut ctx bctx.Context, att workflow.StepAttempt, ud voidptr) !workflow.StepResult {
	ctx.check()!
	assert att.step_name == 'charge_card' && att.idempotency_key == 'ord-1-charge'
	unsafe {
		mut calls := &int(ud)
		*calls = *calls + 1
	}
	return workflow.step_result_from_bytes(att.input)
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
		meta:    state.EventMeta{
			seq:            1
			schema_version: 1
			event_id:       'ev-order-1'
		}
		payload: 2500
	})!
	defer {
		tr.destroy()
	}
	assert tr.state.total_cents == 2500 && tr.effect_count() == 1

	mut clk := clock.new_manual_clock(clock.now_utc(), 1_000_000)!
	defer {
		clk.destroy()
	}
	mono_clk := clk.monotonic_source()!
	cfg := workflow.RunConfig{
		run_id:            'run-order-1'
		workflow_name:     'order_checkout'
		schema_version:    1
		clock_epoch:       1
		uncertain_policy:  .mark_uncertain
		clock:             mono_clk
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
		max_steps:         16
		max_timers:        16
		max_compensations: 16
		max_id_bytes:      64
		max_payload_bytes: 512
	}

	mut calls := 0
	mut ctx := bctx.background()
	eff := tr.effect_at(0)!
	opts := workflow.EffectApplyOptions{
		idempotency: .deduplicated_key
		retry_match: .never_retry
		step_fn:     charge_step
		user_data:   voidptr(&calls)
	}
	mut wf := workflow.start_memory(cfg)!
	defer {
		wf.destroy()
	}
	mut out1 := wf.apply_effect(mut ctx, eff, opts)!
	defer {
		out1.destroy()
	}
	assert out1.disposition == .executed && calls == 1

	raw_len := int(wf.journal_size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	n := wf.copy_journal_bytes_into(mut raw)!

	mut resumed := workflow.resume_memory_from_bytes(raw[..n], cfg)!
	defer {
		resumed.destroy()
	}
	mut out2 := resumed.apply_effect(mut ctx, eff, opts)!
	defer {
		out2.destroy()
	}
	assert out2.disposition == .replayed && out2.replayed && calls == 1
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('state quick start failed')
		exit(1)
	}
}
```

See the [runnable example](examples/basic/main.v) covering pure state machines,
snapshot-replay equivalence, receipt reconciliation, durable workflow steps,
retries with persistent backoff timers, crash-after-dispatch reconciliation,
and LIFO saga compensation.

## Modules

| Module | Import | V6 Surface | Use it for |
| --- | --- | --- | --- |
| [State](docs/modules/state.md) | `import state` | `state` (P1) | Pure deterministic `transition[S, E]`, `Machine[S, E]`, `Event[E]`, declarative `Effect`/`EffectCollector`, `Snapshot[S]`, `replay[S, E]`, and `ReceiptLedger` (0 I/O) |
| [Workflow](docs/modules/workflow.md) | `import state.workflow` | `workflow` (P1) | Journal-backed durable `Run`, idempotent `execute_step`, `tasks.resilience.RetryPolicy` backoff, persistent timers, crash-recovery reconciliation, LIFO saga compensation, checkpoints & compaction |

## Honest Guarantees & Claim Boundaries

- **Pure reducer discipline (`state`):** `state` imports only `base.errors` and
  `memory` and performs zero I/O itself; V does not statically enforce callback
  purity, so caller-supplied `ReducerFn` and `InvariantFn` must refrain from
  performing side effects or reading non-deterministic external clocks.
- **No magic exactly-once (`state.workflow`):** external side effects cannot be
  made atomic with a local journal commit. Writing `step_dispatched` before
  invoking `StepFn` detects crashes in flight: `.mark_uncertain` fails closed
  into `.awaiting_reconciliation` until explicit `reconcile_step`, while
  `.retry_if_deduplicated` performs honest at-least-once retries under an
  explicitly attested `idempotency_key`.
- **Durability tiers:** persistence guarantees inherit `storage.journal`
  (`DurabilityMode`: `.memory_only`, `.buffered_write`, `.fsync_data`,
  `.fsync_full`). `append` under `.buffered_write` never silently implies
  `fsync`, and OS sync barriers cannot protect against volatile disk write-back
  caches outside kernel control.

## Documentation

- [Architecture and acyclic DAG](docs/architecture.md) · [API design](docs/api-design.md)
- [Ownership, lifetime (`-gc none`), and error atomicity](docs/ownership-lifetime.md) · [Mathematical laws](docs/laws.md)
- [DRIFT contracts](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md)
- [Release checklist](docs/release.md)

## Verification & Development

Pinned toolchain baselines live in machine-readable files: compiler version in
[`.v-version`](.v-version) and [`tools/v-commit`](tools/v-commit), static
analysis policy in [`vlint.toml`](vlint.toml), pinned runtime dependencies in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml), and DRIFT pins in
[`tools/drift/cli-version`](tools/drift/cli-version) and
[`tools/drift/revision`](tools/drift/revision) (4 contracts / 30 cases).

Install the pinned runtime dependencies into `~/.vmodules/` or check them out
as sibling directories (`base`, `collections`, `memory`, `kernels`, `codec`,
`tasks`, `storage`).

```sh
export V_C_ERROR_BUG_REPORT_DISABLED=1
make check   # imports, docs and Quick Start, external probe, fmt, vet, tests,
             # ASan/LSan/UBSan, lint, DRIFT with mutants, bridge provenance
make package # reproducible source archive and SHA256SUMS in .build/dist
```

[Organization CI](https://github.com/radoxv/.github) runs documentation checks,
native Linux and Windows tests, and Linux sanitizer, external-probe, and
`vlint` checks under a single `ci-gate`. The local DRIFT gate is separate from
ordinary CI; see [docs/governance.md](docs/governance.md) and
[docs/evidence.md](docs/evidence.md).

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT License ([`LICENSE`](LICENSE)).
