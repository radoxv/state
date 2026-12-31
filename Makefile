SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export V_C_ERROR_BUG_REPORT_DISABLED := 1

# Verified compiler baseline is pinned in .v-version and tools/v-commit.
# If bootstrapping a local compiler archive under .toolchain/v, verify its
# SHA-256 before extraction and remove .toolchain/v/AGENTS.md after unzipping.
V ?= $(or $(wildcard .toolchain/v/v),$(shell command -v v))
VLINT ?= $(shell command -v vlint)
DRIFT ?= $(shell command -v drift)
VERSION := $(shell sed -n "s/^[[:space:]]*version: '\(.*\)'[[:space:]]*$$/\1/p" v.mod)
EPOCH := $(shell git log -1 --format=%ct 2>/dev/null || date +%s)
OUT ?= .build/dist
BIN ?=
MODULE_DIRS := workflow
FMT_TARGETS := $(wildcard *.v) $(MODULE_DIRS) examples
COVERAGE_FILES := state.v machine.v receipt.v quarantine.v workflow/workflow.v \
	workflow/checkpoint.v workflow/codec.v workflow/durable.v
VMOD_ROOT := $(CURDIR)/.build/vmodules
VMODULES_PATH := $(VMOD_ROOT):$(shell dirname '$(CURDIR)'):$(HOME)/.vmodules

.PHONY: vmod-shim test coverage fmt vet lsan tsan check-ci lint check-imports check-docs ext-probe restart-check drift-check drift-gate bridge-provenance check package clean

vmod-shim:
	@mkdir -p '$(VMOD_ROOT)'
	@ln -sfn '$(CURDIR)' '$(VMOD_ROOT)/state'

test: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py

coverage: vmod-shim
	rm -rf -- .build/cover
	mkdir -p .build/cover
	VMODULES='$(VMODULES_PATH)' '$(V)' -coverage .build/cover test $(wildcard *_test.v) $(MODULE_DIRS)
	'$(V)' cover --json .build/cover/report.json .build/cover
	@expected=(); for file in $(COVERAGE_FILES); do \
		path=$$(realpath -e -- "$$file"); expected+=(--expect "$$path"); \
	done; python3 tools/check_v_coverage.py .build/cover/report.json --fail-under 80 "$${expected[@]}"

fmt:
	'$(V)' fmt -verify $(FMT_TARGETS)

vet: vmod-shim
	@mapfile -t v_files < <(find . -maxdepth 3 -name '*.v' ! -path './.build/*' ! -path './.vendor/*' ! -path './.toolchain/*' ! -path './tools/drift/*' | sed 's|^\./||' | sort); \
	for f in "$${v_files[@]}"; do \
		out=$$(VMODULES='$(VMODULES_PATH)' '$(V)' vet "$$f" 2>&1); \
		if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi; \
	done

# Compile and run every module test binary AND public example directly under
# -gc none + ASan/LSan/UBSan to verify 0 leaks without instrumenting vtest.
lsan: vmod-shim
	@mkdir -p .build/lsan
	@mapfile -t test_files < <(find . -maxdepth 2 \( -name '*_test.v' \) ! -path './tools/*' ! -path './.build/*' ! -path './.vendor/*' | sed 's|^\./||' | sort); \
	if [ "$${#test_files[@]}" -eq 0 ]; then echo "no *_test.v files found" >&2; exit 1; fi; \
	for f in "$${test_files[@]}"; do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/lsan/$$slug"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$f"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out"; \
	done
	@shopt -s nullglob; examples=(examples/*/main.v); \
	if [ "$${#examples[@]}" -eq 0 ]; then echo "no examples/*/main.v files found" >&2; exit 1; fi; \
	for f in "$${examples[@]}"; do \
		dir="$${f%/main.v}"; \
		out=".build/lsan/$${dir//\//_}"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$dir"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out" >/dev/null; \
	done


TSAN_TESTS := state_test.v receipt_index_test.v workflow/checkpoint_test.v

tsan: vmod-shim
	@mkdir -p .build/tsan
	@for f in $(TSAN_TESTS); do \
		slug="$${f%.v}"; \
		out=".build/tsan/$${slug//\//_}"; \
		echo "[tsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O1 -g -fno-omit-frame-pointer -fsanitize=thread' -o "$$out" "$$f"; \
		TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 setarch "$$(uname -m)" -R "$$out"; \
	done

# Verify external VMODULES consumer can import state + state.workflow,
# compile cleanly, AND execute cleanly under both default GC and -gc none + ASan/LSan/UBSan.
ext-probe: vmod-shim
	@tmp='$(CURDIR)/.build/ext-probe.'$$$$; mkdir "$$tmp"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	printf 'module main\nimport base.clock\nimport base.context as bctx\nimport base.errors\nimport state\nimport state.workflow\nimport storage.journal\nstruct ProbeState {\n\tcount int\n}\nfn probe_reduce(cur &ProbeState, ev &state.Event[int], mut fx state.EffectCollector, _ voidptr) !ProbeState {\n\tpayload := [u8(`o`), `k`]\n\tdefer { unsafe { payload.free() } }\n\t_ = fx.emit(state.EffectSpec{\n\t\tkind:            .command\n\t\ttarget:          "notify"\n\t\tidempotency_key: "eff-1"\n\t\tpayload:         payload\n\t})!\n\treturn ProbeState{\n\t\tcount: cur.count + ev.payload\n\t}\n}\nfn probe_step(mut ctx bctx.Context, att workflow.StepAttempt, _ voidptr) !workflow.StepResult {\n\tctx.check()!\n\tassert att.step_name == "notify" && att.idempotency_key == "eff-1"\n\treturn workflow.step_result_from_bytes(att.input)\n}\nfn run_probe() ! {\n\tassert state.version == "0.3.0"\n\tmut m := state.new_machine[ProbeState, int](ProbeState{ count: 0 }, state.MachineConfig{\n\t\tschema_version:             1\n\t\tsequence_policy:            .strict_contiguous\n\t\tduplicate_policy:           .ignore_idempotent\n\t\tdedup_capacity_policy:      .reject_when_full\n\t\tinvariant_policy:           .none\n\t\tmax_dedup_ids:              8\n\t\tmax_effects_per_transition: 4\n\t\tmax_id_bytes:               64\n\t\tmax_effect_payload_bytes:   256\n\t}, probe_reduce, unsafe { nil }, unsafe { nil })!\n\tdefer { m.destroy() }\n\tmut tr := m.step(state.Event[int]{\n\t\tmeta:    state.EventMeta{ seq: 1, schema_version: 1, event_id: "ev-1" }\n\t\tpayload: 5\n\t})!\n\tdefer { tr.destroy() }\n\tassert tr.state.count == 5 && tr.effect_count() == 1\n\tmut clk := clock.new_manual_clock(clock.now_utc(), 1000)!\n\tdefer { clk.destroy() }\n\tmono_clk := clk.monotonic_source()!\n\tmut run := workflow.start_memory(workflow.RunConfig{\n\t\trun_id:            "run-1"\n\t\tworkflow_name:     "probe"\n\t\tschema_version:    1\n\t\tclock_epoch:       1\n\t\tuncertain_policy:  .mark_uncertain\n\t\tclock:             mono_clk\n\t\tjournal:           journal.JournalConfig{\n\t\t\tdurability:       .memory_only\n\t\t\tchecksum:         .crc32c\n\t\t\trecovery:         .strict_fail\n\t\t\tmax_record_bytes: 4096\n\t\t\tmax_total_bytes:  65536\n\t\t}\n\t\tmax_steps:         8\n\t\tmax_timers:        8\n\t\tmax_compensations: 8\n\t\tmax_id_bytes:      64\n\t\tmax_payload_bytes: 512\n\t})!\n\tdefer { run.destroy() }\n\tmut ctx := bctx.background()\n\teff := tr.effect_at(0)!\n\tmut out := run.apply_effect(mut ctx, eff, workflow.EffectApplyOptions{\n\t\tidempotency: .deduplicated_key\n\t\tretry_match: .never_retry\n\t\tstep_fn:     probe_step\n\t})!\n\tdefer { out.destroy() }\n\tassert out.disposition == .executed && out.payload_view().len == 2 && out.checkpoint.status == .not_needed\n\tmut run_ad := workflow.start_memory(workflow.RunConfig{\n\t\trun_id:            "run-ad"\n\t\tworkflow_name:     "probe-ad"\n\t\tschema_version:    1\n\t\tclock_epoch:       1\n\t\tuncertain_policy:  .mark_uncertain\n\t\tclock:             mono_clk\n\t\tjournal:           journal.JournalConfig{\n\t\t\tdurability:       .memory_only\n\t\t\tchecksum:         .crc32c\n\t\t\trecovery:         .strict_fail\n\t\t\tmax_record_bytes: 4096\n\t\t\tmax_total_bytes:  65536\n\t\t}\n\t\tcheckpoint:        workflow.CheckpointConfig{\n\t\t\tpolicy:                   .adaptive_cost\n\t\t\tcompact_after_checkpoint: true\n\t\t\tcost_ratio_bps:           10000\n\t\t\trecord_overhead_bytes:    256\n\t\t\tmin_records_between:      2\n\t\t}\n\t\tmax_steps:         8\n\t\tmax_timers:        8\n\t\tmax_compensations: 8\n\t\tmax_id_bytes:      64\n\t\tmax_payload_bytes: 512\n\t})!\n\tdefer { run_ad.destroy() }\n\tmut out_ad := run_ad.apply_effect(mut ctx, eff, workflow.EffectApplyOptions{\n\t\tidempotency: .deduplicated_key\n\t\tretry_match: .never_retry\n\t\tstep_fn:     probe_step\n\t})!\n\tdefer { out_ad.destroy() }\n\tassert out_ad.disposition == .executed && out_ad.checkpoint.status == .checkpointed_and_compacted\n\tassert run_ad.checkpoint_stats().checkpoints_completed == 1\n\t_ = run_ad.maybe_checkpoint()!\n}\nfn main() {\n\trun_probe() or {\n\t\terrors.destroy_error(err)\n\t\texit(1)\n\t}\n}\n' > "$$tmp/ext_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -o "$$tmp/ext_gc" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_gc"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$tmp/ext_lsan" "$$tmp/ext_probe.v"; \
	ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$tmp/ext_lsan"

lint:
	'$(VLINT)' check-config --config vlint.toml .
	'$(VLINT)' --config vlint.toml --fail-on-warn --check-suppressions .

check-imports:
	python3 tools/check_imports.py

check-docs: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/check_docs.py --check-snippets

restart-check: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/restart_check/driver.py

drift-check:
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	'$(DRIFT)' check .drift

drift-gate: bridge-provenance vmod-shim
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	@rm -rf .build/events .build/mut-events .build/resolved
	@mkdir -p .build/resolved .build/events .build/mut-events
	'$(DRIFT)' show .drift/contracts --as json --out .build/resolved >/dev/null
	'$(DRIFT)' mutants .drift/contracts --out .build/mutants.json >/dev/null
	VJOBS=1 VMODULES='$(VMODULES_PATH):$(CURDIR)/tools/drift/bridges' DRIFT_CLI='$(DRIFT)' \
		DRIFT_RESOLVED=.build/resolved DRIFT_EVENTS=.build/events \
		DRIFT_MUTANTS=.build/mutants.json DRIFT_MUTATION_EVENTS=.build/mut-events \
		'$(V)' -W -gc none test tools/drift/tests
	'$(DRIFT)' gate .drift/contracts --events .build/events \
		--mutants .build/mutants.json --mutation-events .build/mut-events --explain

bridge-provenance:
	sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256

check: check-imports check-docs ext-probe fmt vet test lsan lint drift-check drift-gate bridge-provenance

check-ci: check tsan coverage

package:
	tools/package.sh state '$(VERSION)' '$(EPOCH)' '$(OUT)' $(if $(BIN),'$(BIN)')

clean:
	rm -rf .build dist
