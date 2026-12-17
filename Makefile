GO_FIXTURES := compat/go-fixtures

.PHONY: check fmt clippy test fixtures golden miri loom compat verify go-fixtures bank fuzz fuzz-seeds bench bench-go

## check: everything CI runs for Rust (format, lint, tests)
check: fmt clippy test

fmt:
	cargo fmt --all --check

clippy:
	cargo clippy --workspace --all-targets -- -D warnings
	cargo clippy --workspace --all-targets --features badger/metrics -- -D warnings

test:
	cargo test --workspace
	cargo test -p badger --features metrics --test metrics

## fixtures: regenerate compat/fixtures with Go Badger v4.9.6.
## Some files contain random IVs, so only regenerate on purpose.
fixtures:
	cd $(GO_FIXTURES) && go run . gen ../fixtures

## golden: regenerate compat/golden (deterministic; must not change unless Go code changed)
golden:
	cd $(GO_FIXTURES) && go run . golden ../golden

## miri: run unit tests under Miri (needs a nightly toolchain with miri)
miri:
	MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test -p badger --lib

## loom: explore skiplist thread interleavings with loom (separate target dir,
## since --cfg loom changes how the crate is built)
loom:
	RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom cargo test -p badger --lib --release skl::loom_tests

## bank: the bank test for longer (Go's default is 3 minutes)
BANK_SECS := 180
bank:
	BADGER_BANK_SECS=$(BANK_SECS) cargo test --release -p badger --test bank -- --nocapture

## bench, bench-go: the same benchmarks for this port and for Go Badger (see
## crates/badger/benches/README.md)
bench:
	cargo bench -p badger --bench badger

bench-go:
	cd $(GO_FIXTURES) && go test -run '^$$' -bench . -benchtime 3s

## fuzz: run every fuzz target at once for FUZZ_SECS seconds each (needs a
## nightly toolchain and `cargo install cargo-fuzz`). Logs go to fuzz/target,
## crashing inputs to fuzz/artifacts.
FUZZ_SECS := 3600
FUZZ_TARGETS := block table vlog manifest
fuzz:
	cargo +nightly fuzz build
	@mkdir -p $(addprefix fuzz/corpus/,$(FUZZ_TARGETS))
	@pids=""; for t in $(FUZZ_TARGETS); do \
		cargo +nightly fuzz run $$t fuzz/corpus/$$t fuzz/seeds/$$t -- \
			-max_total_time=$(FUZZ_SECS) -max_len=8192 -timeout=10 -malloc_limit_mb=300 \
			> fuzz/target/$$t.log 2>&1 & pids="$$pids $$!"; \
	done; \
	for p in $$pids; do wait $$p || failed=1; done; \
	tail -n 1 $(FUZZ_TARGETS:%=fuzz/target/%.log); test -z "$$failed"

## fuzz-seeds: cut the fuzz seeds out of the Go fixtures again
fuzz-seeds:
	cargo test -p badger --lib write_seeds -- --ignored

## compat: build tables and DBs with Rust and check them with Go Badger
COMPAT_OUT := target/compat
compat: go-fixtures
	rm -rf $(COMPAT_OUT)
	BADGER_COMPAT_OUT=$(abspath $(COMPAT_OUT)) cargo test -p badger --test table_compat builds_every
	BADGER_COMPAT_OUT=$(abspath $(COMPAT_OUT)) cargo test -p badger --test write_compat
	BADGER_COMPAT_OUT=$(abspath $(COMPAT_OUT)) cargo test -p badger --test workload
	BADGER_COMPAT_OUT=$(abspath $(COMPAT_OUT)) cargo test -p badger --test backup_compat
	for json in $(COMPAT_OUT)/sst/*.json; do \
		name=$$(basename $$json .json); \
		$(GO_FIXTURES)/go-fixtures verify-sst $(COMPAT_OUT)/sst/$$name/000001.sst $$json || exit 1; \
	done
	for json in $(COMPAT_OUT)/db/*.json; do \
		name=$$(basename $$json .json); \
		$(GO_FIXTURES)/go-fixtures verify $(COMPAT_OUT)/db/$$name $$json || exit 1; \
	done
	for json in $(COMPAT_OUT)/backup/*.json; do \
		name=$$(basename $$json .json); \
		$(GO_FIXTURES)/go-fixtures verify-backup $(COMPAT_OUT)/backup/$$name.bak $$json || exit 1; \
	done

## verify: check a DB with Go Badger, e.g. make verify DB=/tmp/db EXPECTED=/tmp/db.json
verify: go-fixtures
	$(GO_FIXTURES)/go-fixtures verify $(DB) $(EXPECTED)

go-fixtures:
	cd $(GO_FIXTURES) && go build -o go-fixtures .
