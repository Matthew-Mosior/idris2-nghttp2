PACK ?= pack
NODE ?= node
TRANSPORT_WORKERS ?= 1 2 4 8
TRANSPORT_TEST = nghttp2-transport/test/build/exec/nghttp2-transport-test

.PHONY: all nghttp2-async test test-c test-nghttp2-async nghttp2-transport test-nghttp2-transport clean
.PHONY: build-transport-tests test-transport-matrix test-transport-interop benchmark-transport

all:
	cd nghttp2 && $(PACK) build nghttp2.ipkg

nghttp2-async:
	cd nghttp2-async && $(PACK) build nghttp2-async.ipkg

test: test-c
	cd nghttp2 && $(PACK) test nghttp2
	cd nghttp2-async && $(PACK) test nghttp2-async

test-nghttp2-async:
	cd nghttp2-async && $(PACK) test nghttp2-async

nghttp2-transport:
	cd nghttp2-transport && $(PACK) build nghttp2-transport.ipkg

test-nghttp2-transport:
	$(MAKE) -C nghttp2-transport/support test-c
	cd nghttp2-transport && $(PACK) test nghttp2-transport

build-transport-tests:
	cd nghttp2-transport/test && $(PACK) build test.ipkg

test-transport-matrix: build-transport-tests
	@set -e; for workers in $(TRANSPORT_WORKERS); do \
		echo "IDRIS2_ASYNC_THREADS=$$workers"; \
		IDRIS2_ASYNC_THREADS=$$workers "$(TRANSPORT_TEST)"; \
	done

test-transport-interop: build-transport-tests
	$(NODE) nghttp2-transport/test/interop.mjs

benchmark-transport: build-transport-tests
	"$(TRANSPORT_TEST)" --benchmark

test-c:
	$(MAKE) -C nghttp2/support test-c

clean:
	$(MAKE) -C nghttp2/support clean
	rm -rf build
	rm -rf nghttp2/build nghttp2/test/build
	rm -rf nghttp2-async/build nghttp2-async/test/build
	$(MAKE) -C nghttp2-transport/support clean
	rm -rf nghttp2-transport/build nghttp2-transport/test/build

SOAK_CYCLES ?= 10
SOAK_BATCHES ?= 10
TEARDOWN_REPEATS ?= 25
TCP_ROUNDTRIPS ?= 50

.PHONY: soak-transport profile-transport test-transport-teardown test-transport-tcp-repeat test-sanitize
soak-transport: build-transport-tests
	"$(TRANSPORT_TEST)" --soak $(SOAK_CYCLES) $(SOAK_BATCHES)

profile-transport: build-transport-tests
	"$(TRANSPORT_TEST)" --profile

test-transport-teardown: build-transport-tests
	@set -e; status=0; for workers in $(TRANSPORT_WORKERS); do \
	  for mode in --scheduler-only --upstream-scheduler-only; do \
	    IDRIS2_ASYNC_THREADS=$$workers sh nghttp2-transport/test/repeat.sh "$(TRANSPORT_TEST)" $(TEARDOWN_REPEATS) $$mode || status=1; \
	  done; \
	done; exit $$status

test-transport-tcp-repeat: build-transport-tests
	@set -e; for workers in $(TRANSPORT_WORKERS); do \
	  IDRIS2_ASYNC_THREADS=$$workers "$(TRANSPORT_TEST)" --tcp-roundtrips $(TCP_ROUNDTRIPS); \
	done

test-sanitize:
	$(MAKE) -C nghttp2/support test-sanitize
	$(MAKE) -C nghttp2-transport/support test-sanitize

# Release candidate checks are kept separate from the normal package tests.
H2SPEC ?= h2spec
H2SPEC_SPECS ?=
RC_RESULTS ?= build/rc
H2SPEC_STRICT ?= 0
FUZZ_CASES ?= 10000
FUZZ_SEED ?= 1211254362
FRAMING_FUZZ_CASES ?= 10000
ASYNC_TEST = nghttp2-async/test/build/exec/nghttp2-async-test
SOAK_REPEATS ?= 3
SOAK_TIMEOUT_MS ?= 1800000
BENCH_REPEATS ?= 5
NATIVE_BENCH_ROUNDS ?= 16384
BASELINE_SUPPORT ?=
BASELINE_TRANSPORT_TEST ?=
.PHONY: build-async-tests conformance-native conformance-transport fuzz-frames fuzz-frames-sanitize fuzz-messages soak-rc benchmark-compare-native benchmark-compare-transport

build-async-tests:
	cd nghttp2-async/test && $(PACK) build test.ipkg

conformance-native:
	$(MAKE) -C nghttp2/support build-conformance
	H2SPEC="$(H2SPEC)" H2SPEC_STRICT="$(H2SPEC_STRICT)" RC_RESULTS="$(RC_RESULTS)" $(NODE) scripts/conformance.mjs native $(H2SPEC_SPECS)

conformance-transport: build-transport-tests
	H2SPEC="$(H2SPEC)" H2SPEC_STRICT="$(H2SPEC_STRICT)" RC_RESULTS="$(RC_RESULTS)" $(NODE) scripts/conformance.mjs async $(H2SPEC_SPECS)

fuzz-frames:
	$(MAKE) -C nghttp2/support fuzz-frames FUZZ_CASES=$(FUZZ_CASES) FUZZ_SEED=$(FUZZ_SEED)

fuzz-frames-sanitize:
	$(MAKE) -C nghttp2/support fuzz-frames-sanitize FUZZ_CASES=$(FUZZ_CASES) FUZZ_SEED=$(FUZZ_SEED)

fuzz-messages: build-async-tests
	"$(ASYNC_TEST)" --framing-fuzz $(FRAMING_FUZZ_CASES)

SOAK_RC_CYCLES ?= 25
SOAK_RC_BATCHES ?= 20

soak-rc: build-transport-tests
	TRANSPORT_WORKERS="$(TRANSPORT_WORKERS)" SOAK_CYCLES="$(SOAK_RC_CYCLES)" SOAK_BATCHES="$(SOAK_RC_BATCHES)" SOAK_REPEATS="$(SOAK_REPEATS)" TEARDOWN_REPEATS="$(TEARDOWN_REPEATS)" TCP_ROUNDTRIPS="$(TCP_ROUNDTRIPS)" SOAK_TIMEOUT_MS="$(SOAK_TIMEOUT_MS)" RC_RESULTS="$(RC_RESULTS)" $(NODE) scripts/soak-matrix.mjs "$(TRANSPORT_TEST)"

benchmark-compare-native:
	$(MAKE) -C nghttp2/support build-native-benchmark build-baseline-benchmark BASELINE_SUPPORT="$(BASELINE_SUPPORT)"
	BENCH_REPEATS="$(BENCH_REPEATS)" NATIVE_BENCH_ROUNDS="$(NATIVE_BENCH_ROUNDS)" RC_RESULTS="$(RC_RESULTS)" $(NODE) scripts/benchmark-compare.mjs native nghttp2/support/.native/benchmark-baseline nghttp2/support/.native/benchmark

benchmark-compare-transport: build-transport-tests
	@test -n "$(BASELINE_TRANSPORT_TEST)" || { echo "Set BASELINE_TRANSPORT_TEST" >&2; exit 1; }
	TRANSPORT_WORKERS="$(TRANSPORT_WORKERS)" BENCH_REPEATS="$(BENCH_REPEATS)" RC_RESULTS="$(RC_RESULTS)" $(NODE) scripts/benchmark-compare.mjs transport "$(BASELINE_TRANSPORT_TEST)" "$(TRANSPORT_TEST)"
