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
