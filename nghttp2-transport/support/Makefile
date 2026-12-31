IDRIS ?= idris2
NGHTTP2_SUPPORT ?= ../../nghttp2/support
ASYNC_TRANSPORT_SUPPORT ?= ../../../idris2-async-transport/async-transport/support
ASYNC_TRANSPORT_VERSION ?= 0.1.0
OPENSSL_SUPPORT ?= ../../../idris2-openssl/support
OPENSSL_VERSION ?= 0.1.0

ifeq ($(shell uname -s),Darwin)
EXT = dylib
else
EXT = so
endif

APPDIR = ../test/build/exec/nghttp2-transport-test_app

.PHONY: test-install test-c test-sanitize clean

test-install:
	$(MAKE) -C "$(NGHTTP2_SUPPORT)" all
	mkdir -p "$(APPDIR)"
	install "$(NGHTTP2_SUPPORT)/nghttp2-idris.$(EXT)" "$(APPDIR)/"
	@set -e; \
	libdir="$$($(IDRIS) --libdir)"; \
	lib="$$libdir/async-transport-$(ASYNC_TRANSPORT_VERSION)/lib/async-transport-idris.$(EXT)"; \
	if [ -f "$(ASYNC_TRANSPORT_SUPPORT)/Makefile" ]; then \
		$(MAKE) -C "$(ASYNC_TRANSPORT_SUPPORT)" all; \
		install "$(ASYNC_TRANSPORT_SUPPORT)/async-transport-idris.$(EXT)" "$(APPDIR)/"; \
	elif [ -f "$$lib" ]; then \
		install "$$lib" "$(APPDIR)/"; \
	else \
		echo "Async transport shim not found: $$lib" >&2; \
		echo "Set ASYNC_TRANSPORT_SUPPORT to the async-transport support directory." >&2; \
		exit 1; \
	fi
	@set -e; \
	libdir="$$($(IDRIS) --libdir)"; \
	lib="$$libdir/openssl-$(OPENSSL_VERSION)/lib/openssl-idris.$(EXT)"; \
	if [ -f "$$lib" ]; then \
		install "$$lib" "$(APPDIR)/"; \
	elif [ -f "$(OPENSSL_SUPPORT)/Makefile" ]; then \
		$(MAKE) -C "$(OPENSSL_SUPPORT)" all; \
		install "$(OPENSSL_SUPPORT)/openssl-idris.$(EXT)" "$(APPDIR)/"; \
	else \
		echo "OpenSSL shim not found: $$lib" >&2; \
		echo "Set OPENSSL_SUPPORT to the OpenSSL checkout's support directory." >&2; \
		exit 1; \
	fi

test-c:
	$(MAKE) -C "$(ASYNC_TRANSPORT_SUPPORT)" test-c

test-sanitize:
	$(MAKE) -C "$(ASYNC_TRANSPORT_SUPPORT)" test-sanitize

clean:
	rm -rf .native
	rm -f http2-transport-idris.so http2-transport-idris.dylib
