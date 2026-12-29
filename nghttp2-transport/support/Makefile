IDRIS ?= idris2
TARGET = http2-transport-idris
TARGET_VERSION ?= 0.1.0
NGHTTP2_SUPPORT ?= ../../nghttp2/support
OPENSSL_SUPPORT ?= ../../../idris2-openssl/support
OPENSSL_VERSION ?= 0.1.0
CC ?= cc
CFLAGS ?= -O3 -Wall -Wextra -Wpedantic

ifeq ($(shell uname -s),Darwin)
EXT = dylib
SHARED = -dynamiclib
else
EXT = so
SHARED = -shared
endif

LIB = $(TARGET).$(EXT)
APPDIR = ../test/build/exec/nghttp2-transport-test_app

.PHONY: all install test-install test-c clean

all: $(LIB)

$(LIB): http2-transport-idris.c http2-transport-idris.h Makefile
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -fPIC $(SHARED) $< $(LDFLAGS) -o $@

install: all
	mkdir -p "$$($(IDRIS) --libdir)/nghttp2-transport-$(TARGET_VERSION)/lib"
	install $(LIB) "$$($(IDRIS) --libdir)/nghttp2-transport-$(TARGET_VERSION)/lib/"

test-install: all
	$(MAKE) -C "$(NGHTTP2_SUPPORT)" all
	mkdir -p "$(APPDIR)"
	install $(LIB) "$(APPDIR)/"
	install "$(NGHTTP2_SUPPORT)/nghttp2-idris.$(EXT)" "$(APPDIR)/"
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

.native/test: ../test/test.c http2-transport-idris.c http2-transport-idris.h Makefile
	mkdir -p .native
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -I. ../test/test.c http2-transport-idris.c $(LDFLAGS) -o $@

test-c: .native/test
	.native/test

clean:
	rm -rf .native
	rm -f $(TARGET).so $(TARGET).dylib


# Keep instrumented binaries separate from the installed FFI library.
.PHONY: test-sanitize
SANITIZER_FLAGS ?= -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer

.native/test-sanitize: ../test/test.c http2-transport-idris.c http2-transport-idris.h Makefile
	mkdir -p .native
	$(CC) $(CPPFLAGS) $(SANITIZER_FLAGS) -std=c11 -I. ../test/test.c http2-transport-idris.c $(LDFLAGS)  -o $@

test-sanitize: .native/test-sanitize
	.native/test-sanitize
