IDRIS ?= idris2
TARGET = nghttp2-idris
TARGET_VERSION ?= 0.1.0
CC ?= cc
PKG_CONFIG ?= pkg-config
CFLAGS ?= -O3 -Wall -Wextra -Wpedantic

UNAME := $(shell uname -s)

ifeq ($(UNAME),Darwin)
EXT = dylib
SHARED = -dynamiclib
BREW_PREFIX := $(shell brew --prefix libnghttp2 2>/dev/null)
ifneq ($(strip $(BREW_PREFIX)),)
export PKG_CONFIG_PATH := $(BREW_PREFIX)/lib/pkgconfig:$(PKG_CONFIG_PATH)
endif
else
EXT = so
SHARED = -shared
endif

NGHTTP2_CFLAGS = $(shell $(PKG_CONFIG) --cflags libnghttp2)
NGHTTP2_LIBS = $(shell $(PKG_CONFIG) --libs libnghttp2)

CPPFLAGS += $(NGHTTP2_CFLAGS)
LDLIBS += $(NGHTTP2_LIBS)

LIB = $(TARGET).$(EXT)

.PHONY: all check-version install test-install clean test-c

all: $(LIB)

check-version:
	@$(PKG_CONFIG) --atleast-version=1.64.0 libnghttp2 || { \
		echo "libnghttp2 >= 1.64.0 required (check PKG_CONFIG_PATH)" >&2; exit 1; }
	@echo "Using nghttp2 $$($(PKG_CONFIG) --modversion libnghttp2)"
	@echo "nghttp2 CFLAGS: $(NGHTTP2_CFLAGS)"
	@echo "nghttp2 LIBS:   $(NGHTTP2_LIBS)"

$(LIB): nghttp2-idris.c nghttp2-idris.h Makefile | check-version
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -fPIC $(SHARED) $< $(LDFLAGS) $(LDLIBS) -o $@

install: all
	mkdir -p "$$($(IDRIS) --libdir)/nghttp2-$(TARGET_VERSION)/lib"
	install $(LIB) "$$($(IDRIS) --libdir)/nghttp2-$(TARGET_VERSION)/lib/"

test-install: all
	mkdir -p ../test/build/exec/nghttp2-test_app
	install $(LIB) ../test/build/exec/nghttp2-test_app/

.native/test: ../test/test.c nghttp2-idris.c nghttp2-idris.h Makefile | check-version
	mkdir -p .native
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -I. ../test/test.c nghttp2-idris.c $(LDFLAGS) $(LDLIBS) -o $@

test-c: .native/test
	.native/test

clean:
	rm -rf .native $(TARGET).so $(TARGET).dylib


# Keep instrumented binaries separate from the installed FFI library.
.PHONY: test-sanitize
SANITIZER_FLAGS ?= -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer

.native/test-sanitize: ../test/test.c nghttp2-idris.c nghttp2-idris.h Makefile | check-version
	mkdir -p .native
	$(CC) $(CPPFLAGS) $(SANITIZER_FLAGS) -std=c11 -I. ../test/test.c nghttp2-idris.c $(LDFLAGS) $(LDLIBS) -o $@

test-sanitize: .native/test-sanitize
	.native/test-sanitize
