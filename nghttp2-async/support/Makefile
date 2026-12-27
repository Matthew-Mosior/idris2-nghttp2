TARGET = nghttp2-idris
NGHTTP2_SUPPORT ?= ../../nghttp2/support

UNAME := $(shell uname -s)

ifeq ($(UNAME),Darwin)
EXT = dylib
else
EXT = so
endif

LIB = $(TARGET).$(EXT)
APPDIR = ../test/build/exec/nghttp2-async-test_app

.PHONY: all test-install

all: test-install

test-install:
	$(MAKE) -C "$(NGHTTP2_SUPPORT)" all
	mkdir -p "$(APPDIR)"
	install "$(NGHTTP2_SUPPORT)/$(LIB)" "$(APPDIR)/"
