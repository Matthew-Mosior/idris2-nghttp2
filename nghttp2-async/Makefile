PACK ?= pack

.PHONY: all test clean

all:
	$(PACK) build nghttp2-async.ipkg

test:
	$(PACK) test nghttp2-async

clean:
	rm -rf build test/build
