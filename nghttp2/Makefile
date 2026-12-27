PACK ?= pack

.PHONY: all test test-c clean

all:
	$(PACK) build nghttp2.ipkg

test:
	$(PACK) test nghttp2

test-c:
	$(MAKE) -C support test-c

clean:
	$(MAKE) -C support clean
	rm -rf build test/build
