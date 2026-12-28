PACK ?= pack

.PHONY: all nghttp2-async test test-c test-nghttp2-async nghttp2-transport test-nghttp2-transport clean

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

test-c:
	$(MAKE) -C nghttp2/support test-c

clean:
	$(MAKE) -C nghttp2/support clean
	rm -rf build
	rm -rf nghttp2/build nghttp2/test/build
	rm -rf nghttp2-async/build nghttp2-async/test/build
	$(MAKE) -C nghttp2-transport/support clean
	rm -rf nghttp2-transport/build nghttp2-transport/test/build
