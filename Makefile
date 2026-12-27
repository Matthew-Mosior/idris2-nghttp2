.PHONY: all nghttp2-async test test-c test-nghttp2-async clean

all:
	$(MAKE) -C nghttp2 all

nghttp2-async:
	$(MAKE) -C nghttp2-async all

test: test-c
	$(MAKE) -C nghttp2 test
	$(MAKE) -C nghttp2-async test

test-nghttp2-async:
	$(MAKE) -C nghttp2-async test

test-c:
	$(MAKE) -C nghttp2 test-c

clean:
	$(MAKE) -C nghttp2 clean
	$(MAKE) -C nghttp2-async clean
	rm -rf build
