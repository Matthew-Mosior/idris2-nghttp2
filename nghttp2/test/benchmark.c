/* Isolate serialization cost without socket, scheduler or Chez overhead. */
#define _POSIX_C_SOURCE 200809L
#include "nghttp2-idris.h"
#ifdef NDEBUG
#error "These validation programs require assertions enabled"
#endif
#include <assert.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#define CAP 16384u

static uint64_t now(void)
{
    struct timespec ts;
    assert(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

static uint64_t events(idris_h2_session *s)
{
    uint64_t bytes = 0;
    while (idris_h2_event_kind(s)) {
        if (idris_h2_event_kind(s) == IDRIS_H2_DATA) {
            uint8_t payload[CAP];
            int32_t stream = idris_h2_event_stream(s);
            uint32_t n = idris_h2_event_field(s, 4);
            assert(n <= CAP);
            assert(idris_h2_event_copy(s, 0, payload, sizeof payload) == (int32_t)n);
            for (uint32_t i = 0; i < n; ++i) assert(payload[i] == 37);
            assert(idris_h2_consume(s, stream, n) == 0);
            bytes += n;
        }
        assert(idris_h2_event_pop(s) == 0);
    }
    return bytes;
}

static uint64_t pump(idris_h2_session *from, idris_h2_session *to)
{
    uint8_t wire[CAP];
    uint64_t bytes = 0;
    for (;;) {
        int32_t n = idris_h2_send(from, wire, sizeof wire);
        assert(n >= 0 && (uint32_t)n <= CAP);
        (void)events(from);
        if (!n) return bytes;
        size_t pos = 0;
        while (pos < (size_t)n) {
            int32_t used = idris_h2_receive(to, wire + pos, (size_t)n - pos);
            assert(used > 0 && (size_t)used <= (size_t)n - pos);
            pos += (size_t)used;
            bytes += events(to);
        }
    }
}

int main(int argc, char **argv)
{
    unsigned long rounds = argc > 1 ? strtoul(argv[1], NULL, 10) : 16384;
    if (!rounds || rounds > 1000000 || argc > 2) return EXIT_FAILURE;
    idris_h2_session *c = idris_h2_session_new(0), *s = idris_h2_session_new(1);
    assert(c && s);
    pump(c, s); pump(s, c); pump(c, s);
    assert(idris_h2_header_add(c, ":method", "GET", 0) == 0);
    assert(idris_h2_header_add(c, ":scheme", "http", 0) == 0);
    assert(idris_h2_header_add(c, ":authority", "localhost", 0) == 0);
    assert(idris_h2_header_add(c, ":path", "/", 0) == 0);
    int32_t sid = idris_h2_request(c, 0);
    assert(sid > 0);
    pump(c, s);
    assert(idris_h2_header_add(s, ":status", "200", 0) == 0);
    assert(idris_h2_response(s, sid, 1) == 0);
    pump(s, c);
    uint8_t data[CAP];
    for (size_t i = 0; i < sizeof data; ++i) data[i] = 37;
    uint64_t bytes = 0, before = now();
    for (unsigned long i = 0; i < rounds; ++i) {
        assert(idris_h2_write_data(s, sid, data, sizeof data, 0) == 0);
        bytes += pump(s, c);
        pump(c, s);
    }
    uint64_t elapsed = now() - before;
    assert(bytes == (uint64_t)rounds * CAP && elapsed);
    assert(idris_h2_write_data(s, sid, NULL, 0, 1) == 0);
    pump(s, c);
    idris_h2_session_free(c);
    idris_h2_session_free(s);
    printf("BENCH native payload_bytes=%" PRIu64 " elapsed_ns=%" PRIu64
           " bytes_per_second=%.0f\n", bytes, elapsed, (double)bytes * 1e9 / (double)elapsed);
    return EXIT_SUCCESS;
}
