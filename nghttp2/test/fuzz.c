/* Deterministic, bounded malformed-frame fuzzing of the actual native shim.
 * Every case creates and retires its own session. No network is needed. */
#include "nghttp2-idris.h"
#ifdef NDEBUG
#error "These validation programs require assertions enabled"
#endif
#include <assert.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CAP 16384u
#define CASE_BYTES 512u
#define MAX_STEPS 8192u

static uint32_t random32(uint32_t *state)
{
    *state = *state * UINT32_C(1664525) + UINT32_C(1013904223);
    return *state;
}

/* Exercise event ownership even on a poisoned session. */
static void drain(idris_h2_session *s)
{
    unsigned count = 0;
    while (idris_h2_event_kind(s)) {
        assert(++count <= 4096);
        for (int32_t part = 0; part < 2; ++part) {
            uint32_t n = idris_h2_event_field(s, 4 + part);
            assert(n <= 1024u * 1024u);
            uint8_t *p = malloc(n ? n : 1);
            assert(p);
            if (n) assert(idris_h2_event_copy(s, part, p, n - 1) == IDRIS_H2_INVALID);
            assert(idris_h2_event_copy(s, part, p, n) == (int32_t)n);
            free(p);
        }
        assert(idris_h2_event_pop(s) == 0);
    }
}

/* Serialize all available output, checking progress and output bounds. */
static int flush(idris_h2_session *s, uint32_t *rng)
{
    uint8_t out[CAP];
    for (unsigned i = 0; i < MAX_STEPS; ++i) {
        uint32_t cap = 1 + random32(rng) % CAP;
        int32_t n = idris_h2_send(s, out, cap);
        drain(s);
        if (n <= 0) return n;
        assert((uint32_t)n <= cap);
    }
    assert(!"serialization did not quiesce");
    return -1;
}

/* Deliver adversarial input with randomized fragmentation, including 1 byte. */
static int feed(idris_h2_session *s, const uint8_t *bytes, size_t len, uint32_t *rng)
{
    for (size_t pos = 0; pos < len;) {
        size_t n = 1 + random32(rng) % 37;
        if (n > len - pos) n = len - pos;
        int32_t used = idris_h2_receive(s, bytes + pos, n);
        drain(s);
        if (used < 0) return used;
        assert(used > 0 && (size_t)used <= n);
        pos += (size_t)used;
        if (flush(s, rng) < 0) return -1;
    }
    return 0;
}

/* Construct an HTTP/2 frame with controlled header and payload mutation. */
static size_t frame(uint8_t *out, uint32_t *rng, unsigned i)
{
    static const uint8_t types[] = {0,1,2,3,4,5,6,7,8,9,255};
    size_t n = random32(rng) % 64;
    uint32_t declared = (uint32_t)n;
    if (i % 5 == 0) declared += random32(rng) % 65536;
    if (i % 17 == 0) declared = 0xffffff;
    out[0] = (uint8_t)(declared >> 16);
    out[1] = (uint8_t)(declared >> 8);
    out[2] = (uint8_t)declared;
    out[3] = types[i % (sizeof types)];
    out[4] = (uint8_t)(random32(rng) >> 24);
    uint32_t sid = i % 3 == 0 ? 0 : i % 3 == 1 ? 1 : random32(rng);
    out[5] = (uint8_t)(sid >> 24);
    out[6] = (uint8_t)(sid >> 16);
    out[7] = (uint8_t)(sid >> 8);
    out[8] = (uint8_t)sid;
    for (size_t j = 0; j < n; ++j) out[9 + j] = (uint8_t)(random32(rng) >> 24);
    return 9 + n;
}

static void one_case(uint32_t *rng, unsigned i)
{
    static const uint8_t preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    static const uint8_t settings[] = {0,0,0,4,0,0,0,0,0};
    /* GET /, http, :authority localhost, END_HEADERS without END_STREAM. */
    static const uint8_t request[] = {0,0,14,1,4,0,0,0,1,
        0x82,0x86,0x84,0x01,9,'l','o','c','a','l','h','o','s','t'};
    int server = (int)(i & 1);
    idris_h2_session *s = idris_h2_session_new(server);
    assert(s);
    assert(flush(s, rng) == 0);
    if (server && i % 7 != 0)
        assert(feed(s, preface, sizeof preface - 1, rng) == 0);
    if (!server || i % 7 != 0) {
        assert(feed(s, settings, sizeof settings, rng) == 0);
        if (server && i % 3 == 1)
            assert(feed(s, request, sizeof request, rng) == 0);
    }
    uint8_t payload[CASE_BYTES];
    size_t len = 0;
    if (i % 11 == 0) {
        len = random32(rng) % sizeof payload;
        for (size_t j = 0; j < len; ++j)
            payload[j] = (uint8_t)(random32(rng) >> 24);
    } else {
        for (unsigned j = 0; j < 6; ++j)
            len += frame(payload + len, rng, i + j);
    }
    (void)feed(s, payload, len, rng);
    drain(s);
    idris_h2_session_free(s);
}

/* Verify the actual GOAWAY code after a decreasing peer stream ID.
 * An earlier valid response may have already produced wire DATA. */
static int stream_id_regression(void)
{
    static const uint8_t preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    static const uint8_t settings[] = {0,0,0,4,0,0,0,0,0};
    uint8_t request[] = {0,0,14,1,5,0,0,0,5,
        0x82,0x86,0x84,0x01,9,'l','o','c','a','l','h','o','s','t'};
    uint32_t rng = 1;
    idris_h2_session *s = idris_h2_session_new(1);
    assert(s && flush(s, &rng) == 0);
    assert(feed(s, preface, sizeof preface - 1, &rng) == 0);
    assert(feed(s, settings, sizeof settings, &rng) == 0);
    assert(feed(s, request, sizeof request, &rng) == 0);
    assert(idris_h2_header_add(s, ":status", "200", 0) == 0);
    assert(idris_h2_response(s, 5, 1) == 0);
    uint8_t body[CAP] = {1};
    assert(idris_h2_write_data(s, 5, body, sizeof body, 1) == 0);
    uint8_t out[CAP];
    assert(idris_h2_send(s, out, sizeof out) > 0);
    drain(s);
    request[8] = 3;
    assert(idris_h2_receive(s, request, sizeof request) == (int32_t)sizeof request);
    int goaway = 0;
    for (unsigned j = 0; j < MAX_STEPS; ++j) {
        int32_t n = idris_h2_send(s, out, sizeof out);
        assert(n >= 0 && (uint32_t)n <= CAP);
        while (idris_h2_event_kind(s)) {
            if (idris_h2_event_kind(s) == IDRIS_H2_GOAWAY_SENT) {
                assert(idris_h2_event_field(s, 2) == 1); /* PROTOCOL_ERROR */
                goaway = 1;
            }
            assert(idris_h2_event_pop(s) == 0);
        }
        if (!n) break;
    }
    idris_h2_session_free(s);
    if (!goaway) {
        fputs("FAIL: decreasing stream ID did not emit PROTOCOL_ERROR GOAWAY\n", stderr);
        return EXIT_FAILURE;
    }
    puts("PASS: decreasing stream ID emits PROTOCOL_ERROR GOAWAY");
    return EXIT_SUCCESS;
}

int main(int argc, char **argv)
{
    if (argc == 2 && strcmp(argv[1], "--stream-id-probe") == 0)
        return stream_id_regression();
    unsigned long cases = argc > 1 ? strtoul(argv[1], NULL, 10) : 10000;
    uint32_t seed = argc > 2 ? (uint32_t)strtoul(argv[2], NULL, 0) : UINT32_C(0x4832465a);
    if (!cases || cases > 10000000 || argc > 3) return EXIT_FAILURE;
    uint32_t rng = seed;
    printf("FUZZ native cases=%lu seed=%" PRIu32 "\n", cases, seed);
    fflush(stdout);
    for (unsigned long i = 0; i < cases; ++i) one_case(&rng, (unsigned)i);
    puts("PASS: native malformed frame fuzz");
    return EXIT_SUCCESS;
}
