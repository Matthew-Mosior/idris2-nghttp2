#include "nghttp2-idris.h"
#include <nghttp2/nghttp2.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(__linux__) && defined(__SANITIZE_ADDRESS__)
/* GCC exposes the allocator metric via libasan, even without its header. */
extern size_t __sanitizer_get_current_allocated_bytes(void);
#endif

typedef struct {
    int requests, responses, trailers, resets, closed, settings, ping, goaway;
    int saw_sensitive, hold_credit, goaway_sent, refused;
    uint32_t last_goaway, last_sent_goaway;
    size_t data;
    uint8_t expected;
} observations;

/* Fail with a useful message even when compiled with NDEBUG. */
static void check(int success, const char *what)
{
    if (!success) {
        fprintf(stderr, "FAIL: %s\n", what);
        exit(EXIT_FAILURE);
    }
}

/* Drain every event and acknowledge only DATA actually consumed. */
static void drain(idris_h2_session *s, observations *o)
{
    int32_t kind;
    uint8_t a[65536], b[65536];
    while ((kind = idris_h2_event_kind(s))) {
        int32_t stream = idris_h2_event_stream(s);
        uint32_t frame = idris_h2_event_field(s, 0);
        uint32_t code = idris_h2_event_field(s, 2);
        uint32_t n = idris_h2_event_field(s, 4);
        uint32_t m = idris_h2_event_field(s, 5);
        check(n <= sizeof(a) && m <= sizeof(b), "event bounds");
        check(idris_h2_event_copy(s, 0, a, sizeof(a)) == (int32_t)n,
              "copy first event part");
        check(idris_h2_event_copy(s, 1, b, sizeof(b)) == (int32_t)m,
              "copy second event part");
        if (kind == IDRIS_H2_BEGIN_HEADERS) {
            if (code == NGHTTP2_HCAT_REQUEST) o->requests++;
            if (code == NGHTTP2_HCAT_RESPONSE) o->responses++;
            if (code == NGHTTP2_HCAT_HEADERS) o->trailers++;
        }
        if (kind == IDRIS_H2_HEADER && n == 13 &&
            !memcmp(a, "authorization", n)) {
            check(m == 6 && !memcmp(b, "secret", m), "header payload");
            o->saw_sensitive++;
        }
        if (kind == IDRIS_H2_DATA) {
            for (uint32_t i = 0; i < n; i++)
                check(a[i] == o->expected, "DATA byte");
            o->data += n;
            if (!o->hold_credit)
                check(idris_h2_consume(s, stream, n) == 0, "consume DATA");
        }
        if (kind == IDRIS_H2_STREAM_CLOSE) {
            o->closed++;
            if (code == NGHTTP2_CANCEL) o->resets++;
            if (code == NGHTTP2_REFUSED_STREAM) o->refused++;
        }
        if (kind == IDRIS_H2_SETTING) o->settings++;
        if (kind == IDRIS_H2_FRAME && frame == NGHTTP2_PING) {
            check(n == 8 && !memcmp(a, "12345678", 8), "PING payload");
            o->ping++;
        }
        if (kind == IDRIS_H2_FRAME && frame == NGHTTP2_GOAWAY) {
            o->goaway++;
            o->last_goaway = idris_h2_event_field(s, 3);
        }
        if (kind == IDRIS_H2_GOAWAY_SENT) {
            check(frame == NGHTTP2_GOAWAY, "serialized GOAWAY frame type");
            o->goaway_sent++;
            o->last_sent_goaway = idris_h2_event_field(s, 3);
        }
        check(idris_h2_event_pop(s) == 0, "pop event");
    }
}

/* Copy serialized output through a deliberately tiny transport fragment. */
static size_t pump(idris_h2_session *a, idris_h2_session *b,
                   observations *oa, observations *ob)
{
    uint8_t wire[37];
    size_t total = 0;
    for (;;) {
        int32_t n = idris_h2_send(a, wire, sizeof(wire));
        check(n >= 0, "serialize");
        drain(a, oa);
        if (!n) return total;
        for (int32_t pos = 0; pos < n;) {
            int32_t chunk = n - pos > 7 ? 7 : n - pos;
            int32_t used = idris_h2_receive(b, wire + pos, (uint64_t)chunk);
            check(used > 0 && used <= chunk, "receive fragment");
            pos += used;
            drain(b, ob);
        }
        total += (size_t)n;
    }
}

/* Drive both directions until no serialized output remains. */
static void exchange(idris_h2_session *c, idris_h2_session *s,
                     observations *co, observations *so)
{
    for (int i = 0; i < 1000; i++) {
        size_t a = pump(c, s, co, so);
        size_t b = pump(s, c, so, co);
        if (!a && !b) return;
    }
    check(0, "exchange failed to settle");
}

/* Stage a gRPC-shaped HTTP/2 request header block. */
static int32_t request(idris_h2_session *c, int body)
{
    check(idris_h2_header_add(c, ":method", "POST", 0) == 0, "method");
    check(idris_h2_header_add(c, ":scheme", "https", 0) == 0, "scheme");
    check(idris_h2_header_add(c, ":authority", "localhost", 0) == 0, "authority");
    check(idris_h2_header_add(c, ":path", "/demo.Service/Call", 0) == 0, "path");
    check(idris_h2_header_add(c, "te", "trailers", 0) == 0, "te");
    check(idris_h2_header_add(c, "content-type", "application/grpc", 0) == 0,
          "content-type");
    check(idris_h2_header_add(c, "authorization", "secret", 1) == 0,
          "sensitive header");
    return idris_h2_request(c, body);
}

/* Stage a successful response with a streaming body. */
static void response(idris_h2_session *s, int32_t stream)
{
    check(idris_h2_header_add(s, ":status", "200", 0) == 0, "status");
    check(idris_h2_header_add(s, "content-type", "application/grpc", 0) == 0,
          "response content-type");
    check(idris_h2_response(s, stream, 1) == 0, "submit response");
}

/* Exercise deferred providers, credits, multiplexing and shutdown. */
static void session_checks(void)
{
    idris_h2_session *c = idris_h2_session_new(0), *s = idris_h2_session_new(1);
    observations co = {0}, so = {0};
    co.expected = 0x5a;
    so.expected = 0xa5;
    check(c && s, "session allocation");
    check(idris_h2_want_write(c) == 1, "initial settings pending");
    exchange(c, s, &co, &so);
    check(co.settings >= 2 && so.settings >= 3, "initial settings");
    int32_t canceled = request(c, 1), live = request(c, 1);
    check(canceled > 0 && live > canceled, "stream IDs");
    exchange(c, s, &co, &so);
    check(so.requests == 2 && so.saw_sensitive == 2, "both requests received");
    check(idris_h2_reset(c, canceled, NGHTTP2_CANCEL) == 0, "reset stream");
    check(idris_h2_body_state(c, canceled) == IDRIS_H2_STATE,
          "reset immediately prohibits producer admission");
    exchange(c, s, &co, &so);
    check(co.resets == 1 && so.resets == 1, "isolated reset");
    check(idris_h2_last_stream(s) == live, "peer stream ID");
    response(s, live);
    check(idris_h2_response(s, live, 1) == IDRIS_H2_STATE,
          "reject duplicate streaming response");
    exchange(c, s, &co, &so);
    check(co.responses == 1, "response received");

    uint8_t client_data[16386], server_data[16384];
    memset(client_data, so.expected, sizeof(client_data));
    memset(server_data, co.expected, sizeof(server_data));
    client_data[0] = 0;
    client_data[sizeof(client_data) - 1] = 0;
    check(idris_h2_write_data_slice(c, live, client_data, sizeof(client_data),
                                    UINT64_MAX, 1, 0) == IDRIS_H2_INVALID, "slice offset overflow");
    check(idris_h2_write_data_slice(c, live, client_data, sizeof(client_data),
                                    sizeof(client_data), 1, 0) == IDRIS_H2_INVALID, "slice capacity");
    check(idris_h2_write_data_slice(c, live, NULL, 1, 0, 1, 0) == IDRIS_H2_INVALID,
          "null nonempty slice");
    size_t left = 150000;
    while (left) {
        size_t n = left > sizeof(server_data) ? sizeof(server_data) : left;
        check(idris_h2_body_ready(c, live) == 1, "client writable");
        check(idris_h2_body_state(c, live) == IDRIS_H2_BODY_WRITABLE,
              "writable provider state");
        check(idris_h2_body_ready(s, live) == 1, "server writable");
        check(idris_h2_write_data_slice(c, live, client_data, sizeof(client_data),
                                        1, n, 0) == 0, "stage client slice");
        check(idris_h2_body_state(c, live) == IDRIS_H2_BODY_BUFFERED,
              "buffered provider state");
        check(idris_h2_write_data(s, live, server_data, n, 0) == 0, "stage server");
        check(idris_h2_write_data(c, live, client_data, n, 0) == IDRIS_H2_BUSY,
              "bounded producer buffer");
        exchange(c, s, &co, &so);
        left -= n;
    }
    check(co.data == 150000 && so.data == 150000, "full duplex DATA");
    check(idris_h2_write_data(c, live, NULL, 0, 1) == 0, "client EOF");
    check(idris_h2_body_state(c, live) == IDRIS_H2_BODY_ENDING,
          "ending provider state");
    check(idris_h2_write_data(s, live, NULL, 0, 2) == 0, "server EOF for trailers");
    check(idris_h2_trailers_ready(s, live) == 0, "premature trailers rejected");
    check(idris_h2_body_state(s, live) == IDRIS_H2_BODY_AWAITING_TRAILERS,
          "awaiting trailer provider state");
    exchange(c, s, &co, &so);
    check(idris_h2_trailers_ready(s, live) == 1, "trailers ready");
    check(idris_h2_body_state(s, live) == IDRIS_H2_BODY_TRAILERS_READY,
          "trailer writable provider state");
    check(idris_h2_body_state(c, live) == IDRIS_H2_BODY_ENDED,
          "ended provider state");
    check(idris_h2_header_add(s, "grpc-status", "0", 0) == 0, "status trailer");
    check(idris_h2_trailers(s, live) == 0, "submit trailers");
    check(idris_h2_body_state(s, live) == IDRIS_H2_BODY_ENDED,
          "trailer submission closes provider admission");
    exchange(c, s, &co, &so);
    check(co.trailers == 1 && co.closed == 2 && so.closed == 2,
          "both streams terminated");
    int32_t no_body = request(c, 0);
    exchange(c, s, &co, &so);
    check(idris_h2_header_add(s, ":status", "200", 0) == 0, "no-body status");
    check(idris_h2_response(s, no_body, 0) == 0, "no-body response");
    check(idris_h2_response(s, no_body, 0) == IDRIS_H2_STATE,
          "reject duplicate no-body response");
    exchange(c, s, &co, &so);
    check(idris_h2_ping(c, (const uint8_t *)"12345678") == 0, "submit ping");
    exchange(c, s, &co, &so);
    check(co.ping == 1 && so.ping == 1, "ping/ack");
    check(idris_h2_goaway(s, no_body, NGHTTP2_NO_ERROR) == 0, "GOAWAY");
    exchange(c, s, &co, &so);
    check(co.goaway == 1, "GOAWAY received");
    idris_h2_session_free(c);
    idris_h2_session_free(s);
}

/* Delayed credit from a closed stream must unblock another stream. */
static void closed_credit_check(void)
{
    idris_h2_session *c = idris_h2_session_new(0), *s = idris_h2_session_new(1);
    observations co = {0}, so = {0};
    uint8_t bytes[16384] = {0};
    check(c && s, "closed credit sessions");
    exchange(c, s, &co, &so);
    int32_t first = request(c, 0);
    check(first > 0, "first credit stream");
    exchange(c, s, &co, &so);
    response(s, first);
    co.hold_credit = 1;
    check(idris_h2_write_data(s, first, bytes, sizeof(bytes), 0) == 0,
          "stage held DATA");
    exchange(c, s, &co, &so);
    check(idris_h2_write_data(s, first, bytes, sizeof(bytes), 1) == 0,
          "stage final held DATA");
    exchange(c, s, &co, &so);
    check(co.closed == 1 && co.data == 32768, "held DATA after closure");
    check(idris_h2_consume(c, first, 32768) == 0, "credit closed stream");
    exchange(c, s, &co, &so);
    /* Keep the second stream's credit held too. Its data must fit in
       the window restored solely by consumption of the first stream. */

    int32_t second = request(c, 0);
    check(second > first, "next credit stream");
    exchange(c, s, &co, &so);
    response(s, second);
    for (int i = 0; i < 3; ++i) {
        check(idris_h2_body_ready(s, second) == 1, "next stream writable");
        check(idris_h2_write_data(s, second, bytes, sizeof(bytes), i == 2) == 0,
              "stage next stream DATA");
        exchange(c, s, &co, &so);
    }
    check(co.data == 81920 && co.closed == 2, "connection credit recovered");
    check(idris_h2_consume(c, second, 49152) == 0, "credit second closed stream");
    idris_h2_session_free(c);
    idris_h2_session_free(s);
}

/* Exercise repeated GOAWAY and a request that has not been serialized yet. */
static void goaway_checks(void)
{
    idris_h2_session *c = idris_h2_session_new(0), *s = idris_h2_session_new(1);
    observations co = {0}, so = {0};
    check(c && s, "GOAWAY sessions");
    exchange(c, s, &co, &so);
    int32_t keep = request(c, 0), retry = request(c, 0);
    check(keep > 0 && retry > keep, "GOAWAY stream IDs");
    exchange(c, s, &co, &so);
    int32_t queued = request(c, 0);
    check(queued > retry, "queued but unsent request");
    check(idris_h2_goaway(s, retry, NGHTTP2_NO_ERROR) == 0, "first GOAWAY");
    pump(s, c, &so, &co);
    check(co.goaway == 1 && co.last_goaway == (uint32_t)retry,
          "first peer cutoff");
    check(so.goaway_sent == 1 && so.last_sent_goaway == (uint32_t)retry,
          "first serialized cutoff");
    exchange(c, s, &co, &so);
    check(co.closed == 1 && co.refused == 1, "unsent request closed");
    check(so.requests == 2, "unsent request not delivered");
    check(idris_h2_goaway(s, keep, NGHTTP2_NO_ERROR) == 0, "lower cutoff");
    exchange(c, s, &co, &so);
    check(co.goaway == 2 && co.last_goaway == (uint32_t)keep,
          "lower peer cutoff");
    check(co.closed == 2 && co.refused == 2, "stream above cutoff refused");
    check(idris_h2_goaway(s, retry, NGHTTP2_NO_ERROR) == 0, "attempt raised cutoff");
    exchange(c, s, &co, &so);
    check(co.goaway == 3 && co.last_goaway == (uint32_t)keep &&
          so.last_sent_goaway == (uint32_t)keep, "cutoff remains monotone");
    response(s, keep);
    uint8_t bytes[] = {0, 0, 0};
    check(idris_h2_write_data(s, keep, bytes, sizeof(bytes), 1) == 0,
          "response below cutoff");
    exchange(c, s, &co, &so);
    check(co.data == sizeof(bytes) && co.closed == 3 && so.closed == 2,
          "remaining stream drains successfully");
    idris_h2_session_free(c);
    idris_h2_session_free(s);
}

/* Check malformed input, header limits and event lifetime. */
static void invalid_checks(void)
{
    check(idris_h2_session_new(2) == NULL, "invalid role");
    check(idris_h2_is_null(NULL), "null allocation");
    check(idris_h2_send(NULL, NULL, 0) == IDRIS_H2_INVALID, "null session");
    idris_h2_session *s = idris_h2_session_new(1);
    check(s != NULL, "server allocation");
    uint8_t bytes[64] = {0};
    check(idris_h2_receive(s, bytes, 0) == IDRIS_H2_INVALID, "zero receive");
    check(idris_h2_receive(s, bytes, 16385) == IDRIS_H2_INVALID, "oversize receive");
    check(idris_h2_send(s, bytes, 16385) == IDRIS_H2_INVALID, "oversize send");
    check(idris_h2_header_add(s, "Invalid", "x", 0) == IDRIS_H2_INVALID,
          "uppercase name");
    check(idris_h2_header_add(s, "x", "bad\nvalue", 0) == IDRIS_H2_INVALID,
          "newline in value");
    for (int i = 0; i < 128; i++)
        check(idris_h2_header_add(s, "x", "y", 0) == 0, "header staging");
    check(idris_h2_header_add(s, "x", "y", 0) == IDRIS_H2_LIMIT, "header count");
    idris_h2_headers_clear(s);
    check(idris_h2_header_add(s, "x", "z", 0) == 0, "header stage reused");
    idris_h2_headers_clear(s);
    check(idris_h2_event_pop(s) == IDRIS_H2_STATE, "empty event queue");
    check(idris_h2_receive(s, bytes, sizeof(bytes)) < 0, "invalid client preface");
    check(idris_h2_send(s, bytes, sizeof(bytes)) == IDRIS_H2_FAILED,
          "failed session rejects further protocol operations");
    idris_h2_session_free(s);
}

/* An unserviced consumer must fail closed rather than grow without bound. */
static void queue_limit_check(void)
{
    idris_h2_session *c = idris_h2_session_new(0), *s = idris_h2_session_new(1);
    observations co = {0}, so = {0};
    check(c && s, "queue limit sessions");
    exchange(c, s, &co, &so);
    int32_t id = request(c, 0);
    check(id > 0, "queue limit stream");
    exchange(c, s, &co, &so);
    response(s, id);
    exchange(c, s, &co, &so);
    uint8_t body[16384] = {0}, wire[16384];
    check(idris_h2_write_data(s, id, body, sizeof(body), 0) == 0,
          "queue limit stage");
    int32_t failed = 0;
    for (unsigned i = 0; i < 10 && !failed; i++) {
        int32_t n = idris_h2_send(s, wire, sizeof(wire));
        check(n > 0, "queue limit output");
        for (int32_t j = 0; j < n; j++) {
            int32_t rc = idris_h2_receive(c, &wire[j], 1);
            if (rc < 0) { failed = rc; break; }
            check(rc == 1, "queue limit receive");
        }
    }
    check(failed == IDRIS_H2_LIMIT, "bounded event queue fails closed");
    check(idris_h2_want_read(c) == IDRIS_H2_FAILED, "poisoned session");
    check(idris_h2_event_kind(c) == IDRIS_H2_DATA, "diagnostic queue retained");
    check(idris_h2_event_copy(c, 0, wire, 0) == IDRIS_H2_INVALID,
          "undersized event copy");
    idris_h2_session_free(c);
    idris_h2_session_free(s);
}

/* Run native binding tests independent of Idris2. */
int main(void)
{
    check(idris_h2_abi_version() == 1, "shim ABI");
    check(idris_h2_version_number() >= 0x014000, "version");
    printf("nghttp2 %s\n", idris_h2_version());
    invalid_checks();
    session_checks();
#if defined(__linux__) && defined(__SANITIZE_ADDRESS__)
    size_t heap_before = __sanitizer_get_current_allocated_bytes();
#endif
    for (unsigned i = 0; i < 100; i++) session_checks();
#if defined(__linux__) && defined(__SANITIZE_ADDRESS__)
    size_t heap_after = __sanitizer_get_current_allocated_bytes();
    printf("Native live heap before=%zu after=%zu\n", heap_before, heap_after);
    check(heap_after <= heap_before, "live native heap grew after session cleanup");
#endif
    closed_credit_check();
    goaway_checks();
    queue_limit_check();
    puts("PASS: nghttp2 native binding tests");
    return EXIT_SUCCESS;
}
