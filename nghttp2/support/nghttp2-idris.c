#include "nghttp2-idris.h"
#include <nghttp2/nghttp2.h>
#include <stdlib.h>
#include <string.h>

#if NGHTTP2_VERSION_NUM < 0x014000
#error "nghttp2 >= 1.64.0 is required"
#endif

#define H2_CHUNK 16384u
#define H2_HEADER_BYTES 65536u
#define H2_HEADER_COUNT 128u
#define H2_EVENT_BYTES (1024u * 1024u)
#define H2_EVENT_COUNT 4096u
#define H2_BODY_COUNT 256u
#define H2_OUTBOUND_COUNT 1024u
#define H2_WIRE_BYTES (1024u * 1024u)

static char response_committed;

typedef struct event {
    struct event *next;
    int32_t kind, stream;
    uint32_t type, flags, code, aux, n, m;
    uint8_t bytes[];
} event;

typedef struct body {
    struct body *next;
    int32_t stream;
    size_t len, pos;
    int end, finished, trailing, deferred, resetting;
    uint8_t bytes[H2_CHUNK];
} body;

struct idris_h2_session {
    nghttp2_session *native;
    int server, failed, callback_error;
    event *head, *tail;
    size_t event_count, event_bytes, received_headers, received_fields;
    nghttp2_nv headers[H2_HEADER_COUNT];
    size_t header_count, header_bytes;
    body *bodies;
    size_t body_count;
    uint8_t *wire;
    size_t wire_len, wire_pos;
};

/* Report the linked nghttp2 version. */
const char *idris_h2_version(void)
{
    return nghttp2_version(0)->version_str;
}

/* Report the numeric linked nghttp2 version. */
uint32_t idris_h2_version_number(void)
{
    return (uint32_t)nghttp2_version(0)->version_num;
}

/* Report the shim ABI independently of nghttp2. */
uint32_t idris_h2_abi_version(void) { return 1; }

/* Translate both native and shim-defined error codes. */
const char *idris_h2_error_name(int32_t code)
{
    switch (code) {
    case IDRIS_H2_INVALID: return "invalid argument";
    case IDRIS_H2_LIMIT: return "configured resource limit";
    case IDRIS_H2_BUSY: return "body buffer busy";
    case IDRIS_H2_STATE: return "invalid stream or session state";
    case IDRIS_H2_FAILED: return "session is unusable";
    default: return nghttp2_strerror(code);
    }
}

/* Reject calls after a fatal receive, send or callback failure. */
static int active(const idris_h2_session *s)
{
    return s == NULL ? IDRIS_H2_INVALID : s->failed ? IDRIS_H2_FAILED : 0;
}

/* Bound application-submitted native frame queues.
 * nghttp2 independently limits automatic ACK and control traffic.
 */
static int submission_ready(idris_h2_session *s)
{
    int rc = active(s);
    if (rc) return rc;
    return nghttp2_session_get_outbound_queue_size(s->native) >=
           H2_OUTBOUND_COUNT ? IDRIS_H2_LIMIT : 0;
}

/* Queue an event with owned byte slices and bounded allocation. */
static int push(idris_h2_session *s, int kind, int32_t stream,
                uint32_t type, uint32_t flags, uint32_t code, uint32_t aux,
                const uint8_t *a, size_t n, const uint8_t *b, size_t m)
{
    if (n > H2_EVENT_BYTES || m > H2_EVENT_BYTES - n ||
        sizeof(event) + n + m > H2_EVENT_BYTES - s->event_bytes ||
        s->event_count >= H2_EVENT_COUNT) {
        s->callback_error = IDRIS_H2_LIMIT;
        return NGHTTP2_ERR_CALLBACK_FAILURE;
    }
    event *e = malloc(sizeof(*e) + n + m);
    if (!e) {
        s->callback_error = NGHTTP2_ERR_NOMEM;
        return NGHTTP2_ERR_CALLBACK_FAILURE;
    }
    *e = (event){NULL, kind, stream, type, flags, code, aux,
                 (uint32_t)n, (uint32_t)m};
    if (n) memcpy(e->bytes, a, n);
    if (m) memcpy(e->bytes + n, b, m);
    if (s->tail) s->tail->next = e;
    else s->head = e;
    s->tail = e;
    s->event_count++;
    s->event_bytes += sizeof(*e) + n + m;
    return 0;
}

/* Find a persistent outbound data provider by stream ID. */
static body *find_body(idris_h2_session *s, int32_t stream)
{
    for (body *b = s->bodies; b; b = b->next)
        if (b->stream == stream) return b;
    return NULL;
}

/* Release a provider once nghttp2 has closed its stream. */
static void remove_body(idris_h2_session *s, int32_t stream)
{
    body **p = &s->bodies;
    while (*p) {
        body *b = *p;
        if (b->stream == stream) {
            *p = b->next;
            free(b);
            s->body_count--;
            return;
        }
        p = &b->next;
    }
}

/* Begin a new header block and reset its independent receive budget. */
static int on_begin(nghttp2_session *native, const nghttp2_frame *f, void *arg)
{
    (void)native;
    idris_h2_session *s = arg;
    if (f->hd.type != NGHTTP2_HEADERS) {
        s->callback_error = IDRIS_H2_STATE;
        return NGHTTP2_ERR_CALLBACK_FAILURE;
    }
    s->received_headers = s->received_fields = 0;
    return push(s, IDRIS_H2_BEGIN_HEADERS, f->hd.stream_id, f->hd.type,
                f->hd.flags, (uint32_t)f->headers.cat, 0, NULL, 0, NULL, 0);
}

/* Copy borrowed header bytes before returning to nghttp2. */
static int on_header(nghttp2_session *native, const nghttp2_frame *f,
                     const uint8_t *name, size_t n, const uint8_t *value,
                     size_t m, uint8_t flags, void *arg)
{
    (void)native;
    idris_h2_session *s = arg;
    if (n > H2_HEADER_BYTES - s->received_headers ||
        m > H2_HEADER_BYTES - s->received_headers - n ||
        s->received_fields >= H2_HEADER_COUNT) {
        s->callback_error = IDRIS_H2_LIMIT;
        return NGHTTP2_ERR_CALLBACK_FAILURE;
    }
    s->received_headers += n + m;
    s->received_fields++;
    return push(s, IDRIS_H2_HEADER, f->hd.stream_id, f->hd.type,
                flags, 0, 0, name, n, value, m);
}

/* Copy DATA without granting any receive-window credit. */
static int on_data(nghttp2_session *native, uint8_t flags, int32_t stream,
                   const uint8_t *data, size_t n, void *arg)
{
    (void)native;
    return push(arg, IDRIS_H2_DATA, stream, NGHTTP2_DATA, flags,
                0, 0, data, n, NULL, 0);
}

/* Publish completed frames, SETTINGS entries and control-frame details. */
static int on_frame(nghttp2_session *native, const nghttp2_frame *f, void *arg)
{
    (void)native;
    uint32_t code = 0, aux = 0;
    const uint8_t *data = NULL;
    size_t n = 0;
    if (f->hd.type == NGHTTP2_RST_STREAM) code = f->rst_stream.error_code;
    if (f->hd.type == NGHTTP2_GOAWAY) {
        code = f->goaway.error_code;
        aux = (uint32_t)f->goaway.last_stream_id;
        data = f->goaway.opaque_data;
        n = f->goaway.opaque_data_len;
    }
    if (f->hd.type == NGHTTP2_WINDOW_UPDATE)
        aux = (uint32_t)f->window_update.window_size_increment;
    if (f->hd.type == NGHTTP2_PING) {
        data = f->ping.opaque_data;
        n = 8;
    }
    if (f->hd.type == NGHTTP2_SETTINGS)
        for (size_t i = 0; i < f->settings.niv; i++) {
            int rc = push(arg, IDRIS_H2_SETTING, 0, f->hd.type, f->hd.flags,
                          (uint32_t)f->settings.iv[i].settings_id,
                          f->settings.iv[i].value, NULL, 0, NULL, 0);
            if (rc) return rc;
        }
    return push(arg, IDRIS_H2_FRAME, f->hd.stream_id, f->hd.type,
                f->hd.flags, code, aux, data, n, NULL, 0);
}

/* Report serialized GOAWAY, including frames generated internally by nghttp2. */
static int on_sent(nghttp2_session *native, const nghttp2_frame *f, void *arg)
{
    (void)native;
    if (f->hd.type != NGHTTP2_GOAWAY) return 0;
    return push(arg, IDRIS_H2_GOAWAY_SENT, 0, f->hd.type, f->hd.flags,
                f->goaway.error_code, (uint32_t)f->goaway.last_stream_id,
                f->goaway.opaque_data, f->goaway.opaque_data_len, NULL, 0);
}

/* Publish submission failures that occur after a frame was queued. */
static int on_not_sent(nghttp2_session *native, const nghttp2_frame *f,
                       int error, void *arg)
{
    (void)native;
    return push(arg, IDRIS_H2_FRAME_NOT_SENT, f->hd.stream_id, f->hd.type,
                f->hd.flags, 0, (uint32_t)(-(int64_t)error), NULL, 0, NULL, 0);
}

/* Release stream-specific provider storage and report closure. */
static int on_close(nghttp2_session *native, int32_t stream,
                    uint32_t code, void *arg)
{
    (void)native;
    idris_h2_session *s = arg;
    remove_body(s, stream);
    return push(s, IDRIS_H2_STREAM_CLOSE, stream, 0, 0, code, 0,
                NULL, 0, NULL, 0);
}

/* Supply at most one staged chunk, deferring when the producer is idle. */
static nghttp2_ssize read_body(nghttp2_session *native, int32_t stream,
                             uint8_t *out, size_t cap, uint32_t *flags,
                             nghttp2_data_source *source, void *arg)
{
    (void)native;
    (void)stream;
    (void)arg;
    body *b = source->ptr;
    size_t n = b->len - b->pos;
    if (n > cap) n = cap;
    if (n) {
        memcpy(out, b->bytes + b->pos, n);
        b->pos += n;
    }
    if (b->pos == b->len && b->end) {
        *flags |= NGHTTP2_DATA_FLAG_EOF;
        if (b->end == 2) {
            *flags |= NGHTTP2_DATA_FLAG_NO_END_STREAM;
            b->trailing = 1;
        }
        b->finished = 1;
    } else if (!n) {
        b->deferred = 1;
        return NGHTTP2_ERR_DEFERRED;
    }
    return (nghttp2_ssize)n;
}

/* Allocate a bounded outbound provider, not yet attached to a stream. */
static body *new_body(idris_h2_session *s, nghttp2_data_provider2 *provider)
{
    body *b = calloc(1, sizeof(*b));
    if (!b) return NULL;
    b->stream = -1;
    b->next = s->bodies;
    s->bodies = b;
    s->body_count++;
    provider->source.ptr = b;
    provider->read_callback = read_body;
    return b;
}

/* Create a session with explicit flow control and initial SETTINGS. */
idris_h2_session *idris_h2_session_new(int32_t server)
{
    if (server != 0 && server != 1) return NULL;
    if (!nghttp2_version(0x014000)) return NULL;
    idris_h2_session *s = calloc(1, sizeof(*s));
    nghttp2_session_callbacks *cb = NULL;
    nghttp2_option *opt = NULL;
    if (!s) return NULL;
    s->server = server;
    if (nghttp2_session_callbacks_new(&cb) || nghttp2_option_new(&opt))
        goto fail;
    nghttp2_session_callbacks_set_on_begin_headers_callback(cb, on_begin);
    nghttp2_session_callbacks_set_on_header_callback(cb, on_header);
    nghttp2_session_callbacks_set_on_data_chunk_recv_callback(cb, on_data);
    nghttp2_session_callbacks_set_on_frame_recv_callback(cb, on_frame);
    nghttp2_session_callbacks_set_on_frame_not_send_callback(cb, on_not_sent);
    nghttp2_session_callbacks_set_on_frame_send_callback(cb, on_sent);
    nghttp2_session_callbacks_set_on_stream_close_callback(cb, on_close);
    nghttp2_option_set_no_auto_window_update(opt, 1);
    nghttp2_option_set_max_send_header_block_length(opt, H2_HEADER_BYTES);
    nghttp2_option_set_max_reserved_remote_streams(opt, 0);
    nghttp2_option_set_max_settings(opt, 32);
    nghttp2_option_set_max_continuations(opt, 16);
    int rc = server ? nghttp2_session_server_new2(&s->native, cb, s, opt)
                    : nghttp2_session_client_new2(&s->native, cb, s, opt);
    if (rc) goto fail;
    nghttp2_settings_entry settings[] = {
        {NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS, 128},
        {NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE, H2_HEADER_BYTES},
        {NGHTTP2_SETTINGS_ENABLE_PUSH, 0}
    };
    if (nghttp2_submit_settings(s->native, NGHTTP2_FLAG_NONE, settings,
                                server ? 2 : 3)) goto fail;
    nghttp2_session_callbacks_del(cb);
    nghttp2_option_del(opt);
    return s;
fail:
    if (cb) nghttp2_session_callbacks_del(cb);
    if (opt) nghttp2_option_del(opt);
    idris_h2_session_free(s);
    return NULL;
}

/* Test an opaque allocation result without borrowing the pointer. */
int32_t idris_h2_is_null(const void *ptr) { return ptr == NULL; }

/* Release every owned native allocation. */
void idris_h2_session_free(idris_h2_session *s)
{
    if (!s) return;
    if (s->native) nghttp2_session_del(s->native);
    while (s->head) idris_h2_event_pop(s);
    while (s->bodies) {
        body *b = s->bodies;
        s->bodies = b->next;
        free(b);
    }
    idris_h2_headers_clear(s);
    free(s->wire);
    free(s);
}

/* Translate fatal callbacks and preserve the original failure reason. */
static int32_t fatal(idris_h2_session *s, int32_t rc)
{
    s->failed = 1;
    return s->callback_error ? s->callback_error : rc;
}

/* Process an input fragment and report exactly how many bytes were used. */
int32_t idris_h2_receive(idris_h2_session *s, const uint8_t *data, uint64_t n)
{
    int rc = active(s);
    if (rc) return rc;
    if (!data || !n || n > H2_CHUNK) return IDRIS_H2_INVALID;
    nghttp2_ssize used = nghttp2_session_mem_recv2(s->native, data, (size_t)n);
    return used < 0 ? fatal(s, (int32_t)used) : (int32_t)used;
}

/* Copy serialized output into caller storage, retaining any unsent suffix. */
int32_t idris_h2_send(idris_h2_session *s, uint8_t *out, uint64_t cap)
{
    int rc = active(s);
    if (rc) return rc;
    if (!out || !cap || cap > H2_CHUNK) return IDRIS_H2_INVALID;
    if (s->wire_pos == s->wire_len) {
        free(s->wire);
        s->wire = NULL;
        s->wire_pos = s->wire_len = 0;
        const uint8_t *src = NULL;
        nghttp2_ssize n = nghttp2_session_mem_send2(s->native, &src);
        if (n < 0) return fatal(s, (int32_t)n);
        if (!n) return 0;
        if ((uint64_t)n > H2_WIRE_BYTES) return fatal(s, IDRIS_H2_LIMIT);
        /* The nghttp2 view is valid until the next native operation.
         * Copy a complete prefix directly, retaining only an unsent suffix. */
        size_t prefix = (size_t)n < cap ? (size_t)n : (size_t)cap;
        size_t suffix = (size_t)n - prefix;
        if (suffix) {
            s->wire = malloc(suffix);
            if (!s->wire) return fatal(s, NGHTTP2_ERR_NOMEM);
            memcpy(s->wire, src + prefix, suffix);
            s->wire_len = suffix;
        }
        memcpy(out, src, prefix);
        return (int32_t)prefix;
    }
    size_t n = s->wire_len - s->wire_pos;
    if (n > cap) n = (size_t)cap;
    memcpy(out, s->wire + s->wire_pos, n);
    s->wire_pos += n;
    return (int32_t)n;
}

/* Report whether nghttp2 expects further input. */
int32_t idris_h2_want_read(idris_h2_session *s)
{
    int rc = active(s);
    return rc ? rc : nghttp2_session_want_read(s->native);
}

/* Include staged output in the write-readiness indication. */
int32_t idris_h2_want_write(idris_h2_session *s)
{
    int rc = active(s);
    return rc ? rc : s->wire_pos < s->wire_len ||
                     nghttp2_session_want_write(s->native);
}

/* Inspect the head event kind or zero for an empty queue. */
int32_t idris_h2_event_kind(const idris_h2_session *s)
{
    return s && s->head ? s->head->kind : 0;
}

/* Inspect the head event stream without transferring ownership. */
int32_t idris_h2_event_stream(const idris_h2_session *s)
{
    return s && s->head ? s->head->stream : 0;
}

/* Inspect fixed-width head event fields. */
uint32_t idris_h2_event_field(const idris_h2_session *s, int32_t field)
{
    if (!s || !s->head) return 0;
    const event *e = s->head;
    switch (field) {
    case 0: return e->type;
    case 1: return e->flags;
    case 2: return e->code;
    case 3: return e->aux;
    case 4: return e->n;
    case 5: return e->m;
    default: return 0;
    }
}

/* Copy a complete event slice without invalidating the queue head. */
int32_t idris_h2_event_copy(const idris_h2_session *s, int32_t part,
                            uint8_t *out, uint64_t cap)
{
    if (!s || !s->head || (part != 0 && part != 1)) return IDRIS_H2_INVALID;
    const event *e = s->head;
    size_t n = part ? e->m : e->n;
    if (cap < n || (!out && n)) return IDRIS_H2_INVALID;
    if (n) memcpy(out, e->bytes + (part ? e->n : 0), n);
    return (int32_t)n;
}

/* Release the head event and its byte budget. */
int32_t idris_h2_event_pop(idris_h2_session *s)
{
    if (!s || !s->head) return IDRIS_H2_STATE;
    event *e = s->head;
    s->head = e->next;
    if (!s->head) s->tail = NULL;
    s->event_count--;
    s->event_bytes -= sizeof(*e) + e->n + e->m;
    free(e);
    return 0;
}

/* Discard all staged submission headers. */
void idris_h2_headers_clear(idris_h2_session *s)
{
    if (!s) return;
    for (size_t i = 0; i < s->header_count; i++) {
        free(s->headers[i].name);
        free(s->headers[i].value);
    }
    s->header_count = s->header_bytes = 0;
}

/* Validate and copy a header without exposing nghttp2_nv to Idris. */
int32_t idris_h2_header_add(idris_h2_session *s, const char *name,
                           const char *value, int32_t sensitive)
{
    int rc = active(s);
    if (rc) return rc;
    if (!name || !value || (sensitive != 0 && sensitive != 1))
        return IDRIS_H2_INVALID;
    size_t n = strlen(name), m = strlen(value);
    if (s->header_count >= H2_HEADER_COUNT ||
        n > H2_HEADER_BYTES - s->header_bytes ||
        m > H2_HEADER_BYTES - s->header_bytes - n) return IDRIS_H2_LIMIT;
    if (!nghttp2_check_header_name((const uint8_t *)name, n) ||
        !nghttp2_check_header_value_rfc9113((const uint8_t *)value, m))
        return IDRIS_H2_INVALID;
    uint8_t *a = malloc(n + 1), *b = malloc(m + 1);
    if (!a || !b) { free(a); free(b); return NGHTTP2_ERR_NOMEM; }
    memcpy(a, name, n + 1);
    memcpy(b, value, m + 1);
    s->headers[s->header_count++] = (nghttp2_nv){
        a, b, n, m, sensitive ? NGHTTP2_NV_FLAG_NO_INDEX : NGHTTP2_NV_FLAG_NONE
    };
    s->header_bytes += n + m;
    return 0;
}

/* Submit client request headers and optionally open an outbound body. */
int32_t idris_h2_request(idris_h2_session *s, int32_t streaming)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (s->server || (streaming != 0 && streaming != 1)) return IDRIS_H2_STATE;
    nghttp2_data_provider2 provider = {0};
    body *b = NULL;
    if (streaming) {
        if (s->body_count >= H2_BODY_COUNT) return IDRIS_H2_LIMIT;
        b = new_body(s, &provider);
        if (!b) return NGHTTP2_ERR_NOMEM;
    }
    rc = nghttp2_submit_request2(s->native, NULL, s->headers, s->header_count,
                                 b ? &provider : NULL, NULL);
    idris_h2_headers_clear(s);
    if (b) {
        if (rc < 0) remove_body(s, -1);
        else b->stream = rc;
    }
    return rc;
}

/* Submit final response headers and optionally open an outbound body. */
int32_t idris_h2_response(idris_h2_session *s, int32_t stream, int32_t streaming)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (!s->server || stream <= 0 || (stream & 1) == 0 ||
        nghttp2_session_get_stream_user_data(s->native, stream) ||
        (streaming != 0 && streaming != 1)) return IDRIS_H2_STATE;
    nghttp2_data_provider2 provider = {0};
    body *b = NULL;
    if (streaming) {
        if (s->body_count >= H2_BODY_COUNT) return IDRIS_H2_LIMIT;
        b = new_body(s, &provider);
        if (!b) return NGHTTP2_ERR_NOMEM;
    }
    /* nghttp2 explicitly forbids a second final response submission.
     * Set a stream-owned marker even for a response with no DATA provider.
     */
    rc = nghttp2_session_set_stream_user_data(s->native, stream,
                                              &response_committed);
    if (!rc) {
        rc = nghttp2_submit_response2(s->native, stream, s->headers,
                                      s->header_count, b ? &provider : NULL);
        if (rc < 0)
            (void)nghttp2_session_set_stream_user_data(s->native, stream, NULL);
    }
    idris_h2_headers_clear(s);
    if (b) {
        if (rc < 0) remove_body(s, -1);
        else b->stream = stream;
    }
    return rc;
}

/* Submit trailers only after a provider emits EOF without END_STREAM. */
int32_t idris_h2_trailers(idris_h2_session *s, int32_t stream)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    body *b = find_body(s, stream);
    if (!b || b->resetting || !b->trailing) return IDRIS_H2_STATE;
    for (size_t i = 0; i < s->header_count; i++)
        if (s->headers[i].name[0] == ':') return IDRIS_H2_INVALID;
    rc = nghttp2_submit_trailer(s->native, stream, s->headers, s->header_count);
    idris_h2_headers_clear(s);
    if (!rc) b->trailing = 0;
    return rc;
}

/* Stage a chunk with an optional EOF or EOF-before-trailers marker. */
int32_t idris_h2_write_data(idris_h2_session *s, int32_t stream,
                           const uint8_t *data, uint64_t n, int32_t end)
{
    int rc = active(s);
    if (rc) return rc;
    if (stream <= 0 || n > H2_CHUNK || (!data && n) ||
        end < 0 || end > 2 || (!n && !end)) return IDRIS_H2_INVALID;
    body *b = find_body(s, stream);
    if (!b || b->resetting || b->finished || b->end) return IDRIS_H2_STATE;
    if (b->pos != b->len) return IDRIS_H2_BUSY;
    if (n) memcpy(b->bytes, data, (size_t)n);
    b->pos = 0;
    b->len = (size_t)n;
    b->end = end;
    if (b->deferred) {
        rc = nghttp2_session_resume_data(s->native, stream);
        if (rc < 0) {
            b->len = b->pos = 0;
            b->end = 0;
            return rc;
        }
        b->deferred = 0;
    }
    return 0;
}

/* Copy from a managed buffer slice without retaining its address. */
int32_t idris_h2_write_data_slice(idris_h2_session *s, int32_t stream,
                                 const uint8_t *data, uint64_t capacity,
                                 uint64_t offset, uint64_t n, int32_t end)
{
    if (capacity > SIZE_MAX || offset > capacity || n > capacity - offset ||
        (!data && n)) return IDRIS_H2_INVALID;
    return idris_h2_write_data(s, stream,
                              n ? data + (size_t)offset : NULL, n, end);
}

/* Distinguish temporary backpressure from irreversible body termination. */
int32_t idris_h2_body_state(idris_h2_session *s, int32_t stream)
{
    int rc = active(s);
    if (rc) return rc;
    body *b = find_body(s, stream);
    if (!b || b->resetting) return IDRIS_H2_STATE;
    if (b->trailing) return IDRIS_H2_BODY_TRAILERS_READY;
    if (b->finished) return IDRIS_H2_BODY_ENDED;
    if (b->end == 2) return IDRIS_H2_BODY_AWAITING_TRAILERS;
    if (b->end == 1) return IDRIS_H2_BODY_ENDING;
    return b->pos == b->len ? IDRIS_H2_BODY_WRITABLE : IDRIS_H2_BODY_BUFFERED;
}

/* Report producer readiness, not peer delivery. */
int32_t idris_h2_body_ready(idris_h2_session *s, int32_t stream)
{
    int rc = active(s);
    if (rc) return rc;
    body *b = find_body(s, stream);
    if (!b || b->resetting) return IDRIS_H2_STATE;
    return !b->end && !b->finished && b->pos == b->len;
}

/* Report whether EOF has been serialized without END_STREAM. */
int32_t idris_h2_trailers_ready(idris_h2_session *s, int32_t stream)
{
    int rc = active(s);
    if (rc) return rc;
    body *b = find_body(s, stream);
    if (!b || b->resetting) return IDRIS_H2_STATE;
    return b->trailing;
}

/* Return receive-window credit, including after native stream closure. */
int32_t idris_h2_consume(idris_h2_session *s, int32_t stream, uint64_t n)
{
    int rc = active(s);
    if (rc) return rc;
    if (stream <= 0 || n > INT32_MAX) return IDRIS_H2_INVALID;
    nghttp2_stream *str = nghttp2_session_find_stream(s->native, stream);
    if (!str || nghttp2_stream_get_state(str) == NGHTTP2_STREAM_STATE_CLOSED)
        return nghttp2_session_consume_connection(s->native, (size_t)n);
    return nghttp2_session_consume(s->native, stream, (size_t)n);
}

/* Return connection credit for discarded bytes from closed streams. */
int32_t idris_h2_consume_connection(idris_h2_session *s, uint64_t n)
{
    int rc = active(s);
    if (rc) return rc;
    if (n > INT32_MAX) return IDRIS_H2_INVALID;
    return nghttp2_session_consume_connection(s->native, (size_t)n);
}

/* Queue one SETTINGS update. Keep server push disabled. */
int32_t idris_h2_setting(idris_h2_session *s, int32_t key, uint32_t value)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (key <= 0 || key > 65535 ||
        (key == NGHTTP2_SETTINGS_ENABLE_PUSH && (s->server || value)))
        return IDRIS_H2_INVALID;
    nghttp2_settings_entry entry = {key, value};
    return nghttp2_submit_settings(s->native, NGHTTP2_FLAG_NONE, &entry, 1);
}

/* Queue a stream-local cancellation or protocol error. */
int32_t idris_h2_reset(idris_h2_session *s, int32_t stream, uint32_t code)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (stream <= 0) return IDRIS_H2_INVALID;
    rc = nghttp2_submit_rst_stream(s->native, NGHTTP2_FLAG_NONE, stream, code);
    if (!rc) {
        body *b = find_body(s, stream);
        if (b) b->resetting = 1;
    }
    return rc;
}

/* Queue an eight-byte PING. */
int32_t idris_h2_ping(idris_h2_session *s, const uint8_t *data)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (!data) return IDRIS_H2_INVALID;
    return nghttp2_submit_ping(s->native, NGHTTP2_FLAG_NONE, data);
}

/* Queue GOAWAY with the caller's last accepted peer stream. */
int32_t idris_h2_goaway(idris_h2_session *s, int32_t last, uint32_t code)
{
    int rc = submission_ready(s);
    if (rc) return rc;
    if (last < 0) return IDRIS_H2_INVALID;
    return nghttp2_submit_goaway(s->native, NGHTTP2_FLAG_NONE, last, code, NULL, 0);
}

/* Inspect the last processed peer stream ID. */
int32_t idris_h2_last_stream(idris_h2_session *s)
{
    int rc = active(s);
    return rc ? rc : nghttp2_session_get_last_proc_stream_id(s->native);
}
