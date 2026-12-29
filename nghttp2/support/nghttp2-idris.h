#ifndef NGHTTP2_IDRIS_H
#define NGHTTP2_IDRIS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct idris_h2_session idris_h2_session;

enum {
    IDRIS_H2_INVALID = -10001,
    IDRIS_H2_LIMIT = -10002,
    IDRIS_H2_BUSY = -10003,
    IDRIS_H2_STATE = -10004,
    IDRIS_H2_FAILED = -10005
};

enum {
    IDRIS_H2_BEGIN_HEADERS = 1,
    IDRIS_H2_HEADER = 2,
    IDRIS_H2_DATA = 3,
    IDRIS_H2_FRAME = 4,
    IDRIS_H2_STREAM_CLOSE = 5,
    IDRIS_H2_SETTING = 6,
    IDRIS_H2_FRAME_NOT_SENT = 7,
    IDRIS_H2_GOAWAY_SENT = 8
};

/* Native outbound provider states, excluding negative error results. */
enum {
    IDRIS_H2_BODY_WRITABLE = 0,
    IDRIS_H2_BODY_BUFFERED = 1,
    IDRIS_H2_BODY_ENDING = 2,
    IDRIS_H2_BODY_AWAITING_TRAILERS = 3,
    IDRIS_H2_BODY_TRAILERS_READY = 4,
    IDRIS_H2_BODY_ENDED = 5
};

const char *idris_h2_version(void);
uint32_t idris_h2_version_number(void);
uint32_t idris_h2_abi_version(void);
const char *idris_h2_error_name(int32_t code);
idris_h2_session *idris_h2_session_new(int32_t server);
int32_t idris_h2_is_null(const void *ptr);
void idris_h2_session_free(idris_h2_session *s);
int32_t idris_h2_receive(idris_h2_session *s, const uint8_t *data, uint64_t n);
int32_t idris_h2_send(idris_h2_session *s, uint8_t *out, uint64_t cap);
int32_t idris_h2_want_read(idris_h2_session *s);
int32_t idris_h2_want_write(idris_h2_session *s);
int32_t idris_h2_event_kind(const idris_h2_session *s);
int32_t idris_h2_event_stream(const idris_h2_session *s);
uint32_t idris_h2_event_field(const idris_h2_session *s, int32_t field);
int32_t idris_h2_event_copy(const idris_h2_session *s, int32_t part,
                            uint8_t *out, uint64_t cap);
int32_t idris_h2_event_pop(idris_h2_session *s);
void idris_h2_headers_clear(idris_h2_session *s);
int32_t idris_h2_header_add(idris_h2_session *s, const char *name,
                           const char *value, int32_t sensitive);
int32_t idris_h2_request(idris_h2_session *s, int32_t body);
int32_t idris_h2_response(idris_h2_session *s, int32_t stream, int32_t body);
int32_t idris_h2_trailers(idris_h2_session *s, int32_t stream);
int32_t idris_h2_write_data(idris_h2_session *s, int32_t stream,
                           const uint8_t *data, uint64_t n, int32_t end);
int32_t idris_h2_write_data_slice(idris_h2_session *s, int32_t stream,
                                 const uint8_t *data, uint64_t capacity,
                                 uint64_t offset, uint64_t n, int32_t end);
int32_t idris_h2_body_state(idris_h2_session *s, int32_t stream);
int32_t idris_h2_body_ready(idris_h2_session *s, int32_t stream);
int32_t idris_h2_trailers_ready(idris_h2_session *s, int32_t stream);
int32_t idris_h2_consume(idris_h2_session *s, int32_t stream, uint64_t n);
int32_t idris_h2_consume_connection(idris_h2_session *s, uint64_t n);
int32_t idris_h2_setting(idris_h2_session *s, int32_t key, uint32_t value);
int32_t idris_h2_reset(idris_h2_session *s, int32_t stream, uint32_t code);
int32_t idris_h2_ping(idris_h2_session *s, const uint8_t *data);
int32_t idris_h2_goaway(idris_h2_session *s, int32_t last, uint32_t code);
int32_t idris_h2_last_stream(idris_h2_session *s);

#ifdef __cplusplus
}
#endif
#endif
