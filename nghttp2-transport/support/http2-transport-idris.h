#ifndef HTTP2_TRANSPORT_IDRIS_H
#define HTTP2_TRANSPORT_IDRIS_H

#include <stdint.h>

int64_t idris_http2_recv(int fd, void *buf);
int64_t idris_http2_send(int fd, const void *buf, uint64_t off, uint64_t len);
int64_t idris_http2_sendv(int fd, const void *a, uint64_t ao, uint64_t an,
                         const void *b, uint64_t bo, uint64_t bn);
int64_t idris_http2_prepare(int fd);
int64_t idris_http2_connect_status(int fd);
int64_t idris_http2_duplicate(int fd);
uint32_t idris_http2_poll_invalid(void);

int64_t idris_http2_shutdown_write(int fd);

#endif
