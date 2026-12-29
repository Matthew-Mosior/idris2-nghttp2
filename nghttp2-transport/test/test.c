#include "http2-transport-idris.h"
#include <assert.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(void) {
    int sockets[2];
    assert(idris_http2_poll_invalid() == (uint32_t)POLLNVAL);
    unsigned char in[16384] = {0}, out[16384] = {0};
    memcpy(out + 3, "h2!", 3);
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0);
    assert(idris_http2_prepare(sockets[0]) == 0);
    assert(idris_http2_prepare(sockets[1]) == 0);
    assert(idris_http2_connect_status(sockets[0]) == 0);
    int duplicate = (int)idris_http2_duplicate(sockets[0]);
    assert(duplicate >= 0 && duplicate != sockets[0]);
    assert(close(duplicate) == 0);
    int64_t empty = idris_http2_recv(sockets[1], in);
    assert(empty == -EAGAIN || empty == -EWOULDBLOCK);
    assert(idris_http2_send(sockets[0], out, 16383, 2) == -EINVAL);
    assert(idris_http2_send(sockets[0], out, 0, 0) == -EINVAL);
    assert(idris_http2_send(sockets[0], out, 3, 3) == 3);
    assert(idris_http2_recv(sockets[1], in) == 3);
    assert(memcmp(in, "h2!", 3) == 0);
    unsigned char tail[16384] = {0};
    memcpy(tail + 7, "xyz", 3);
    assert(idris_http2_sendv(sockets[0], out, 3, 3, tail, 16383, 2) == -EINVAL);
    assert(idris_http2_sendv(sockets[0], out, 3, 0, tail, 7, 3) == -EINVAL);
    assert(idris_http2_sendv(sockets[0], out, 3, 3, tail, 7, 3) == 6);
    size_t received = 0;
    while (received < 6) {
        unsigned char part[16384];
        int64_t n = idris_http2_recv(sockets[1], part);
        assert(n > 0 && (size_t)n <= 6 - received);
        memcpy(in + received, part, (size_t)n);
        received += (size_t)n;
    }
    assert(memcmp(in, "h2!xyz", 6) == 0);
    assert(idris_http2_shutdown_write(sockets[0]) == 0);
    assert(idris_http2_recv(sockets[1], in) == 0);
    assert(idris_http2_send(sockets[1], out, 3, 3) == 3);
    assert(idris_http2_recv(sockets[0], in) == 3);
    assert(close(sockets[1]) == 0);
    assert(idris_http2_recv(sockets[0], in) == 0);
    /* This must report a socket error, not terminate the process with SIGPIPE. */
    assert(idris_http2_send(sockets[0], out, 3, 3) < 0);
    assert(idris_http2_sendv(sockets[0], out, 3, 3, tail, 7, 3) < 0);
    assert(close(sockets[0]) == 0);
    puts("PASS: HTTP/2 transport native socket tests");
    return 0;
}
