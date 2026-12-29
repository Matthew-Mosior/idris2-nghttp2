/* Loopback-only h2spec endpoint for the native shim, not a production server.
 * It deliberately omits the Idris driver so failures can be isolated. */
#include "nghttp2-idris.h"
#include <nghttp2/nghttp2.h>
#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <unistd.h>

#define CAP 16384u

/* Return a nonempty response on the initial request header block. */
static int events(idris_h2_session *s, int32_t *request, int *head_method)
{
    static const uint8_t body[CAP] = {1};
    while (idris_h2_event_kind(s)) {
        int32_t kind = idris_h2_event_kind(s);
        int32_t sid = idris_h2_event_stream(s);
        uint32_t type = idris_h2_event_field(s, 0);
        uint32_t code = idris_h2_event_field(s, 2);
        uint32_t size = idris_h2_event_field(s, 4);
        if (kind == IDRIS_H2_HEADER && sid == *request &&
            size == 7 && idris_h2_event_field(s, 5) == 4) {
            uint8_t name[7], value[4];
            if (idris_h2_event_copy(s, 0, name, sizeof name) != 7 ||
                idris_h2_event_copy(s, 1, value, sizeof value) != 4) return -1;
            if (!memcmp(name, ":method", 7) && !memcmp(value, "HEAD", 4))
                *head_method = 1;
        }
        if (idris_h2_event_pop(s) < 0) return -1;
        if (kind == IDRIS_H2_BEGIN_HEADERS) {
            *request = code == NGHTTP2_HCAT_REQUEST ? sid : 0;
            *head_method = 0;
        }
        if (kind == IDRIS_H2_DATA && idris_h2_consume(s, sid, size) < 0)
            return -1;
        if (kind == IDRIS_H2_FRAME && type == NGHTTP2_HEADERS && sid == *request) {
            *request = 0;
            if (idris_h2_header_add(s, ":status", "200", 0) < 0) return -1;
            int32_t rc = idris_h2_response(s, sid, !*head_method);
            idris_h2_headers_clear(s);
            /* The same receive call can already have closed this stream. */
            if (rc == NGHTTP2_ERR_STREAM_CLOSED || rc == NGHTTP2_ERR_INVALID_ARGUMENT ||
                rc == IDRIS_H2_STATE) continue;
            if (rc < 0) return -1;
            if (*head_method) continue;
            rc = idris_h2_write_data(s, sid, body, sizeof body, 1);
            if (rc < 0 && rc != IDRIS_H2_STATE) return -1;
        }
    }
    return 0;
}

/* Send a full serialized prefix, handling interrupted and partial writes. */
static int write_all(int fd, const uint8_t *buf, size_t n)
{
    size_t pos = 0;
    while (pos < n) {
        ssize_t used = send(fd, buf + pos, n - pos, 0);
        if (used < 0 && errno == EINTR) continue;
        if (used <= 0) return -1;
        pos += (size_t)used;
    }
    return 0;
}

/* Serve one scoped session, including peer protocol errors and EOF. */
static void serve(int fd)
{
    struct timeval timeout = {10, 0};
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) < 0)
        return;
    idris_h2_session *s = idris_h2_session_new(1);
    if (!s) return;
    uint8_t in[CAP], out[CAP];
    int32_t request = 0;
    int head_method = 0;
    for (;;) {
        int32_t n;
        while ((n = idris_h2_send(s, out, sizeof out)) > 0) {
            if (write_all(fd, out, (size_t)n) < 0 || events(s, &request, &head_method) < 0)
                goto done;
        }
        if (n < 0 || events(s, &request, &head_method) < 0 || idris_h2_want_read(s) <= 0)
            break;
        ssize_t read = recv(fd, in, sizeof in, 0);
        if (read < 0 && errno == EINTR) continue;
        if (read <= 0) break;
        for (size_t pos = 0; pos < (size_t)read;) {
            int32_t used = idris_h2_receive(s, in + pos, (size_t)read - pos);
            if (used <= 0 || (size_t)used > (size_t)read - pos ||
                events(s, &request, &head_method) < 0) goto done;
            pos += (size_t)used;
        }
    }
done:
    idris_h2_session_free(s);
    /* Preserve already sent control frames when malformed input leaves
     * unread bytes in the kernel. Bound the diagnostic peer drain. */
    if (shutdown(fd, SHUT_WR) == 0) {
        struct timeval short_timeout = {1, 0};
        (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &short_timeout, sizeof short_timeout);
        size_t budget = 1024u * 1024u;
        while (budget) {
            size_t cap = budget < sizeof in ? budget : sizeof in;
            ssize_t n = recv(fd, in, cap, 0);
            if (n <= 0) break;
            budget -= (size_t)n;
        }
    }
}

int main(void)
{
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) return EXIT_FAILURE;
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) return EXIT_FAILURE;
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t len = sizeof addr;
    if (bind(listener, (struct sockaddr *)&addr, sizeof addr) < 0 ||
        listen(listener, 16) < 0 ||
        getsockname(listener, (struct sockaddr *)&addr, &len) < 0) {
        perror("native conformance listener");
        close(listener);
        return EXIT_FAILURE;
    }
    printf("PORT %u\n", (unsigned)ntohs(addr.sin_port));
    fflush(stdout);
    /* A conformance case may leave a socket open after a failed assertion.
     * Permit independent connections, with a hard bound on child count. */
    unsigned active = 0;
    for (;;) {
        while (active && waitpid(-1, NULL, WNOHANG) > 0) --active;
        if (active >= 32) {
            pid_t dead = waitpid(-1, NULL, 0);
            if (dead > 0) --active;
            else if (errno != EINTR) break;
            continue;
        }
        int fd = accept(listener, NULL, NULL);
        if (fd < 0 && errno == EINTR) continue;
        if (fd < 0) break;
        pid_t child = fork();
        if (child == 0) {
            close(listener);
            serve(fd);
            close(fd);
            _exit(EXIT_SUCCESS);
        }
        close(fd);
        if (child < 0) break;
        ++active;
    }
    close(listener);
    return EXIT_FAILURE;
}
