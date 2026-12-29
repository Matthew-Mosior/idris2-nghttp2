#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#elif defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif

/* Bounded nonblocking socket operations. Negative results encode errno
 * captured at the syscall boundary. The caller owns the descriptor. */
#include "http2-transport-idris.h"
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>
#include <stdint.h>
#include <stddef.h>
#include <sys/socket.h>
#include <sys/uio.h>

#define CAP 16384u

int64_t idris_http2_recv(int fd, void *buf) {
    if (!buf) return -EINVAL;
    ssize_t n = recv(fd, buf, CAP, MSG_DONTWAIT);
    return n < 0 ? -(int64_t)errno : (int64_t)n;
}

int64_t idris_http2_send(int fd, const void *buf, uint64_t off, uint64_t len) {
    if (!buf || off >= CAP || len == 0 || len > CAP - off) return -EINVAL;
    int flags = MSG_DONTWAIT;
#ifdef MSG_NOSIGNAL
    flags |= MSG_NOSIGNAL;
#endif
    ssize_t n = send(fd, (const unsigned char *)buf + off, (size_t)len, flags);
    return n < 0 ? -(int64_t)errno : (int64_t)n;
}

/* Gather two bounded serialized slices in one SIGPIPE-safe syscall. */
int64_t idris_http2_sendv(int fd, const void *a, uint64_t ao, uint64_t an,
                         const void *b, uint64_t bo, uint64_t bn) {
    if (!a || !b || ao >= CAP || bo >= CAP || !an || !bn ||
        an > CAP - ao || bn > CAP - bo) return -EINVAL;
    struct iovec vec[2] = {
        { (void *)((const unsigned char *)a + ao), (size_t)an },
        { (void *)((const unsigned char *)b + bo), (size_t)bn }
    };
    struct msghdr msg = {0};
    msg.msg_iov = vec;
    msg.msg_iovlen = 2;
    int flags = MSG_DONTWAIT;
#ifdef MSG_NOSIGNAL
    flags |= MSG_NOSIGNAL;
#endif
    ssize_t n = sendmsg(fd, &msg, flags);
    return n < 0 ? -(int64_t)errno : (int64_t)n;
}

/* Darwin suppresses SIGPIPE per socket instead of per send. */
int64_t idris_http2_prepare(int fd) {
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) return -(int64_t)errno;
#ifdef SO_NOSIGPIPE
    int on = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof on) != 0)
        return -(int64_t)errno;
#else
    (void)fd;
#endif
    return 0;
}

/* A writable connecting socket can have failed. SO_ERROR is authoritative. */
int64_t idris_http2_connect_status(int fd) {
    int error = 0;
    socklen_t size = sizeof error;
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) != 0)
        return -(int64_t)errno;
    return -(int64_t)error;
}


/* POSIX async pollers may allow only one registration per descriptor.
 * Separate read/write readiness, or competing accepts, using owning duplicates. */
int64_t idris_http2_duplicate(int fd) {
#ifdef F_DUPFD_CLOEXEC
    int copy = fcntl(fd, F_DUPFD_CLOEXEC, 0);
    return copy < 0 ? -(int64_t)errno : (int64_t)copy;
#else
    int copy = dup(fd);
    if (copy < 0) return -(int64_t)errno;
    if (fcntl(copy, F_SETFD, FD_CLOEXEC) < 0) {
        int err = errno;
        close(copy);
        return -(int64_t)err;
    }
    return copy;
#endif
}

/* The upstream POSIX package does not expose POLLNVAL. */
uint32_t idris_http2_poll_invalid(void) {
    return (uint32_t)POLLNVAL;
}

/* Preserve the read direction while finishing the local write direction. */
int64_t idris_http2_shutdown_write(int fd) {
    return shutdown(fd, SHUT_WR) < 0 ? -(int64_t)errno : 0;
}
