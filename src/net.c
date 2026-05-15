/* Sockets that block the task, not the thread: try the call, and if it would
 * block, park until the poller says it is worth trying again. */
#include "internal.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/*
 * System calls are wrapped so that errno is read before any chance to migrate
 * to another thread. glibc declares __errno_location() const, so if a function
 * contained both a park and two uses of errno, the compiler could reuse the
 * first thread's address on the second thread.
 */
#define WRAP __attribute__((noinline)) static
WRAP ssize_t sys_read(int fd, void *b, size_t n) {
    ssize_t r;
    do r = read(fd, b, n); while (r < 0 && errno == EINTR);
    return r < 0 ? -errno : r;
}
WRAP ssize_t sys_write(int fd, const void *b, size_t n) {
    ssize_t r;
    do r = write(fd, b, n); while (r < 0 && errno == EINTR);
    return r < 0 ? -errno : r;
}
WRAP int prepare(int fd) {
    int on = 1;
    if (fcntl(fd, F_SETFL, O_NONBLOCK) != 0 || fcntl(fd, F_SETFD, FD_CLOEXEC) != 0) {
        int e = -errno;
        close(fd);
        return e;
    }
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    return fd;
}
WRAP int sys_accept(int fd) {
    int c;
    do c = accept(fd, NULL, NULL); while (c < 0 && (errno == EINTR || errno == ECONNABORTED));
    return c < 0 ? -errno : prepare(c);
}

typedef struct { int fd; bool write; int err; } fd_wait;
static bool commit_fd(task *t, void *arg) {
    fd_wait *w = arg;
    int err = poller_arm(w->fd, w->write, t);
    if (!err) return true; /* w may already be gone */
    w->err = err;
    return false;
}
static int wait_fd(int fd, bool write) {
    fd_wait w = {.fd = fd, .write = write};
    strand_park(commit_fd, &w);
    return w.err;
}
static bool blocked(ssize_t r) { return r == -EAGAIN || r == -EWOULDBLOCK; }

ssize_t strand_read(int fd, void *buf, size_t n) {
    for (;;) {
        ssize_t r = sys_read(fd, buf, n);
        if (!blocked(r)) return r;
        int e = wait_fd(fd, false);
        if (e) return e;
    }
}
ssize_t strand_write(int fd, const void *buf, size_t n) {
    for (size_t off = 0; off < n;) {
        ssize_t r = sys_write(fd, (const char *)buf + off, n - off);
        if (r >= 0) {
            off += (size_t)r;
            continue;
        }
        int e = blocked(r) ? wait_fd(fd, true) : (int)r;
        if (e) return e;
    }
    return (ssize_t)n;
}
int strand_accept(int fd) {
    for (;;) {
        int c = sys_accept(fd);
        if (!blocked(c)) return c;
        int e = wait_fd(fd, false);
        if (e) return e;
    }
}

static int address(const char *host, uint16_t port, struct sockaddr_storage *ss, socklen_t *len) {
    memset(ss, 0, sizeof *ss);
    struct sockaddr_in *a4 = (struct sockaddr_in *)ss;
    struct sockaddr_in6 *a6 = (struct sockaddr_in6 *)ss;
    if (inet_pton(AF_INET, host, &a4->sin_addr) == 1) {
        a4->sin_family = AF_INET;
        a4->sin_port = htons(port);
        *len = sizeof *a4;
        return 0;
    }
    if (inet_pton(AF_INET6, host, &a6->sin6_addr) == 1) {
        a6->sin6_family = AF_INET6;
        a6->sin6_port = htons(port);
        *len = sizeof *a6;
        return 0;
    }
    return -EINVAL;
}
WRAP int open_socket(int family) {
    int fd = socket(family, SOCK_STREAM, 0);
    return fd < 0 ? -errno : prepare(fd);
}

int strand_listen(const char *host, uint16_t port, int backlog) {
    struct sockaddr_storage ss;
    socklen_t len;
    int e = address(host, port, &ss, &len), on = 1;
    if (e) return e;
    int fd = open_socket(ss.ss_family);
    if (fd < 0) return fd;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
    if (bind(fd, (struct sockaddr *)&ss, len) == 0 && listen(fd, backlog) == 0) return fd;
    e = -errno;
    close(fd);
    return e;
}
WRAP int start_connect(int fd, const struct sockaddr_storage *ss, socklen_t len) {
    return connect(fd, (const struct sockaddr *)ss, len) == 0 ? 0 : -errno;
}
int strand_dial(const char *host, uint16_t port) {
    struct sockaddr_storage ss;
    socklen_t len;
    int e = address(host, port, &ss, &len);
    if (e) return e;
    int fd = open_socket(ss.ss_family);
    if (fd < 0) return fd;
    e = start_connect(fd, &ss, len);
    if (e == -EINPROGRESS || e == -EINTR) {
        e = wait_fd(fd, true);
        if (!e) { /* writable means finished, not necessarily succeeded */
            socklen_t n = sizeof e;
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &e, &n) != 0) e = EIO;
            e = -e;
        }
    }
    if (!e) return fd;
    close(fd);
    return e;
}
int strand_port(int fd) {
    struct sockaddr_storage ss;
    socklen_t len = sizeof ss;
    if (getsockname(fd, (struct sockaddr *)&ss, &len) != 0) return -errno;
    return ntohs(ss.ss_family == AF_INET6 ? ((struct sockaddr_in6 *)&ss)->sin6_port
                                          : ((struct sockaddr_in *)&ss)->sin_port);
}
void strand_close(int fd) { close(fd); }
