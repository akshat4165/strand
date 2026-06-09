/* HTTP load generator. loadgen PORT [PATH] [CONNECTIONS] [SECONDS] */
#include "strand.h"

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static uint16_t port;
static const char *path = "/";
static int conns = 100, secs = 3;
static int64_t deadline;
static _Atomic long done, failed;
static _Atomic long hist[2000]; /* latency, 10 us buckets */

static int64_t us(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000 + t.tv_nsec / 1000;
}

static void connection(void *arg) {
    (void)arg;
    char req[512], buf[4096];
    int n = snprintf(req, sizeof req, "GET %s HTTP/1.1\r\nHost: localhost\r\n\r\n", path);
    int fd = strand_dial("127.0.0.1", port);
    if (fd < 0) { atomic_fetch_add(&failed, 1); return; }
    while (us() < deadline) {
        int64_t t = us();
        size_t have = 0, want = 0;
        bool ok = strand_write(fd, req, (size_t)n) == n;
        while (ok && (!want || have < want)) {
            ssize_t r = strand_read(fd, buf + have, sizeof buf - 1 - have);
            if (r <= 0) { ok = false; break; }
            buf[have += (size_t)r] = 0;
            char *end = strstr(buf, "\r\n\r\n"), *cl = strstr(buf, "Content-Length: ");
            if (end && cl) want = (size_t)(end + 4 - buf) + strtoul(cl + 16, NULL, 10);
        }
        if (!ok) { atomic_fetch_add(&failed, 1); break; }
        int64_t b = (us() - t) / 10;
        atomic_fetch_add(&hist[b < 1999 ? b : 1999], 1);
        atomic_fetch_add(&done, 1);
    }
    strand_close(fd);
}
static void start(void *arg) {
    (void)arg;
    deadline = us() + (int64_t)secs * 1000000;
    for (int i = 0; i < conns; i++) strand_go(connection, NULL);
}
static double pct(double p) {
    long want = (long)((double)done * p), seen = 0;
    int i = 0;
    while (i < 1999 && (seen += hist[i]) <= want) i++;
    return (double)i / 100;
}

int main(int argc, char **argv) {
    if (argc < 2) { fputs("usage: loadgen PORT [PATH] [CONNECTIONS] [SECONDS]\n", stderr); return 2; }
    port = (uint16_t)strtoul(argv[1], NULL, 10);
    if (argc > 2) path = argv[2];
    if (argc > 3) conns = atoi(argv[3]);
    if (argc > 4) secs = atoi(argv[4]);
    if (conns < 1 || secs < 1) return 2;
    strand_run(start, NULL, NULL, NULL);
    printf("%d connections, %d s: %.0f requests/s, %ld failed\n", conns, secs, (double)done / secs,
           (long)failed);
    printf("latency ms: p50 %.2f  p90 %.2f  p99 %.2f\n", pct(.5), pct(.9), pct(.99));
    return failed || !done;
}
