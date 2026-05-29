/*
 * A small HTTP/1.1 server with keep-alive and pipelining. httpd [PORT]
 *
 * One task per connection, written as a plain loop: read a request, write a
 * response. Compare with the state machine an event-driven server needs.
 */
#include "strand.h"

#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

static _Atomic long requests, connections;

static bool respond(int fd, const char *status, const char *type, const char *body, bool keep) {
    char out[2048];
    int n = snprintf(out, sizeof out,
                     "HTTP/1.1 %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\nConnection: %s\r\n\r\n%s",
                     status, type, strlen(body), keep ? "keep-alive" : "close", body);
    return strand_write(fd, out, (size_t)n) == n;
}

/* Handle one request, given its NUL-terminated head. */
static bool handle(int fd, char *head) {
    char method[8], path[256], version[16];
    if (sscanf(head, "%7s %255s %15s", method, path, version) != 3)
        return respond(fd, "400 Bad Request", "text/plain", "bad request\n", false) && false;
    bool keep = strcmp(version, "HTTP/1.1") == 0;
    for (char *l = strstr(head, "\r\n"); l; l = strstr(l + 2, "\r\n")) {
        if (!strncasecmp(l + 2, "connection:", 11)) keep = strstr(l + 13, "close") == NULL;
        /* Bodies are not supported; pretending otherwise would let one request
         * smuggle in another. */
        if (!strncasecmp(l + 2, "content-length:", 15) || !strncasecmp(l + 2, "transfer-encoding:", 18))
            return respond(fd, "413 Content Too Large", "text/plain", "no bodies\n", false) && false;
    }
    atomic_fetch_add(&requests, 1);
    char body[256];
    bool sent;
    if (strcmp(method, "GET") != 0) {
        sent = respond(fd, "405 Method Not Allowed", "text/plain", "GET only\n", keep);
    } else if (!strcmp(path, "/")) {
        sent = respond(fd, "200 OK", "text/plain", "hello from strand\n", keep);
    } else if (!strcmp(path, "/slow")) {
        strand_sleep_ms(200); /* blocks this connection and nothing else */
        sent = respond(fd, "200 OK", "text/plain", "worth the wait\n", keep);
    } else if (!strcmp(path, "/stats")) {
        snprintf(body, sizeof body, "{\"requests\":%ld,\"open_connections\":%ld}\n",
                 atomic_load(&requests), atomic_load(&connections));
        sent = respond(fd, "200 OK", "application/json", body, keep);
    } else {
        sent = respond(fd, "404 Not Found", "text/plain", "not found\n", keep);
    }
    return sent && keep;
}

static void serve(void *arg) {
    int fd = (int)(intptr_t)arg;
    char buf[8192];
    size_t len = 0;
    atomic_fetch_add(&connections, 1);
    for (bool open = true; open;) {
        buf[len] = 0;
        char *end = strstr(buf, "\r\n\r\n");
        if (end) {
            size_t used = (size_t)(end - buf) + 4;
            *end = 0;
            open = handle(fd, buf);
            memmove(buf, buf + used, len -= used);
            continue;
        }
        if (len == sizeof buf - 1) {
            respond(fd, "431 Request Header Fields Too Large", "text/plain", "too large\n", false);
            break;
        }
        ssize_t n = strand_read(fd, buf + len, sizeof buf - 1 - len);
        if (n <= 0) break;
        len += (size_t)n;
    }
    atomic_fetch_sub(&connections, 1);
    strand_close(fd);
}

static void listener(void *arg) {
    int fd = strand_listen("127.0.0.1", (uint16_t)(uintptr_t)arg, 1024);
    if (fd < 0) {
        fprintf(stderr, "httpd: listen: %s\n", strerror(-fd));
        exit(1);
    }
    printf("listening on http://127.0.0.1:%d\n", strand_port(fd));
    fflush(stdout);
    for (;;) {
        int c = strand_accept(fd);
        if (c < 0) strand_sleep_ms(10); /* out of descriptors: let some close */
        else if (strand_go(serve, (void *)(intptr_t)c) != 0) strand_close(c);
    }
}

int main(int argc, char **argv) {
    long port = argc > 1 ? strtol(argv[1], NULL, 10) : 8080;
    return strand_run(listener, (void *)(uintptr_t)port, NULL, NULL) ? 1 : 0;
}
