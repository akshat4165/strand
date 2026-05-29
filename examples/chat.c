/*
 * A line-based chat server: try it with `nc 127.0.0.1 7000`. chat [PORT]
 *
 * One hub task owns the member list, so there are no locks: everything reaches
 * it as a message. Each client has a reader task and a writer task. The hub
 * never blocks on a client; one whose outbox is full is disconnected.
 */
#include "strand.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum { LINE = 512, OUTBOX = 64, MAX_CLIENTS = 256 };

typedef struct { char text[LINE]; } line;
typedef struct { int rfd, wfd; char name[32]; strand_chan *out; strand_group io; } client;
typedef struct { enum { JOIN, SAY, LEAVE } type; client *from; line msg; } event;

static strand_chan *events;

static void writer(void *arg) {
    client *c = arg;
    bool ok = true;
    /* Keep draining after a write error, until the hub closes the channel. */
    for (line l; chan_recv(c->out, &l);)
        if (ok && strand_write(c->wfd, l.text, strlen(l.text)) < 0) ok = false;
    shutdown(c->wfd, SHUT_RDWR); /* unblocks the reader if we were kicked */
    strand_group_done(&c->io);
}

/* Read one line; false at end of input. Excess length is discarded. */
static bool read_line(int fd, char *buf, size_t *have, char *out, size_t cap) {
    for (;;) {
        char *nl = memchr(buf, '\n', *have);
        if (nl) {
            size_t n = (size_t)(nl - buf), used = n + 1;
            if (n && buf[n - 1] == '\r') n--;
            if (n > cap - 1) n = cap - 1;
            memcpy(out, buf, n);
            out[n] = 0;
            memmove(buf, buf + used, *have -= used);
            return true;
        }
        if (*have == LINE) *have = 0;
        ssize_t r = strand_read(fd, buf + *have, LINE - *have);
        if (r <= 0) return false;
        *have += (size_t)r;
    }
}

static void session(void *arg) {
    client *c = arg;
    char buf[LINE], text[400];
    size_t have = 0;
    strand_write(c->rfd, "name? ", 6);
    if (read_line(c->rfd, buf, &have, c->name, sizeof c->name) && c->name[0]) {
        event e = {.type = JOIN, .from = c};
        strand_group_add(&c->io, 1);
        strand_go(writer, c);
        chan_send(events, &e);
        while (read_line(c->rfd, buf, &have, text, sizeof text)) {
            if (!text[0]) continue;
            e.type = SAY;
            snprintf(e.msg.text, LINE, "%s: %s\n", c->name, text);
            chan_send(events, &e);
        }
        e.type = LEAVE;
        chan_send(events, &e);
        strand_group_wait(&c->io); /* the hub is done with c once out is closed */
    }
    strand_close(c->rfd);
    strand_close(c->wfd);
    chan_free(c->out);
    free(c);
}

static void hub(void *arg) {
    (void)arg;
    client *members[MAX_CLIENTS];
    int n = 0;
    for (event e; chan_recv(events, &e);) {
        int at = 0;
        while (at < n && members[at] != e.from) at++;
        if (e.type == JOIN) {
            if (n == MAX_CLIENTS) { chan_close(e.from->out); continue; }
            snprintf(e.msg.text, LINE, "* %s joined\n", e.from->name);
            members[n++] = e.from;
        } else if (at == n) {
            continue; /* already kicked */
        } else if (e.type == LEAVE) {
            snprintf(e.msg.text, LINE, "* %s left\n", e.from->name);
            chan_close(e.from->out);
            members[at] = members[--n];
        }
        for (int i = 0; i < n; i++) {
            strand_case send = {members[i]->out, &e.msg, true, false};
            if (e.type == SAY && members[i] == e.from) continue;
            if (strand_select(&send, 1, 0) == 0) continue;
            chan_close(members[i]->out); /* too slow to keep up */
            members[i--] = members[--n];
        }
    }
}

static void server(void *arg) {
    int fd = strand_listen("127.0.0.1", (uint16_t)(uintptr_t)arg, 128);
    if (fd < 0) { fprintf(stderr, "chat: listen: %s\n", strerror(-fd)); exit(1); }
    events = chan_new(sizeof(event), 128);
    strand_go(hub, NULL);
    printf("chat on 127.0.0.1:%d\n", strand_port(fd));
    fflush(stdout);
    for (;;) {
        int s = strand_accept(fd);
        if (s < 0) { strand_sleep_ms(10); continue; }
        client *c = calloc(1, sizeof *c);
        if (!c) { strand_close(s); continue; }
        c->rfd = s;
        c->wfd = dup(s); /* reader and writer wait independently */
        c->out = chan_new(sizeof(line), OUTBOX);
        if (c->wfd < 0 || !c->out || strand_go(session, c) != 0) exit(1);
    }
}

int main(int argc, char **argv) {
    long port = argc > 1 ? strtol(argv[1], NULL, 10) : 7000;
    return strand_run(server, (void *)(uintptr_t)port, NULL, NULL) ? 1 : 0;
}
