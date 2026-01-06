/*
 * strand - lightweight tasks for C.
 *
 * Write straightforward blocking code; run hundreds of thousands of them on a
 * few OS threads. Tasks communicate through channels, and socket calls that
 * would block suspend only the calling task.
 *
 * Except for strand_run and the chan_new/chan_free pair, every function must be
 * called from inside a task. A task may resume on a different OS thread after
 * any call here, so do not hold a pthread mutex, or a pointer to thread-local
 * data (errno included), across one.
 */
#ifndef STRAND_H
#define STRAND_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

typedef struct {
    int threads;       /* worker threads; default: number of CPUs */
    size_t stack_size; /* per task, default 64 KiB; overflow hits a guard page */
} strand_options;

typedef struct {
    uint64_t spawned, switches, steals, sleeps;
} strand_stats;

/* Run fn(arg) as the first task and return once every task has finished.
 * opts and stats may be NULL. Returns 0, or -errno if startup failed.
 * If all tasks are blocked with nothing left to wake them, prints a
 * diagnostic and aborts. SIGPIPE is ignored from here on. */
int strand_run(void (*fn)(void *), void *arg, const strand_options *opts, strand_stats *stats);

/* Start a task. Returns 0 or -ENOMEM. */
int strand_go(void (*fn)(void *), void *arg);
void strand_yield(void);
void strand_sleep_ms(int64_t ms);
int64_t strand_now_ms(void); /* monotonic */

/* ---- channels ---- */
typedef struct strand_chan strand_chan;

/* A channel of fixed-size elements. capacity 0: sender and receiver meet. */
strand_chan *chan_new(size_t elem_size, size_t capacity);
void chan_free(strand_chan *c);
/* Blocks while full. false: the channel is closed, nothing was sent. */
bool chan_send(strand_chan *c, const void *elem);
/* Blocks while empty. false: closed and drained. */
bool chan_recv(strand_chan *c, void *elem);
/* Wakes every waiter. Buffered elements can still be received. */
void chan_close(strand_chan *c);

typedef struct {
    strand_chan *ch;
    void *elem; /* source for a send, destination for a receive */
    bool send;
    bool ok;    /* set on return: false if the channel was closed */
} strand_case;
enum { STRAND_SELECT_MAX = 16 };

/* Wait until one of n cases can proceed and perform exactly that one. If
 * several can, one is chosen at random. timeout_ms: -1 waits forever, 0 never
 * waits. Returns the index of the case, or -1 on timeout. */
int strand_select(strand_case *cases, int n, int64_t timeout_ms);

/* ---- synchronisation; zero-initialise ---- */
struct strand_waiter;
typedef struct {
    _Atomic uint32_t lock;
    bool held;
    struct strand_waiter *head, *tail;
} strand_mutex;
void strand_mutex_lock(strand_mutex *m);
void strand_mutex_unlock(strand_mutex *m);

typedef struct {
    _Atomic uint32_t lock;
    int64_t n;
    struct strand_waiter *head, *tail;
} strand_group;
void strand_group_add(strand_group *g, int64_t n);
void strand_group_done(strand_group *g);
void strand_group_wait(strand_group *g); /* until the count is zero */

/* ---- sockets: results are >= 0, or -errno ----
 * At most one task may wait on a given descriptor at a time. */
int strand_listen(const char *host, uint16_t port, int backlog); /* port 0: any */
int strand_accept(int fd);
int strand_dial(const char *host, uint16_t port); /* numeric address */
ssize_t strand_read(int fd, void *buf, size_t n);
ssize_t strand_write(int fd, const void *buf, size_t n); /* writes all of it */
int strand_port(int fd); /* local port of a socket */
void strand_close(int fd);

#endif
