#ifndef STRAND_INTERNAL_H
#define STRAND_INTERNAL_H

#include "strand.h"

#include <stdatomic.h>

#if defined(__has_feature)
#if __has_feature(address_sanitizer)
#define STRAND_ASAN 1
#endif
#if __has_feature(thread_sanitizer)
#define STRAND_TSAN 1
#endif
#endif
#if defined(__SANITIZE_ADDRESS__) && !defined(STRAND_ASAN)
#define STRAND_ASAN 1
#endif
#if defined(__SANITIZE_THREAD__) && !defined(STRAND_TSAN)
#define STRAND_TSAN 1
#endif

typedef struct task task;

/*
 * Suspending a task.
 *
 * The danger is being woken too early: once a task is visible on a wait queue,
 * another worker may resume it, and if that happens before its registers are
 * saved, two threads run on one stack. So a task never publishes itself.
 * strand_park switches to the worker's own stack first, and only then calls
 * commit(t, arg) there, which releases the lock guarding the queue or arms the
 * event. From that moment t may already be running elsewhere, so commit must
 * not touch it, or anything on its stack, again.
 *
 * If commit returns false the task was not published and resumes at once.
 */
typedef bool (*commit_fn)(task *t, void *arg);
void strand_park(commit_fn commit, void *arg);
void strand_ready(task *t); /* make a parked task runnable, from any thread */
task *strand_current(void);
uint32_t strand_random(void);

/* Tasks waiting on the poller. While nonzero, "everyone is blocked" is not a
 * deadlock. Decrement only after readying the task. */
void strand_pending_add(int d);

/* A spinlock, held only for a few instructions. Not a pthread mutex because
 * it is taken on a task's stack and released in commit on the worker's. */
typedef _Atomic uint32_t spin;
void spin_lock(spin *l);
static inline void spin_unlock(spin *l) { atomic_store_explicit(l, 0, memory_order_release); }

/* ---- wait queues ---- */

/* Shared by all the queues one select waits on; whoever flips `fired` first
 * owns the wakeup. */
typedef struct { _Atomic bool fired; int winner; } selection;

typedef struct strand_waiter {
    task *t;
    void *elem;
    selection *sel; /* NULL when waiting on a single thing */
    int index;
    bool ok, linked;
    struct strand_waiter *next, *prev;
} waiter;

static inline bool claim(selection *s, int winner) {
    bool no = false;
    if (!s) return true;
    if (!atomic_compare_exchange_strong(&s->fired, &no, true)) return false;
    s->winner = winner;
    return true;
}

/* ---- poller ---- */

typedef struct {
    int64_t when_ns;
    task *t;
    selection *sel; /* NULL for a plain sleep */
    int pos;        /* index in the heap, -1 once out of it */
} timer;

int poller_start(void); /* 0 or -errno */
void poller_stop(void);
int64_t now_ns(void);
void timer_arm(timer *t);
void timer_cancel(timer *t); /* afterwards the poller will not touch *t */
/* Ready task t when fd becomes readable/writable. 0 or -errno. */
int poller_arm(int fd, bool write, task *t);

#endif
