/* The poller: one thread that waits for descriptors (kqueue or epoll) and
 * timers, and readies the tasks waiting for them. */
#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/epoll.h>
#else
#include <sys/event.h>
#endif

static struct {
    int fd;      /* kqueue or epoll instance */
    int wake[2]; /* pipe: interrupts the wait when an earlier timer appears */
    pthread_t thread;
    _Atomic bool stop;
    /* Arming a descriptor happens before its event is delivered, but only the
     * kernel knows that. Bumping this before arming (release) and reading it
     * after waiting (acquire) states the same ordering in terms of the C
     * memory model, so the poller may touch what the task wrote. */
    _Atomic uint64_t armed;

    spin lock;     /* guards the heap; it also orders firing against cancel */
    timer **heap;  /* min-heap on when_ns, positions stored in the timers */
    int n, cap;
} P;

int64_t now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
int64_t strand_now_ms(void) { return now_ns() / 1000000; }

/* ---- timer heap ---- */

static void place(timer *t, int i) {
    P.heap[i] = t;
    t->pos = i;
}
static void sift_up(timer *t, int i) {
    for (; i > 0 && P.heap[(i - 1) / 2]->when_ns > t->when_ns; i = (i - 1) / 2)
        place(P.heap[(i - 1) / 2], i);
    place(t, i);
}
static void sift_down(timer *t, int i) {
    for (int c; (c = 2 * i + 1) < P.n; i = c) {
        if (c + 1 < P.n && P.heap[c + 1]->when_ns < P.heap[c]->when_ns) c++;
        if (P.heap[c]->when_ns >= t->when_ns) break;
        place(P.heap[c], i);
    }
    place(t, i);
}
static void heap_remove(timer *t) {
    int i = t->pos;
    timer *last = P.heap[--P.n];
    t->pos = -1;
    if (last == t) return;
    if (i > 0 && P.heap[(i - 1) / 2]->when_ns > last->when_ns) sift_up(last, i);
    else sift_down(last, i);
}

static void interrupt(void) {
    /* A full pipe already guarantees a wakeup. */
    while (write(P.wake[1], "", 1) < 0 && errno == EINTR) {}
}

void timer_arm(timer *t) {
    strand_pending_add(1);
    spin_lock(&P.lock);
    if (P.n == P.cap) {
        P.cap = P.cap * 2 + 64;
        timer **h = realloc(P.heap, (size_t)P.cap * sizeof *h);
        if (!h) { fputs("strand: out of memory\n", stderr); abort(); }
        P.heap = h;
    }
    sift_up(t, P.n++);
    bool earliest = t->pos == 0;
    spin_unlock(&P.lock); /* t may be gone after this */
    if (earliest) interrupt();
}

void timer_cancel(timer *t) {
    spin_lock(&P.lock);
    bool armed = t->pos >= 0;
    if (armed) heap_remove(t);
    spin_unlock(&P.lock);
    if (armed) strand_pending_add(-1);
}

/* Fire what is due; return milliseconds until the next timer, or -1. */
static int run_timers(void) {
    for (;;) {
        spin_lock(&P.lock);
        timer *t = P.n ? P.heap[0] : NULL;
        int64_t wait = t ? t->when_ns - now_ns() : 0;
        if (!t || wait > 0) {
            spin_unlock(&P.lock);
            if (!t) return -1;
            wait = (wait + 999999) / 1000000; /* round up: never wake early */
            return wait > 3600000 ? 3600000 : (int)wait;
        }
        heap_remove(t);
        /* Decide the race with other wakers while holding the lock. A task
         * whose select ends some other way passes through timer_cancel, and
         * so cannot discard the timer under our feet. */
        task *wake = claim(t->sel, -1) ? t->t : NULL;
        spin_unlock(&P.lock);
        if (wake) strand_ready(wake);
        strand_pending_add(-1);
    }
}

static bool commit_sleep(task *t, void *arg) {
    (void)t;
    timer_arm(arg);
    return true;
}
void strand_sleep_ms(int64_t ms) {
    if (ms <= 0) { strand_yield(); return; }
    timer t = {.when_ns = now_ns() + ms * 1000000, .t = strand_current(), .pos = -1};
    strand_park(commit_sleep, &t);
}

/* ---- descriptors ---- */

/* Interest is one-shot, so each wait yields exactly one wakeup and a busy
 * descriptor cannot flood the poller. */
#ifdef __linux__
#ifdef STRAND_TSAN
/* The woken task may close fd before epoll_ctl has even returned here. That is
 * harmless, but ThreadSanitizer's epoll_ctl wrapper reports it as a race on
 * the descriptor; go around the wrapper. */
#include <sys/syscall.h>
#define epoll_ctl(...) syscall(SYS_epoll_ctl, __VA_ARGS__)
#endif
int poller_arm(int fd, bool wr, task *t) {
    struct epoll_event e = {.events = (wr ? EPOLLOUT : EPOLLIN | EPOLLRDHUP) | EPOLLONESHOT, .data.ptr = t};
    strand_pending_add(1);
    atomic_fetch_add_explicit(&P.armed, 1, memory_order_release);
    if (epoll_ctl(P.fd, EPOLL_CTL_MOD, fd, &e) == 0 ||
        (errno == ENOENT && epoll_ctl(P.fd, EPOLL_CTL_ADD, fd, &e) == 0))
        return 0;
    int err = -errno;
    strand_pending_add(-1);
    return err;
}
static int wait_events(task **out, int max, int ms) {
    struct epoll_event e[64];
    int n = epoll_wait(P.fd, e, max < 64 ? max : 64, ms);
    for (int i = 0; i < n; i++) out[i] = e[i].data.ptr;
    return n;
}
static int poller_open(void) {
    if ((P.fd = epoll_create1(EPOLL_CLOEXEC)) < 0) return -errno;
    struct epoll_event e = {.events = EPOLLIN, .data.ptr = NULL};
    return epoll_ctl(P.fd, EPOLL_CTL_ADD, P.wake[0], &e) == 0 ? 0 : -errno;
}
#else
int poller_arm(int fd, bool wr, task *t) {
    struct kevent e;
    EV_SET(&e, fd, wr ? EVFILT_WRITE : EVFILT_READ, EV_ADD | EV_ONESHOT, 0, 0, t);
    strand_pending_add(1);
    atomic_fetch_add_explicit(&P.armed, 1, memory_order_release);
    if (kevent(P.fd, &e, 1, NULL, 0, NULL) == 0) return 0;
    int err = -errno;
    strand_pending_add(-1);
    return err;
}
static int wait_events(task **out, int max, int ms) {
    struct kevent e[64];
    struct timespec ts = {ms / 1000, (long)(ms % 1000) * 1000000};
    int n = kevent(P.fd, NULL, 0, e, max < 64 ? max : 64, ms < 0 ? NULL : &ts);
    for (int i = 0; i < n; i++) out[i] = e[i].udata;
    return n;
}
static int poller_open(void) {
    if ((P.fd = kqueue()) < 0) return -errno;
    struct kevent e;
    EV_SET(&e, P.wake[0], EVFILT_READ, EV_ADD, 0, 0, NULL);
    return kevent(P.fd, &e, 1, NULL, 0, NULL) == 0 ? 0 : -errno;
}
#endif

static void *poller_main(void *arg) {
    (void)arg;
    while (!atomic_load(&P.stop)) {
        task *ready[64];
        int n = wait_events(ready, 64, run_timers());
        (void)atomic_load_explicit(&P.armed, memory_order_acquire);
        for (int i = 0; i < n; i++) {
            if (ready[i]) {
                strand_ready(ready[i]);
                strand_pending_add(-1); /* after it is visible in a queue */
            } else {
                char junk[256];
                while (read(P.wake[0], junk, sizeof junk) > 0) {}
            }
        }
    }
    return NULL;
}

int poller_start(void) {
    P.n = P.cap = 0;
    P.heap = NULL;
    P.fd = -1;
    atomic_store(&P.stop, false);
    if (pipe(P.wake) != 0) return -errno;
    for (int i = 0; i < 2; i++) {
        fcntl(P.wake[i], F_SETFL, O_NONBLOCK);
        fcntl(P.wake[i], F_SETFD, FD_CLOEXEC);
    }
    int err = poller_open();
    if (!err) err = -pthread_create(&P.thread, NULL, poller_main, NULL);
    if (err) {
        if (P.fd >= 0) close(P.fd);
        close(P.wake[0]);
        close(P.wake[1]);
    }
    return err;
}

void poller_stop(void) {
    atomic_store(&P.stop, true);
    interrupt();
    pthread_join(P.thread, NULL);
    close(P.fd);
    close(P.wake[0]);
    close(P.wake[1]);
    free(P.heap);
}
