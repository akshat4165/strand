/* Tasks, workers and the scheduler. */
#include "internal.h"
#include "deque.h"

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#ifdef STRAND_ASAN
#include <sanitizer/asan_interface.h>
#include <sanitizer/common_interface_defs.h>
#endif
#ifdef STRAND_TSAN
#include <sanitizer/tsan_interface.h>
#endif

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif

struct task {
    void *sp; /* valid while suspended */
    void (*fn)(void *);
    void *arg;
    commit_fn commit; /* what to do once switched out; NULL: finished */
    void *commit_arg;
    task *next; /* global queue or free list */
    char *map;  /* guard page, then the stack */
    size_t map_size;
#ifdef STRAND_ASAN
    void *fake;
#endif
#ifdef STRAND_TSAN
    void *fiber;
#endif
};

enum { LOCAL_FREE_MAX = 64, GLOBAL_FREE_MAX = 4096, SPIN_ROUNDS = 40 };

typedef struct {
    deque dq;
    void *sp; /* the scheduler loop's own context */
    task *cur;
    task *free;
    int nfree;
    uint32_t rng, tick;
    pthread_t thread;
    strand_stats stats;
#ifdef STRAND_ASAN
    void *fake;
    const void *stack;
    size_t stack_size;
#endif
#ifdef STRAND_TSAN
    void *fiber;
#endif
} worker;

static struct {
    worker *w;
    int n;
    size_t stack_size, page;

    spin qlock; /* global queue: overflow, yields, and wakeups by the poller */
    task *qhead, *qtail;
    _Atomic int64_t qlen;

    _Atomic int64_t live;    /* tasks not yet finished */
    _Atomic int64_t pending; /* tasks the poller will wake */
    _Atomic int spinning;    /* workers looking for work */
    _Atomic int idle;        /* workers asleep, or about to be */
    pthread_mutex_t mu;
    pthread_cond_t cv;

    spin flock;
    task *free;
    int nfree;
} rt;

void strand_switch(void **save_sp, void *load_sp);
void strand_boot(void);
void strand_task_main(task *t);

/*
 * The current worker. It must be looked up afresh after every switch, because
 * a task can migrate. Compilers assume a thread-local's address is fixed
 * within a function and will happily cache it across the switch, hence
 * noinline; the empty asm stops them from deducing the function is pure.
 */
static _Thread_local worker *tls_worker;
static __attribute__((noinline)) worker *self(void) {
    __asm__ volatile("");
    return tls_worker;
}

static inline void cpu_relax(void) {
#if defined(__aarch64__)
    __asm__ volatile("yield");
#else
    __asm__ volatile("pause");
#endif
}

void spin_lock(spin *l) {
    for (int n = 0; atomic_exchange_explicit(l, 1, memory_order_acquire); n++)
        while (atomic_load_explicit(l, memory_order_relaxed)) {
            if (++n < 200) cpu_relax();
            else sched_yield(); /* the holder was probably preempted */
        }
}

static uint32_t next_random(uint32_t *s) {
    *s ^= *s << 13;
    *s ^= *s >> 17;
    *s ^= *s << 5;
    return *s;
}
uint32_t strand_random(void) { return next_random(&self()->rng); }
task *strand_current(void) { return self()->cur; }
void strand_pending_add(int d) { atomic_fetch_add(&rt.pending, d); }

/* ---- run queues ---- */

static void global_push(task *t) {
    t->next = NULL;
    spin_lock(&rt.qlock);
    if (rt.qtail) rt.qtail->next = t;
    else rt.qhead = t;
    rt.qtail = t;
    atomic_fetch_add(&rt.qlen, 1);
    spin_unlock(&rt.qlock);
}

/* Take one task, and move a fair share more into the local deque so that the
 * global lock is not visited for each. */
static task *global_pop(worker *w) {
    if (atomic_load(&rt.qlen) == 0) return NULL;
    spin_lock(&rt.qlock);
    task *t = rt.qhead;
    if (t) {
        int64_t len = atomic_load(&rt.qlen), take = len / rt.n, taken = 1;
        if (take > 32) take = 32;
        rt.qhead = t->next;
        while (taken < take && rt.qhead) {
            task *x = rt.qhead, *next = x->next; /* x is gone once pushed */
            if (!deque_push(&w->dq, x)) break;
            rt.qhead = next;
            taken++;
        }
        if (!rt.qhead) rt.qtail = NULL;
        atomic_fetch_sub(&rt.qlen, taken);
    }
    spin_unlock(&rt.qlock);
    return t;
}

static void wake_worker(void) {
    pthread_mutex_lock(&rt.mu);
    pthread_cond_signal(&rt.cv);
    pthread_mutex_unlock(&rt.mu);
}

/*
 * Work was just queued; make sure someone will run it. This pairs with the
 * end of find_task(): we publish work and then look for sleepers, a worker
 * announces it is going to sleep and then looks for work. The fence makes it
 * impossible for both to miss. A worker that is already searching will find
 * the work itself, so waking another would only add contention.
 */
static void notify(void) {
    atomic_thread_fence(memory_order_seq_cst);
    if (atomic_load(&rt.idle) > 0 && atomic_load(&rt.spinning) == 0) wake_worker();
}

void strand_ready(task *t) {
    worker *w = self();
    if (!w || !deque_push(&w->dq, t)) global_push(t);
    notify();
}

static bool any_work(void) {
    if (atomic_load(&rt.qlen) > 0) return true;
    for (int i = 0; i < rt.n; i++)
        if (!deque_empty(&rt.w[i].dq)) return true;
    return false;
}

static task *steal(worker *w) {
    bool again;
    do {
        again = false;
        uint32_t start = next_random(&w->rng);
        for (int i = 0; i < rt.n; i++) {
            worker *v = &rt.w[(start + (uint32_t)i) % (uint32_t)rt.n];
            task *t = v == w ? NULL : deque_steal(&v->dq, &again);
            if (t) {
                w->stats.steals++;
                return t;
            }
        }
    } while (again);
    return NULL;
}

static void deadlock(int64_t live) {
    fprintf(stderr, "strand: deadlock: all %lld tasks are blocked\n", (long long)live);
    abort();
}

/* The next task to run, or NULL when all tasks have finished. */
static task *find_task(worker *w) {
    for (;;) {
        bool again = false;
        task *t = NULL;
        /* The deque is LIFO, which is good for caches but would let two tasks
         * that keep waking each other starve the rest. Every so often take
         * from the global queue or the old end of the deque instead. */
        uint32_t phase = ++w->tick % 64;
        if (phase == 0) t = global_pop(w);
        else if (phase == 32) t = deque_steal(&w->dq, &again);
        if (t || (t = deque_pop(&w->dq)) || (t = global_pop(w))) return t;

        atomic_fetch_add(&rt.spinning, 1);
        for (int i = 0; i < SPIN_ROUNDS && !t; i++) {
            if (!(t = steal(w)) && !(t = global_pop(w)))
                for (int k = 0; k < 32; k++) cpu_relax();
        }
        int others = atomic_fetch_sub(&rt.spinning, 1) - 1;
        if (t) {
            /* Producers stayed quiet because we were searching. If nobody else
             * is, pass the baton, since there may be more. */
            if (others == 0 && atomic_load(&rt.idle) > 0 && any_work()) wake_worker();
            return t;
        }

        pthread_mutex_lock(&rt.mu);
        int idle = atomic_fetch_add(&rt.idle, 1) + 1;
        int64_t live = atomic_load(&rt.live);
        if (live > 0) {
            int64_t pending = atomic_load(&rt.pending); /* before any_work() */
            if (!any_work()) {
                if (idle == rt.n && pending == 0) deadlock(live);
                w->stats.sleeps++;
                pthread_cond_wait(&rt.cv, &rt.mu);
            }
        }
        atomic_fetch_sub(&rt.idle, 1);
        pthread_mutex_unlock(&rt.mu);
        if (live == 0) return NULL;
    }
}

/* ---- tasks ---- */

static void task_destroy(task *t) {
#ifdef STRAND_TSAN
    __tsan_destroy_fiber(t->fiber);
#endif
    munmap(t->map, t->map_size);
    free(t);
}

/* Stacks are the expensive part, so finished tasks are recycled: first
 * through a private list, then through a shared one. */
static task *task_alloc(void) {
    worker *w = self();
    task *t = NULL;
    if (w && w->free) {
        t = w->free;
        w->free = t->next;
        w->nfree--;
        return t;
    }
    spin_lock(&rt.flock);
    if ((t = rt.free)) {
        rt.free = t->next;
        rt.nfree--;
    }
    spin_unlock(&rt.flock);
    if (t) return t;

    if (!(t = calloc(1, sizeof *t))) return NULL;
    t->map_size = rt.stack_size + rt.page;
    t->map = mmap(NULL, t->map_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (t->map == MAP_FAILED) {
        free(t);
        return NULL;
    }
    if (mprotect(t->map, rt.page, PROT_NONE) != 0) {
        munmap(t->map, t->map_size);
        free(t);
        return NULL;
    }
#ifdef STRAND_TSAN
    t->fiber = __tsan_create_fiber(0);
#endif
    return t;
}

static void task_release(worker *w, task *t) {
    if (w->nfree < LOCAL_FREE_MAX) {
        t->next = w->free;
        w->free = t;
        w->nfree++;
        return;
    }
    spin_lock(&rt.flock);
    bool keep = rt.nfree < GLOBAL_FREE_MAX;
    if (keep) {
        t->next = rt.free;
        rt.free = t;
        rt.nfree++;
    }
    spin_unlock(&rt.flock);
    if (!keep) task_destroy(t);
}

/* Lay out a stack as if the task had called strand_switch from strand_boot. */
static void task_prepare(task *t) {
#ifdef STRAND_ASAN
    __asan_unpoison_memory_region(t->map + rt.page, rt.stack_size); /* old frames */
    t->fake = NULL;
#endif
    uint64_t *sp = (uint64_t *)(void *)(t->map + t->map_size);
#if defined(__aarch64__)
    sp -= 20;
    memset(sp, 0, 160);
    sp[0] = (uint64_t)(uintptr_t)t;            /* x19 */
    sp[11] = (uint64_t)(uintptr_t)strand_boot; /* x30 */
#else
    sp -= 10; /* control words, 6 registers, return address, padding */
    memset(sp, 0, 80);
    uint32_t mxcsr;
    uint16_t cw;
    __asm__ volatile("stmxcsr %0; fnstcw %1" : "=m"(mxcsr), "=m"(cw));
    sp[0] = mxcsr | (uint64_t)cw << 32;
    sp[4] = (uint64_t)(uintptr_t)t;           /* r12 */
    sp[7] = (uint64_t)(uintptr_t)strand_boot; /* leaves rsp 16-aligned */
#endif
    t->sp = sp;
}

static task *task_new(void (*fn)(void *), void *arg) {
    task *t = task_alloc();
    if (!t) return NULL;
    t->fn = fn;
    t->arg = arg;
    task_prepare(t);
    atomic_fetch_add(&rt.live, 1);
    return t;
}

/* ---- switching ---- */

/* On a task's stack: hand the thread back to its scheduler loop. */
static void leave(task *t, bool forever) {
    worker *w = self();
#ifdef STRAND_ASAN
    __sanitizer_start_switch_fiber(forever ? NULL : &t->fake, w->stack, w->stack_size);
#endif
#ifdef STRAND_TSAN
    __tsan_switch_to_fiber(w->fiber, 0);
#endif
    (void)forever;
    strand_switch(&t->sp, w->sp);
    /* Resumed, possibly by another worker: w is stale from here on. */
#ifdef STRAND_ASAN
    w = self();
    __sanitizer_finish_switch_fiber(t->fake, &w->stack, &w->stack_size);
#endif
}

void strand_task_main(task *t) {
#ifdef STRAND_ASAN
    worker *w = self();
    __sanitizer_finish_switch_fiber(NULL, &w->stack, &w->stack_size);
#endif
    t->fn(t->arg);
    t->commit = NULL;
    leave(t, true);
    abort(); /* a finished task was resumed */
}

/* On the scheduler's stack: run t until it switches back. */
static void run_task(worker *w, task *t) {
    do {
        w->cur = t;
        w->stats.switches++;
#ifdef STRAND_ASAN
        __sanitizer_start_switch_fiber(&w->fake, t->map + rt.page, rt.stack_size);
#endif
#ifdef STRAND_TSAN
        __tsan_switch_to_fiber(t->fiber, 0);
#endif
        strand_switch(&w->sp, t->sp);
#ifdef STRAND_ASAN
        __sanitizer_finish_switch_fiber(w->fake, NULL, NULL);
#endif
        w->cur = NULL;
        if (!t->commit) {
            task_release(w, t);
            if (atomic_fetch_sub(&rt.live, 1) == 1) { /* that was the last one */
                pthread_mutex_lock(&rt.mu);
                pthread_cond_broadcast(&rt.cv);
                pthread_mutex_unlock(&rt.mu);
            }
            return;
        }
    } while (!t->commit(t, t->commit_arg));
}

void strand_park(commit_fn commit, void *arg) {
    task *t = strand_current();
    t->commit = commit;
    t->commit_arg = arg;
    leave(t, false);
}

static bool commit_yield(task *t, void *arg) {
    (void)arg;
    global_push(t); /* the back of the shared line: everyone else goes first */
    notify();
    return true;
}
void strand_yield(void) { strand_park(commit_yield, NULL); }

int strand_go(void (*fn)(void *), void *arg) {
    task *t = task_new(fn, arg);
    if (!t) return -ENOMEM;
    self()->stats.spawned++;
    strand_ready(t);
    return 0;
}

/* ---- startup and shutdown ---- */

static void *worker_main(void *arg) {
    worker *w = arg;
    tls_worker = w;
#ifdef STRAND_TSAN
    w->fiber = __tsan_get_current_fiber();
#endif
    for (task *t; (t = find_task(w));) run_task(w, t);
    tls_worker = NULL;
    return NULL;
}

int strand_run(void (*fn)(void *), void *arg, const strand_options *opts, strand_stats *stats) {
    memset(&rt, 0, sizeof rt);
    rt.page = (size_t)sysconf(_SC_PAGESIZE);
    rt.n = opts && opts->threads > 0 ? opts->threads : (int)sysconf(_SC_NPROCESSORS_ONLN);
    if (rt.n < 1) rt.n = 1;
    size_t stack = opts && opts->stack_size ? opts->stack_size : 64 << 10;
#if defined(STRAND_ASAN) || defined(STRAND_TSAN)
    if (stack < 256 << 10) stack = 256 << 10; /* instrumented frames are bigger */
#endif
    if (stack < 16 << 10) stack = 16 << 10;
    rt.stack_size = (stack + rt.page - 1) / rt.page * rt.page;
    pthread_mutex_init(&rt.mu, NULL);
    pthread_cond_init(&rt.cv, NULL);
    signal(SIGPIPE, SIG_IGN); /* a dead peer is an error code, not a signal */

    void *mem = NULL;
    if (posix_memalign(&mem, 128, (size_t)rt.n * sizeof(worker)) != 0) return -ENOMEM;
    memset(mem, 0, (size_t)rt.n * sizeof(worker));
    rt.w = mem;
    for (int i = 0; i < rt.n; i++) rt.w[i].rng = 2654435769u * (uint32_t)(i + 1);
    int err = poller_start();
    task *first = err ? NULL : task_new(fn, arg);
    if (!err && !first) {
        poller_stop();
        err = -ENOMEM;
    }
    if (!err) {
        global_push(first);
        int started = 1;
        for (; started < rt.n; started++)
            if (pthread_create(&rt.w[started].thread, NULL, worker_main, &rt.w[started]) != 0) {
                fputs("strand: cannot create worker threads\n", stderr);
                abort();
            }
        worker_main(&rt.w[0]);
        for (int i = 1; i < started; i++) pthread_join(rt.w[i].thread, NULL);
        poller_stop();
    }

    strand_stats sum = {.spawned = 1};
    for (int i = 0; i < rt.n; i++) {
        worker *w = &rt.w[i];
        sum.spawned += w->stats.spawned;
        sum.switches += w->stats.switches;
        sum.steals += w->stats.steals;
        sum.sleeps += w->stats.sleeps;
        for (task *t = w->free, *next; t; t = next) { next = t->next; task_destroy(t); }
    }
    for (task *t = rt.free, *next; t; t = next) { next = t->next; task_destroy(t); }
    if (stats) *stats = sum;
    free(rt.w);
    pthread_mutex_destroy(&rt.mu);
    pthread_cond_destroy(&rt.cv);
    return err;
}
