#include "deque.h"
#include "strand.h"

#include <errno.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#define CHECK(c)                                                             \
    do {                                                                     \
        if (!(c)) {                                                          \
            fprintf(stderr, "%s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #c); \
            abort();                                                         \
        }                                                                    \
    } while (0)

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
#define SLOW 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
#define SLOW 1
#endif
#endif
#ifdef SLOW
enum { SCALE = 1 };
#else
enum { SCALE = 10 };
#endif

/* ---- the deque alone, on raw threads ---- */

enum { ITEMS = 100000 * SCALE, THIEVES = 3 };
static deque dq;
static _Atomic int taken[ITEMS + 1];
static _Atomic bool dq_done;
static void take(void *x) { atomic_fetch_add(&taken[(uintptr_t)x], 1); }
static void *thief(void *arg) {
    (void)arg;
    for (bool last = false;; ) {
        bool again = false;
        void *x = deque_steal(&dq, &again);
        if (x) take(x);
        else if (!again) {
            if (last) return NULL;
            last = atomic_load(&dq_done);
        }
    }
}
static void deque_each_item_once(void) {
    pthread_t t[THIEVES];
    for (int i = 0; i < THIEVES; i++) pthread_create(&t[i], NULL, thief, NULL);
    unsigned r = 1;
    for (uintptr_t i = 1; i <= ITEMS;) {
        r = r * 1103515245 + 12345;
        for (unsigned k = 0; k < (r >> 16) % 8 && i <= ITEMS; k++)
            if (deque_push(&dq, (void *)i)) i++;
        for (unsigned k = 0; k < (r >> 20) % 8; k++) {
            void *x = deque_pop(&dq);
            if (x) take(x);
        }
    }
    for (void *x; (x = deque_pop(&dq));) take(x);
    atomic_store(&dq_done, true);
    for (int i = 0; i < THIEVES; i++) pthread_join(t[i], NULL);
    for (int i = 1; i <= ITEMS; i++) CHECK(atomic_load(&taken[i]) == 1);
}

/* ---- tasks ---- */

static _Atomic long counter;
static strand_group group;

static void tree(void *arg) {
    intptr_t depth = (intptr_t)arg;
    atomic_fetch_add(&counter, 1);
    if (depth) for (int i = 0; i < 2; i++) CHECK(strand_go(tree, (void *)(depth - 1)) == 0);
}
static void spawn_tree(void *arg) { (void)arg; tree((void *)(intptr_t)(SCALE == 1 ? 12 : 16)); }

/* Callee-saved integer and floating-point state must survive switches, and
 * tasks must survive migrating between threads. */
static void registers(void *arg) {
    double x = (double)(intptr_t)arg, y = sqrt(x + 1), z = x * 0.5;
    long a = (long)x, b = a * 3, c = a ^ 0x5555;
    for (int i = 0; i < 200; i++) {
        strand_yield();
        x += 1.0; y *= 1.0; z += 0.5; a++; b += 3; c = a ^ 0x5555;
    }
    double x0 = (double)(intptr_t)arg;
    CHECK(x == x0 + 200 && y == sqrt(x0 + 1) && z == x0 * 0.5 + 100);
    CHECK(a == (long)x0 + 200 && b == a * 3 && c == (a ^ 0x5555));
}
static void many_registers(void *arg) {
    (void)arg;
    for (intptr_t i = 0; i < 200; i++) CHECK(strand_go(registers, (void *)i) == 0);
}

/* ---- channels ---- */

typedef struct { strand_chan *c; long from, n; long sum; } job;
static void producer(void *arg) {
    job *j = arg;
    for (long i = 0; i < j->n; i++) { long v = j->from + i; CHECK(chan_send(j->c, &v)); }
    strand_group_done(&group);
}
static void consumer(void *arg) {
    job *j = arg;
    for (long v; chan_recv(j->c, &v);) j->sum += v;
    strand_group_done(&group);
}
static void mpmc(void *arg) {
    size_t cap = (size_t)(uintptr_t)arg;
    enum { P = 8, C = 5 };
    long per = 2000 * SCALE;
    strand_chan *c = chan_new(sizeof(long), cap);
    job p[P], q[C];
    strand_group_add(&group, P);
    for (int i = 0; i < P; i++) { p[i] = (job){c, i * per, per, 0}; strand_go(producer, &p[i]); }
    for (int i = 0; i < C; i++) { q[i] = (job){c, 0, 0, 0}; strand_go(consumer, &q[i]); }
    strand_group_wait(&group);
    strand_group_add(&group, C);
    chan_close(c);
    strand_group_wait(&group);
    long sum = 0, n = P * per, v = 1;
    for (int i = 0; i < C; i++) sum += q[i].sum;
    CHECK(sum == n * (n - 1) / 2);
    CHECK(!chan_send(c, &v) && !chan_recv(c, &v));
    chan_free(c);
}
static void mpmc_all(void *arg) {
    (void)arg;
    size_t caps[] = {0, 1, 7, 1000};
    for (int i = 0; i < 4; i++) mpmc((void *)caps[i]);
}

static void fifo_order(void *arg) {
    (void)arg;
    strand_chan *c = chan_new(sizeof(long), 3);
    job j = {c, 0, 5000, 0};
    strand_group_add(&group, 1);
    strand_go(producer, &j);
    for (long i = 0, v; i < 5000; i++) CHECK(chan_recv(c, &v) && v == i);
    strand_group_wait(&group);
    long v = 42;
    CHECK(chan_send(c, &v));
    chan_close(c);
    v = 0;
    CHECK(chan_recv(c, &v) && v == 42 && !chan_recv(c, &v));
    chan_free(c);
}

/* ---- select: selects on both sides, plus timeouts racing with sends ---- */

enum { CH = 4 };
static strand_chan *sc[CH];
static _Atomic long sent, received;
static void select_sender(void *arg) {
    long n = (long)(intptr_t)arg;
    for (long i = 0; i < n;) {
        strand_case cs[CH];
        for (int k = 0; k < CH; k++) cs[k] = (strand_case){sc[k], &i, true, false};
        int r = strand_select(cs, CH, i % 16 == 0 ? 1 : -1);
        if (r < 0) continue; /* timed out: nothing was sent, try again */
        CHECK(cs[r].ok);
        atomic_fetch_add(&sent, i + 1);
        i++;
    }
    strand_group_done(&group);
}
static void select_receiver(void *arg) {
    (void)arg;
    bool open[CH] = {true, true, true, true};
    for (int left = CH; left;) {
        strand_case cs[CH];
        int id[CH], n = 0;
        long v = -1;
        for (int k = 0; k < CH; k++)
            if (open[k]) { id[n] = k; cs[n++] = (strand_case){sc[k], &v, false, false}; }
        int r = strand_select(cs, n, 1);
        if (r < 0) continue;
        if (cs[r].ok) atomic_fetch_add(&received, v + 1);
        else { open[id[r]] = false; left--; }
    }
}
static void selects(void *arg) {
    (void)arg;
    for (int k = 0; k < CH; k++) sc[k] = chan_new(sizeof(long), (size_t)k % 2);
    strand_group_add(&group, 6);
    for (int i = 0; i < 6; i++) strand_go(select_sender, (void *)(intptr_t)(1000 * SCALE));
    for (int i = 0; i < 6; i++) strand_go(select_receiver, NULL);
    strand_group_wait(&group);
    for (int k = 0; k < CH; k++) chan_close(sc[k]);
}
static void select_timeout(void *arg) {
    (void)arg;
    strand_chan *c = chan_new(4, 0);
    int v;
    strand_case cs = {c, &v, false, false};
    CHECK(strand_select(&cs, 1, 0) == -1);
    int64_t t = strand_now_ms();
    CHECK(strand_select(&cs, 1, 30) == -1);
    CHECK(strand_now_ms() - t >= 29);
    chan_close(c);
    CHECK(strand_select(&cs, 1, -1) == 0 && !cs.ok);
    chan_free(c);
}

/* ---- timers and mutex ---- */

static strand_chan *wakeups;
static void sleeper(void *arg) {
    int ms = (int)(intptr_t)arg;
    int64_t t = strand_now_ms();
    strand_sleep_ms(ms);
    CHECK(strand_now_ms() - t >= ms - 1);
    chan_send(wakeups, &ms);
}
static void sleep_order(void *arg) {
    (void)arg;
    static const int ms[] = {250, 50, 450, 150, 350};
    wakeups = chan_new(sizeof(int), 0);
    int64_t t = strand_now_ms();
    for (int i = 0; i < 5; i++) strand_go(sleeper, (void *)(intptr_t)ms[i]);
    for (int i = 0, v; i < 5; i++) CHECK(chan_recv(wakeups, &v) && v == 50 + 100 * i);
    CHECK(strand_now_ms() - t < 1200); /* they slept together, not in turn */
    chan_free(wakeups);
}

static strand_mutex mu;
static long guarded;
static void locker(void *arg) {
    (void)arg;
    for (int i = 0; i < 200; i++) {
        strand_mutex_lock(&mu);
        long v = guarded;
        if (i % 10 == 0) strand_yield(); /* hold it across a switch */
        guarded = v + 1;
        strand_mutex_unlock(&mu);
    }
}
static void mutexes(void *arg) {
    (void)arg;
    for (int i = 0; i < 50; i++) strand_go(locker, NULL);
}

/* ---- sockets ---- */

static int server;
static void echo_conn(void *arg) {
    int fd = (int)(intptr_t)arg;
    char b[4096];
    for (ssize_t n; (n = strand_read(fd, b, sizeof b)) > 0;) CHECK(strand_write(fd, b, (size_t)n) == n);
    strand_close(fd);
}
static void acceptor(void *arg) {
    int n = (int)(intptr_t)arg;
    for (int i = 0; i < n; i++) {
        int fd = strand_accept(server);
        CHECK(fd >= 0);
        CHECK(strand_go(echo_conn, (void *)(intptr_t)fd) == 0);
    }
    strand_close(server);
}
typedef struct { int fd; unsigned char seed; } half;
enum { BLOB = 300000 }; /* more than the socket buffers, so writes block too */
static void pump(void *arg) {
    half *h = arg;
    unsigned char *b = malloc(BLOB);
    for (int i = 0; i < BLOB; i++) b[i] = (unsigned char)(h->seed + i * 7);
    CHECK(strand_write(h->fd, b, BLOB) == BLOB);
    free(b);
}
static void client(void *arg) {
    int port = strand_port(server), id = (int)(intptr_t)arg;
    int fd = strand_dial("127.0.0.1", (uint16_t)port);
    CHECK(fd >= 0);
    for (int i = 0; i < 20; i++) { /* small round trips */
        char m[32], r[32];
        int n = snprintf(m, sizeof m, "%d:%d", id, i);
        CHECK(strand_write(fd, m, (size_t)n) == n);
        for (int got = 0; got < n;) {
            ssize_t k = strand_read(fd, r + got, sizeof r - (size_t)got);
            CHECK(k > 0);
            got += (int)k;
        }
        CHECK(memcmp(m, r, (size_t)n) == 0);
    }
    strand_close(fd);
    strand_group_done(&group);
}
static void sockets(void *arg) {
    (void)arg;
    server = strand_listen("127.0.0.1", 0, 512);
    CHECK(server >= 0);
    strand_group_add(&group, 100);
    strand_go(acceptor, (void *)101);
    for (int i = 0; i < 100; i++) strand_go(client, (void *)(intptr_t)i);
    strand_group_wait(&group);
    /* One bulk transfer. dup() gives the writer its own descriptor, since only
     * one task may wait on each. */
    int fd = strand_dial("127.0.0.1", (uint16_t)strand_port(server));
    CHECK(fd >= 0);
    half h = {dup(fd), 9};
    strand_go(pump, &h);
    unsigned char *b = malloc(65536);
    for (int got = 0; got < BLOB;) {
        ssize_t k = strand_read(fd, b, 65536);
        CHECK(k > 0);
        for (ssize_t i = 0; i < k; i++) CHECK(b[i] == (unsigned char)(9 + (got + i) * 7));
        got += (int)k;
    }
    free(b);
    strand_close(h.fd);
    strand_close(fd);
}
static void refused(void *arg) {
    (void)arg;
    int fd = strand_listen("127.0.0.1", 0, 1), port = strand_port(fd);
    strand_close(fd);
    CHECK(strand_dial("127.0.0.1", (uint16_t)port) == -ECONNREFUSED);
    CHECK(strand_dial("not-an-address", 1) == -EINVAL);
    CHECK(strand_read(-1, &fd, 1) == -EBADF);
}

/* ---- failures that must be caught ---- */

static void block_forever(void *arg) {
    (void)arg;
    int v;
    chan_recv(chan_new(4, 0), &v);
}
static __attribute__((noinline)) int recurse(int n) {
    volatile char pad[512];
    pad[n % 512] = (char)n;
    return n == 0 ? 0 : recurse(n - 1) + pad[n % 512];
}
static void overflow(void *arg) { (void)arg; counter = recurse(100000); }

static int child_signal(void (*fn)(void *)) {
    fflush(stdout);
    pid_t pid = fork();
    if (pid == 0) {
        if (!freopen("/dev/null", "w", stderr)) _exit(9);
        strand_run(fn, NULL, &(strand_options){.threads = 2}, NULL);
        _exit(0);
    }
    int st;
    waitpid(pid, &st, 0);
    return WIFSIGNALED(st) ? WTERMSIG(st) : 0;
}

static void run(const char *name, void (*fn)(void *)) {
    printf("  %-28s", name);
    fflush(stdout);
    static const int threads[] = {1, 2, 4, 16};
    for (int i = 0; i < 4; i++) {
        atomic_store(&counter, 0);
        atomic_store(&sent, 0);
        atomic_store(&received, 0);
        guarded = 0;
        CHECK(strand_run(fn, NULL, &(strand_options){.threads = threads[i]}, NULL) == 0);
        if (fn == spawn_tree) CHECK(counter == (SCALE == 1 ? 8191 : 131071));
        if (fn == mutexes) CHECK(guarded == 50 * 200);
        if (fn == selects) {
            CHECK(sent == received && sent > 0);
            for (int k = 0; k < CH; k++) chan_free(sc[k]);
        }
    }
    puts("ok  (1, 2, 4, 16 threads)");
}

int main(void) {
    puts("strand tests");
    printf("  %-28s", "work-stealing deque");
    fflush(stdout);
    deque_each_item_once();
    puts("ok");
    run("spawning", spawn_tree);
    run("register preservation", many_registers);
    run("channels, many to many", mpmc_all);
    run("channel ordering, close", fifo_order);
    run("select, both sides", selects);
    run("select timeout", select_timeout);
    run("timers", sleep_order);
    run("mutex", mutexes);
    run("sockets", sockets);
    run("socket errors", refused);
#ifndef SLOW /* sanitizers intercept these signals */
    CHECK(child_signal(block_forever) == SIGABRT);
    puts("  deadlock is detected        ok");
    int s = child_signal(overflow);
    CHECK(s == SIGSEGV || s == SIGBUS);
    puts("  stack overflow is trapped   ok");
#else
    (void)child_signal; (void)block_forever; (void)overflow;
#endif
    return 0;
}
