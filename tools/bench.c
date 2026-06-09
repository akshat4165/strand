/* Micro-benchmarks, each next to its pthread equivalent. */
#include "strand.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <time.h>
#include <unistd.h>

static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}
static void row(const char *name, double ns_task, double ns_thread) {
    printf("%-34s %9.0f ns %11.0f ns %8.0fx\n", name, ns_task, ns_thread, ns_thread / ns_task);
}

/* spawn + finish */
enum { SPAWNS = 1000000, THREADS = 10000 };
static strand_group g;
static void nothing(void *arg) { (void)arg; strand_group_done(&g); }
static void spawn_all(void *arg) {
    (void)arg;
    for (int b = 0; b < SPAWNS / 1000; b++) {
        strand_group_add(&g, 1000);
        for (int i = 0; i < 1000; i++) strand_go(nothing, NULL);
        strand_group_wait(&g);
    }
}
static void *nothing_thread(void *arg) { return arg; }

/* message round trip between two peers */
enum { TRIPS = 1000000, THREAD_TRIPS = 50000 };
static strand_chan *a, *b;
static void ponger(void *arg) {
    (void)arg;
    for (int v; chan_recv(a, &v);) chan_send(b, &v);
}
static void pinger(void *arg) {
    (void)arg;
    strand_go(ponger, NULL);
    for (int i = 0, v; i < TRIPS; i++) { chan_send(a, &i); chan_recv(b, &v); }
    chan_close(a);
}
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
static int turn;
static void *thread_peer(void *arg) {
    int me = arg != NULL;
    pthread_mutex_lock(&mu);
    for (int i = 0; i < THREAD_TRIPS; i++) {
        while (turn != me) pthread_cond_wait(&cv, &mu);
        turn = !me;
        pthread_cond_signal(&cv);
    }
    pthread_mutex_unlock(&mu);
    return NULL;
}

/* parallel speedup on an irregular tree of tasks */
static _Atomic long leaves;
static void burn(long n) {
    volatile unsigned long sink;
    unsigned long x = (unsigned long)n | 1;
    for (int i = 0; i < 20000; i++) x = x * 6364136223846793005u + 1;
    sink = x;
    (void)sink;
}
static void node(void *arg) {
    long n = (long)(intptr_t)arg;
    if (n < 2) {
        burn(n);
        atomic_fetch_add(&leaves, 1);
        return;
    }
    strand_go(node, (void *)(intptr_t)(n - 1));
    strand_go(node, (void *)(intptr_t)(n - 2));
}

int main(void) {
    printf("%-34s %12s %14s %9s\n", "", "strand", "pthreads", "ratio");
    double t = now(), s, p;
    strand_run(spawn_all, NULL, NULL, NULL);
    s = (now() - t) / SPAWNS * 1e9;
    t = now();
    for (int i = 0; i < THREADS; i++) {
        pthread_t th;
        pthread_create(&th, NULL, nothing_thread, NULL);
        pthread_join(th, NULL);
    }
    p = (now() - t) / THREADS * 1e9;
    row("create, run and finish", s, p);

    a = chan_new(sizeof(int), 0);
    b = chan_new(sizeof(int), 0);
    t = now();
    strand_run(pinger, NULL, NULL, NULL);
    s = (now() - t) / TRIPS * 1e9;
    chan_free(a);
    chan_free(b);
    pthread_t x, y;
    t = now();
    pthread_create(&x, NULL, thread_peer, NULL);
    pthread_create(&y, NULL, thread_peer, &mu);
    pthread_join(x, NULL);
    pthread_join(y, NULL);
    p = (now() - t) / THREAD_TRIPS * 1e9;
    row("message round trip", s, p);

    puts("\nirregular task tree, 317811 leaves");
    double base = 0;
    int cpus = (int)sysconf(_SC_NPROCESSORS_ONLN);
    for (int n = 1; n <= cpus; n = n * 2 <= cpus || n == cpus ? n * 2 : cpus) {
        strand_stats st;
        leaves = 0;
        t = now();
        strand_run(node, (void *)27, &(strand_options){.threads = n}, &st);
        t = now() - t;
        if (n == 1) base = t;
        printf("  %2d threads  %6.2f s  speedup %5.2fx  %8llu steals\n", n, t, base / t,
               (unsigned long long)st.steals);
        if (leaves != 317811) { printf("wrong count %ld\n", (long)leaves); return 1; }
    }
    return 0;
}
