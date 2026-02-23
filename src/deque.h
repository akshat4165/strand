/*
 * Chase-Lev work-stealing deque.
 *
 * The owning worker pushes and pops at the bottom without locks and, except
 * when a single item is left, without atomic read-modify-writes. Other workers
 * steal from the top. Capacity is fixed; the caller sends overflow to the
 * global queue, which avoids having to reclaim old arrays.
 *
 * The published algorithm uses standalone fences. This version puts the
 * ordering on the accesses instead, which costs the same on current hardware
 * and lets ThreadSanitizer check it.
 */
#ifndef STRAND_DEQUE_H
#define STRAND_DEQUE_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

enum { DEQUE_CAP = 1024 }; /* a power of two */

typedef struct {
    _Alignas(128) _Atomic int64_t top;    /* contended by thieves */
    _Alignas(128) _Atomic int64_t bottom; /* written only by the owner */
    _Alignas(128) _Atomic(void *) slot[DEQUE_CAP];
} deque;

/* Owner only. false: full. */
static inline bool deque_push(deque *d, void *x) {
    int64_t b = atomic_load_explicit(&d->bottom, memory_order_relaxed);
    int64_t t = atomic_load_explicit(&d->top, memory_order_acquire);
    if (b - t >= DEQUE_CAP) return false;
    atomic_store_explicit(&d->slot[b & (DEQUE_CAP - 1)], x, memory_order_relaxed);
    atomic_store_explicit(&d->bottom, b + 1, memory_order_release);
    return true;
}

/* Owner only. */
static inline void *deque_pop(deque *d) {
    int64_t b = atomic_load_explicit(&d->bottom, memory_order_relaxed) - 1;
    /* Claim the slot, then look at top. Both must be sequentially consistent:
     * a thief does the mirror image, and at least one has to see the other. */
    atomic_store_explicit(&d->bottom, b, memory_order_seq_cst);
    int64_t t = atomic_load_explicit(&d->top, memory_order_seq_cst);
    void *x = NULL;
    if (t <= b) {
        x = atomic_load_explicit(&d->slot[b & (DEQUE_CAP - 1)], memory_order_relaxed);
        if (t < b) return x;
        /* Last item: race the thieves for it through top. */
        if (!atomic_compare_exchange_strong_explicit(&d->top, &t, t + 1, memory_order_seq_cst,
                                                     memory_order_relaxed))
            x = NULL;
    }
    atomic_store_explicit(&d->bottom, b + 1, memory_order_release);
    return x;
}

/* Anyone. NULL: empty, or lost a race (*again is then set). */
static inline void *deque_steal(deque *d, bool *again) {
    int64_t t = atomic_load_explicit(&d->top, memory_order_seq_cst);
    int64_t b = atomic_load_explicit(&d->bottom, memory_order_seq_cst);
    if (t >= b) return NULL;
    /* Read before claiming: afterwards the owner may reuse the slot. If it was
     * reused already, top has moved and the exchange fails. */
    void *x = atomic_load_explicit(&d->slot[t & (DEQUE_CAP - 1)], memory_order_relaxed);
    if (atomic_compare_exchange_strong_explicit(&d->top, &t, t + 1, memory_order_seq_cst,
                                                memory_order_relaxed))
        return x;
    *again = true;
    return NULL;
}

static inline bool deque_empty(deque *d) {
    return atomic_load_explicit(&d->top, memory_order_seq_cst) >=
           atomic_load_explicit(&d->bottom, memory_order_seq_cst);
}

#endif
