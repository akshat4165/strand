/* Channels, select, mutexes and groups. */
#include "internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---- waiter queues (guarded by the lock of whatever they belong to) ---- */

typedef struct { waiter *head, *tail; } queue;

static void enqueue(queue *q, waiter *w) {
    w->next = NULL;
    w->prev = q->tail;
    if (q->tail) q->tail->next = w;
    else q->head = w;
    q->tail = w;
    w->linked = true;
}
static void unlink_waiter(queue *q, waiter *w) {
    if (w->prev) w->prev->next = w->next;
    else q->head = w->next;
    if (w->next) w->next->prev = w->prev;
    else q->tail = w->prev;
    w->linked = false;
}
/* First waiter whose wakeup we manage to claim. A select that has already been
 * won through another channel is dropped along the way. */
static waiter *dequeue(queue *q) {
    for (waiter *w; (w = q->head);) {
        unlink_waiter(q, w);
        if (claim(w->sel, w->index)) return w;
    }
    return NULL;
}

/* ---- channels ---- */

struct strand_chan {
    spin lock;
    bool closed;
    size_t size, cap, len, head; /* a ring of cap elements */
    queue recvq, sendq;          /* at most one is non-empty (selects aside) */
    unsigned char *buf;
};

strand_chan *chan_new(size_t size, size_t cap) {
    if (cap && size > SIZE_MAX / cap) return NULL;
    strand_chan *c = calloc(1, sizeof *c);
    if (!c) return NULL;
    c->size = size;
    c->cap = cap;
    if (cap && size && !(c->buf = malloc(cap * size))) {
        free(c);
        return NULL;
    }
    return c;
}
void chan_free(strand_chan *c) {
    if (!c) return;
    free(c->buf);
    free(c);
}

static void copy(const strand_chan *c, void *dst, const void *src) {
    if (c->size && dst) memcpy(dst, src, c->size);
}
static unsigned char *slot(const strand_chan *c, size_t i) {
    return c->buf ? c->buf + (c->head + i) % c->cap * c->size : NULL;
}

/* Try to complete an operation without waiting. Lock held. *wake is a task to
 * ready after unlocking. */
static bool try_send(strand_chan *c, const void *elem, bool *ok, task **wake) {
    waiter *w;
    *ok = !c->closed;
    if (c->closed) return true;
    if ((w = dequeue(&c->recvq))) { /* hand over directly, stack to stack */
        copy(c, w->elem, elem);
        w->ok = true;
        *wake = w->t;
        return true;
    }
    if (c->len == c->cap) return false;
    copy(c, slot(c, c->len), elem);
    c->len++;
    return true;
}
static bool try_recv(strand_chan *c, void *elem, bool *ok, task **wake) {
    waiter *w;
    *ok = true;
    if (c->len) {
        copy(c, elem, slot(c, 0));
        c->head = (c->head + 1) % c->cap;
        c->len--;
        if ((w = dequeue(&c->sendq))) { /* a slot opened: admit a sender */
            copy(c, slot(c, c->len), w->elem);
            c->len++;
            w->ok = true;
            *wake = w->t;
        }
        return true;
    }
    if ((w = dequeue(&c->sendq))) {
        copy(c, elem, w->elem);
        w->ok = true;
        *wake = w->t;
        return true;
    }
    *ok = false;
    return c->closed;
}

static bool commit_unlock(task *t, void *lock) {
    (void)t;
    spin_unlock(lock);
    return true;
}

static bool chan_op(strand_chan *c, void *elem, bool send) {
    bool ok;
    task *wake = NULL;
    spin_lock(&c->lock);
    if (send ? try_send(c, elem, &ok, &wake) : try_recv(c, elem, &ok, &wake)) {
        spin_unlock(&c->lock);
        if (wake) strand_ready(wake);
        return ok;
    }
    waiter w = {.t = strand_current(), .elem = elem};
    enqueue(send ? &c->sendq : &c->recvq, &w);
    strand_park(commit_unlock, &c->lock);
    return w.ok; /* whoever woke us has already moved the element */
}
bool chan_send(strand_chan *c, const void *elem) { return chan_op(c, (void *)(uintptr_t)elem, true); }
bool chan_recv(strand_chan *c, void *elem) { return chan_op(c, elem, false); }

static void wake_all(waiter *w) {
    for (waiter *next; w; w = next) {
        next = w->next; /* w is on a stack that is about to run again */
        strand_ready(w->t);
    }
}

void chan_close(strand_chan *c) {
    waiter *list = NULL, *w;
    spin_lock(&c->lock);
    c->closed = true;
    while ((w = dequeue(&c->recvq)) || (w = dequeue(&c->sendq))) {
        w->ok = false;
        w->next = list;
        list = w;
    }
    spin_unlock(&c->lock);
    wake_all(list);
}

/* ---- select ---- */

typedef struct {
    strand_chan *lock[STRAND_SELECT_MAX]; /* sorted, without duplicates */
    int nlock;
    timer tm;
    bool timed;
} select_state;

static void lock_all(const select_state *s) {
    for (int i = 0; i < s->nlock; i++) spin_lock(&s->lock[i]->lock);
}
static void unlock_all(const select_state *s) {
    /* On return from the last unlock *s may no longer exist; see below. */
    select_state c;
    c.nlock = s->nlock;
    memcpy(c.lock, s->lock, sizeof c.lock);
    for (int i = 0; i < c.nlock; i++) spin_unlock(&c.lock[i]->lock);
}
static bool commit_select(task *t, void *arg) {
    (void)t;
    select_state *s = arg;
    /* The timer goes first. It may fire immediately, but the woken task has to
     * take every channel lock before it can return and invalidate *s, and we
     * still hold them. */
    if (s->timed) timer_arm(&s->tm);
    unlock_all(s);
    return true;
}

int strand_select(strand_case *cs, int n, int64_t timeout_ms) {
    if (n < 0 || n > STRAND_SELECT_MAX) {
        fputs("strand: too many select cases\n", stderr);
        abort();
    }
    /* Lock in address order so that two selects cannot deadlock. */
    select_state s = {.nlock = 0, .timed = timeout_ms > 0};
    for (int i = 0; i < n; i++) {
        int j = s.nlock;
        while (j > 0 && (uintptr_t)s.lock[j - 1] > (uintptr_t)cs[i].ch) j--;
        if (j > 0 && s.lock[j - 1] == cs[i].ch) continue;
        memmove(&s.lock[j + 1], &s.lock[j], (size_t)(s.nlock - j) * sizeof s.lock[0]);
        s.lock[j] = cs[i].ch;
        s.nlock++;
    }

    lock_all(&s);
    uint32_t start = n ? strand_random() % (uint32_t)n : 0;
    for (int k = 0; k < n; k++) {
        int i = (int)((start + (uint32_t)k) % (uint32_t)n);
        task *wake = NULL;
        if (cs[i].send ? try_send(cs[i].ch, cs[i].elem, &cs[i].ok, &wake)
                       : try_recv(cs[i].ch, cs[i].elem, &cs[i].ok, &wake)) {
            unlock_all(&s);
            if (wake) strand_ready(wake);
            return i;
        }
    }
    if (timeout_ms == 0) {
        unlock_all(&s);
        return -1;
    }

    /* Nothing is ready: wait on every channel at once. */
    selection sel = {.winner = -1};
    waiter w[STRAND_SELECT_MAX];
    for (int i = 0; i < n; i++) {
        w[i] = (waiter){.t = strand_current(), .elem = cs[i].elem, .sel = &sel, .index = i};
        enqueue(cs[i].send ? &cs[i].ch->sendq : &cs[i].ch->recvq, &w[i]);
    }
    s.tm = (timer){.when_ns = s.timed ? now_ns() + timeout_ms * 1000000 : 0,
                   .t = strand_current(), .sel = &sel, .pos = -1};
    strand_park(commit_select, &s);

    lock_all(&s);
    for (int i = 0; i < n; i++)
        if (w[i].linked) unlink_waiter(cs[i].send ? &cs[i].ch->sendq : &cs[i].ch->recvq, &w[i]);
    unlock_all(&s);
    if (s.timed) timer_cancel(&s.tm);
    if (sel.winner >= 0) cs[sel.winner].ok = w[sel.winner].ok;
    return sel.winner;
}

/* ---- mutex and group ---- */

static void append(waiter **head, waiter **tail, waiter *w) {
    if (*tail) (*tail)->next = w;
    else *head = w;
    *tail = w;
}

void strand_mutex_lock(strand_mutex *m) {
    spin_lock(&m->lock);
    if (!m->held) {
        m->held = true;
        spin_unlock(&m->lock);
        return;
    }
    waiter w = {.t = strand_current()};
    append(&m->head, &m->tail, &w);
    strand_park(commit_unlock, &m->lock);
    /* Ownership was handed over by the unlocker; `held` never went false. */
}
void strand_mutex_unlock(strand_mutex *m) {
    spin_lock(&m->lock);
    waiter *w = m->head;
    task *t = w ? w->t : NULL;
    if (w && !(m->head = w->next)) m->tail = NULL;
    if (!w) m->held = false;
    spin_unlock(&m->lock);
    if (t) strand_ready(t);
}

void strand_group_add(strand_group *g, int64_t n) {
    spin_lock(&g->lock);
    g->n += n;
    waiter *list = NULL;
    if (g->n <= 0) {
        list = g->head;
        g->head = g->tail = NULL;
    }
    spin_unlock(&g->lock); /* a waiter may now free g */
    wake_all(list);
}
void strand_group_done(strand_group *g) { strand_group_add(g, -1); }
void strand_group_wait(strand_group *g) {
    spin_lock(&g->lock);
    if (g->n <= 0) {
        spin_unlock(&g->lock);
        return;
    }
    waiter w = {.t = strand_current()};
    append(&g->head, &g->tail, &w);
    strand_park(commit_unlock, &g->lock);
}
