# strand

[![ci](https://github.com/akshat4165/strand/actions/workflows/ci.yml/badge.svg)](https://github.com/akshat4165/strand/actions/workflows/ci.yml)

Goroutines for C. Write simple blocking code and run thousands of lightweight tasks on a handful of threads, with channels, `select` and async sockets. The scheduler and context switch are written from scratch in C11 and a little assembly, with no dependencies.

- **Cheap tasks.** Creating, running and finishing one takes about 0.5 µs, some 30 times less than a pthread.
- **Uses every core.** A work-stealing scheduler balances load automatically.
- **Blocking style, non-blocking behaviour.** `strand_read` suspends the task, never the thread.
- **Helps you debug.** Deadlocks are detected and reported; a stack overflow hits a guard page instead of silently corrupting memory.

![HTTP server under load](docs/http.png)

The server above handles 1,000 clients, each waiting 200 ms, on 9 OS threads. The [entire connection handler](examples/httpd.c) is a plain loop.

## Where it fits

| Use case | Why this design suits it |
|---|---|
| **Network servers and proxies** with many mostly idle connections | One task per connection reads like a tutorial, but costs a small stack instead of a thread. See [`httpd.c`](examples/httpd.c). |
| **Real-time messaging**: chat, notifications, game lobbies | One task owns the shared state and everything reaches it through a channel, so there are no locks to get wrong. See [`chat.c`](examples/chat.c). |
| **Fan-out calls** to many backends | Start a task per request, gather results from a channel, and give up after a deadline with `strand_select`. |
| **Parallel computation** of uneven pieces | Idle cores steal work, so nobody has to partition it by hand. |

## Quick start

```sh
make                    # needs only a C compiler
build/httpd 8080 &      # then: curl http://127.0.0.1:8080/
build/loadgen 8080      # measure it
build/chat 7000         # then: nc 127.0.0.1 7000, from several terminals
```

As a library, link `build/libstrand.a` and include [`strand.h`](include/strand.h). This queries three "servers" and stops waiting after 100 ms:

```c
#include "strand.h"
#include <stdio.h>

static strand_chan *replies;

static void query(void *arg) {
    int id = (int)(intptr_t)arg;
    strand_sleep_ms(id * 60); /* stands in for a network call */
    chan_send(replies, &id);
}

static void start(void *arg) {
    (void)arg;
    replies = chan_new(sizeof(int), 3);
    for (int i = 1; i <= 3; i++) strand_go(query, (void *)(intptr_t)i);

    int64_t deadline = strand_now_ms() + 100;
    for (int got = 0; got < 3; got++) {
        int id;
        int64_t left = deadline - strand_now_ms();
        strand_case c = {.ch = replies, .elem = &id};
        if (strand_select(&c, 1, left > 0 ? left : 0) < 0) {
            puts("deadline reached, using what we have");
            break;
        }
        printf("server %d replied\n", id);
    }
}

int main(void) { return strand_run(start, NULL, NULL, NULL); }
```

## How it works

```mermaid
flowchart TB
    subgraph Workers["Worker threads, one per CPU"]
        W1[Worker 1<br/>local deque]
        W2[Worker 2<br/>local deque]
    end
    W2 -. steals when idle .-> W1
    G[Global queue] --> W1
    G --> W2
    W1 -->|task would block| P[Poller thread<br/>kqueue / epoll, timers]
    W2 -->|task would block| P
    P -->|ready again| G
```

| File | Responsibility |
|---|---|
| [`switch.S`](src/switch.S) | Context switch for ARM64 and x86-64: save registers, swap stacks |
| [`deque.h`](src/deque.h) | Chase-Lev lock-free work-stealing deque |
| [`sched.c`](src/sched.c) | Workers, parking and waking, stack recycling, deadlock detection |
| [`poll.c`](src/poll.c) | Sockets over kqueue or epoll, and a timer heap |
| [`chan.c`](src/chan.c) | Channels, `select`, mutex, wait group |
| [`net.c`](src/net.c) | Blocking-style socket calls |

Some decisions worth reading the code for:

- **Publishing after switching.** If a task put itself on a wait queue and *then* switched away, another thread could resume it before its registers were saved. So the scheduler finishes the job from its own stack, once the task is fully suspended.
- **No lost wakeups.** A producer publishes work and then checks for sleepers. A worker announces it is sleeping and then checks for work. Sequentially consistent ordering guarantees that at least one sees the other.
- **Thread-local storage is a trap.** A task can wake on another thread, but compilers cache thread-local addresses, including that of `errno`. Such accesses are isolated in functions that cannot be inlined.
- **Exactly one winner.** A `select` waits on many channels and a timer at once. Whoever flips one atomic flag first owns the wakeup.

## Testing

![Test suite output](docs/tests.png)

Every runtime test runs with 1, 2, 4 and 16 worker threads. The deque test checks that a million items contended by four threads are each taken exactly once.

CI covers Linux (epoll, gcc and clang, x86-64) and macOS (kqueue, ARM64), plus AddressSanitizer, UndefinedBehaviorSanitizer and ThreadSanitizer. The runtime tells the sanitizers about each stack switch, so they work across tasks.

## Performance

![Benchmark output](docs/bench.png)

One run of `make bench` on an Apple M2 laptop, which has 4 fast and 4 efficiency cores, so 8 threads cannot reach 8x. The HTTP figures are over loopback, with the load generator sharing the same CPU.

## Limits

- Scheduling is cooperative: a task that computes for a long time without calling into strand occupies its worker.
- Stacks have a fixed size, 64 KiB by default.
- Ordinary blocking calls, such as file reads and `getaddrinfo`, block the whole worker thread.
- Sockets have no per-call timeouts, and one task at a time may wait on a descriptor.

Terminal images on this page are rendered from captured output of real runs.

## License

[MIT](LICENSE)
