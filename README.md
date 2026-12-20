<h1 align="center">Multithreaded Producer-Consumer</h1>

<p align="center">
  <b>Threads that share work safely, with urgent items going first.</b><br>
  C | POSIX threads | Semaphores | Mutexes
</p>

<p align="center">
  <img src="docs/images/queues.svg" alt="Animation of producers adding items to an urgent queue and a normal queue, and consumers taking them out" width="100%">
</p>

---

## What it does

This program solves the producer-consumer problem, a classic in operating systems. Producer threads create items and place them in shared queues, while consumer threads take them out. All of them run at the same time without losing, repeating or corrupting an item.

- **Urgent items go first.** About 25% of items are urgent and get their own queue, which consumers always check first.
- **No wasted CPU time.** Threads sleep until there is an item to take or a free slot to fill.
- **Clean shutdown.** Once the producers finish, each consumer gets a "poison pill" that tells it to stop.
- **Timing.** It reports the total runtime and how long items waited on average.
- **Full log.** Every action is saved with a timestamp in `logged_events.txt`.

## Quick start

You need GCC with POSIX threads. On Windows, [MSYS2](https://www.msys2.org/) provides both.

```
gcc main.c -o main -pthread
./main 3 2 10
```

The three numbers are:

| Position | Meaning | Allowed values |
|---|---|---|
| 1 | Number of producers | 1 or more |
| 2 | Number of consumers | 1 or more |
| 3 | Slots in each queue | 2 or more |

Each producer creates 20 items, so this example handles 60 items in about 5 seconds. A short pause after each item keeps the output readable.

## Example output

```
[Producer #2] Produced an URGENT item: 54
[Producer #1] Produced item: 87
[Consumer #1] Consumed URGENT item: 54
[Producer #3] Produced item: 56
[Consumer #2] Consumed item: 87
[Consumer #2] Consumed item: 56
...
[Consumer #1] Consumed item: -1 (POISON PILL)
[Consumer #1] Finished consuming.
[Consumer #2] Consumed item: -1 (POISON PILL)
[Consumer #2] Finished consuming.
Total runtime: 4.711305 seconds
Average item latency: 0.603589 seconds
```

The order and numbers change on every run, because the items are random and the threads run at the same time.

## How it works

Both queues are circular buffers with a fixed size. Each one keeps its items in the order they arrived.

| Tool | Name in the code | Job |
|---|---|---|
| Semaphore | `empty`, `empty_p` | Makes producers wait when a queue is full |
| Semaphore | `full`, `full_p` | Counts the items in each queue |
| Semaphore | `items` | Makes consumers wait until either queue has an item |
| Mutex | `mutex`, `mutex_p` | Lets one thread at a time change a queue |
| Mutex | `mutex_log` | Keeps log entries from mixing together |

Names ending in `_p` belong to the urgent queue.

### Why consumers need `items`

Without it, a consumer that finds no urgent items would wait on the normal queue alone. If only urgent items arrived after that, nothing would wake it, and the program could freeze or stop with items left over. Since both queues signal `items`, any new item wakes a waiting consumer.

### Shutting down

1. The main thread waits for every producer to finish.
2. It adds one poison pill (`-1`) to the normal queue for each consumer.
3. Consumers finish the remaining items, take a pill and stop.
4. The program prints the timing results and frees everything it used.

## Files

| File | Contents |
|---|---|
| `main.c` | The whole program |
| `docs/images/queues.svg` | The animation above |
