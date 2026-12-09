# Benchmark: shapeline and Electric

Measured on 2026-12-09 with `bench/run.sh` (the load generator in `bench/`), one service at a time, restarted
before each scenario.

**Machine:** one cloud VM, 4 vCPU, 16 GB RAM. Postgres 16 (`wal_level=logical`), the service, the load
generator and the writers all share these 4 cores, so the heaviest scenarios measure the machine as much as
the service. **Electric:** `electricsql/electric:latest` in Docker with host networking, default storage,
`ELECTRIC_LOG_LEVEL=warning` (request logging at the default level slowed it down further). **shapeline:** the
release build of this repository.

**Scenario:** live clients follow 10 shapes (`owner = $1`, 50 for 5000 clients) of a table with 1000 rows.
*Idle* is one insert at a time: commit → every client of the shape has the row. *Under load* is writers
inserting at the given rate for 5 s while the clients listen; every 20th row is timed the same way, and a row
that hasn't reached every client 10 s after the writers stop counts as missed.

## shapeline

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline | 100 | 0.1 s | 2.2 / 2.8 ms | 18977 | 18.4 / 46.9 ms | 10 MB | 106 MB | 0 / 0 |
| shapeline | 100 | 0.3 s | 2.2 / 2.7 ms | 1001 | 2.5 / 4.2 ms | 10 MB | 18 MB | 0 / 0 |
| shapeline | 1000 | 0.4 s | 21.3 / 23.6 ms | 1001 | 84.5 / 108.1 ms | 38 MB | 47 MB | 0 / 0 |
| shapeline | 1000 | 0.5 s | 21.3 / 23.9 ms | 4994 | 640.8 / 813.5 ms | 44 MB | 66 MB | 0 / 0 |
| shapeline | 5000 | 1.4 s | 133.6 / 148.2 ms | 502 | 171.1 / 247.0 ms | 149 MB | 191 MB | 0 / 0 |

The first row has no rate limit (the writers took 19 000 inserts/s): 190 000 row deliveries a second on a
machine that also runs Postgres and the clients.

## Electric

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric | 100 | 0.2 s | 3.7 / 5.7 ms | 19715 | 8367.0 / 14266.0 ms (4775 missed) | 320 MB | 320 MB | 0 / 409 |
| electric | 100 | 0.2 s | 4.0 / 75.3 ms (15 missed) | 1000 | 5724.6 / 10762.5 ms (72 missed) | 319 MB | 319 MB | 0 / 470 |
| electric | 1000 | 1.6 s | 22.1 / 35.2 ms | 1000 | 6988.3 / 13872.0 ms (216 missed) | 465 MB | 467 MB | 0 / 3775 |
| electric | 1000 | 45.9 s | 23.3 / 26.9 ms | 4988 | 8143.6 / 12276.3 ms (1216 missed) | 390 MB | 427 MB | 0 / 7037 |
| electric | 5000 | (didn't finish: clients hadn't loaded their shapes after 120 s) | | | | | | |

## Reading the numbers

- **Idle, a commit reaches every client about as fast on both**: 2 ms for 10 clients a shape, 21–23 ms for
  100 clients a shape. At that point the cost is the HTTP round trips, not the engine.
- **Under load, shapeline keeps delivering; Electric falls behind on this machine.** At 1000 inserts/s and 100
  clients, shapeline delivers in 2.5 ms (p50) and Electric in 5.7 s, with rows still missing 10 s later. With
  10 clients at 100–300 inserts/s Electric delivers in about 5 ms, so its protocol handling in the load
  generator works; it is the load that it doesn't keep up with here.
- **Memory**: shapeline used 10–150 MB, Electric 300–470 MB.
- **Caveats.** Electric wasn't tuned (storage on disk in the container, default pool sizes), it reset
  keep-alive connections under load (the "errors" column; the load generator retries them), and one 4-core VM
  is not a production setup. Treat the Electric column as "untuned Electric on a small box", not as its limit.
  The shapeline numbers are for its fast path: conditions that it evaluates itself. A condition with a
  subquery is evaluated by Postgres, once per shape and batch of changes.
