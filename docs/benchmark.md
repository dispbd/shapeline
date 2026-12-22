# Benchmark: shapeline, Electric and Bolide's replicationSync

Measured on 2026-12-09 with `bench/run.sh` (the load generator in `bench/`), one service at a time, restarted
before each scenario.

**Machine:** one cloud VM, 4 vCPU, 16 GB RAM. Postgres 16 (`wal_level=logical`), the service, the load
generator and the writers all share these 4 cores, so the heaviest scenarios measure the machine as much as
the service.

**Scenario:** live clients follow 10 shapes (`owner = $1`, 50 for 5000 clients) of a table with 1000 rows.
*Idle* is one insert at a time: commit → every client of the shape has the row. *Under load* is writers
inserting at the given rate for 5 s while the clients listen; every 20th row is timed the same way, and a row
that hasn't reached every client 10 s after the writers stop counts as missed. Each insert is its own
transaction. The first scenario has no rate limit: the writers insert as fast as they can.

**Services:**

- **shapeline**: the release build of this repository.
- **Electric, tuned**: `electricsql/electric:latest` (1.8.1) in Docker with host networking, tuned for this
  test: in-memory storage (`ELECTRIC_STORAGE=MEMORY`, `ELECTRIC_PERSISTENT_STATE=MEMORY`, shape DB in
  `:memory:`), no per-connection request limit (`ELECTRIC_TWEAKS_CONN_MAX_REQUESTS`, which otherwise closes
  keep-alive connections under load), higher request limits (`ELECTRIC_MAX_CONCURRENT_REQUESTS`; the default
  of 300 first loads at once answers 503 to the rest), `ELECTRIC_LOG_LEVEL=warning`.
- **… + Varnish**: the same service behind Varnish (`varnish:stable`, a VCL that caches by URL and nothing
  else). Electric is meant to run behind a CDN or proxy that collapses the requests of the clients of one shape
  into one; shapeline sends the same kind of cache headers. The RSS columns are the service's only.
- **replicationSync**: Bolide's TypeScript sync source (`@bolide/data`) on Node 22, behind a small HTTP
  wrapper (`packages/data/bench/replication-server.ts` in Bolide). It reads the same WAL but filters each
  change per request rather than once per shape.

## shapeline

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline | 100 | 0.1 s | 0.4 / 0.9 ms | 14702 | 26.5 / 71.7 ms | 10 MB | 83 MB | 0 / 0 |
| shapeline | 100 | 0.1 s | 0.5 / 0.7 ms | 1000 | 0.8 / 1.2 ms | 10 MB | 16 MB | 0 / 0 |
| shapeline | 1000 | 0.6 s | 3.6 / 5.7 ms | 1002 | 8.0 / 29.1 ms | 43 MB | 53 MB | 0 / 0 |
| shapeline | 1000 | 0.6 s | 3.5 / 5.7 ms | 4993 | 1613.6 / 2412.7 ms | 39 MB | 78 MB | 0 / 0 |
| shapeline | 5000 | 1.8 s | 3.9 / 5.6 ms | 502 | 7.9 / 9.7 ms | 150 MB | 172 MB | 0 / 0 |

## shapeline + Varnish

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline+varnish | 100 | 0.1 s | 0.8 / 2.0 ms | 14735 | 274.8 / 846.5 ms | 7 MB | 80 MB | 0 / 0 |
| shapeline+varnish | 100 | 0.1 s | 0.8 / 1.9 ms | 1000 | 1.2 / 2.1 ms | 7 MB | 12 MB | 0 / 0 |
| shapeline+varnish | 1000 | 0.4 s | 4.8 / 6.5 ms | 1001 | 892.1 / 1378.2 ms | 7 MB | 12 MB | 0 / 0 |
| shapeline+varnish | 1000 | 0.4 s | 4.0 / 7.1 ms | 4996 | 2960.8 / 4025.4 ms | 7 MB | 31 MB | 0 / 0 |
| shapeline+varnish | 5000 | 1.3 s | 5.4 / 7.9 ms | 501 | 11.6 / 29.5 ms | 9 MB | 12 MB | 0 / 0 |

## Electric, tuned

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric-tuned | 100 | 0.2 s | 3.7 / 6.5 ms | 14998 | 8374.2 / 14180.3 ms (3583 missed) | 312 MB | 313 MB | 0 / 2 |
| electric-tuned | 100 | 0.2 s | 4.2 / 46.2 ms (14 missed) | 999 | 5946.6 / 10289.3 ms (48 missed) | 313 MB | 313 MB | 0 / 0 |
| electric-tuned | 1000 | 1.9 s | 28.3 / 39.8 ms | 1000 | 8777.0 / 12863.6 ms (224 missed) | 437 MB | 447 MB | 0 / 3 |
| electric-tuned | 1000 | 2.0 s | 30.1 / 45.7 ms | 4989 | 5918.7 / 10892.0 ms (1224 missed) | 422 MB | 425 MB | 0 / 3 |
| electric-tuned | 5000 | (not measured: the run was stopped by a time limit) | | | | | | |

## Electric, tuned, + Varnish

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric+varnish | 100 | 0.1 s | 2.0 / 4.1 ms | 16141 | 7865.9 / 13597.3 ms (3367 missed) | 304 MB | 311 MB | 0 / 0 |
| electric+varnish | 100 | 0.1 s | 1.8 / 23.4 ms (13 missed) | 1000 | 4.0 / 6.6 ms | 297 MB | 299 MB | 0 / 0 |
| electric+varnish | 1000 | 0.5 s | 6.7 / 9.5 ms | 1000 | 650.3 / 835.8 ms | 297 MB | 297 MB | 0 / 0 |
| electric+varnish | 1000 | 0.6 s | 6.7 / 9.9 ms | 4993 | 8293.3 / 9888.5 ms | 295 MB | 310 MB | 0 / 0 |
| electric+varnish | 5000 | 1.5 s | 6.8 / 15.3 ms | 501 | 16.2 / 54.9 ms | 295 MB | 296 MB | 0 / 0 |

## Bolide replicationSync (TypeScript)

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| replicationSync | 100 | 0.2 s | 13.8 / 25.0 ms | 15876 | 7587.7 / 11776.6 ms (1749 missed) | 99 MB | 696 MB | 0 / 0 |
| replicationSync | 100 | 0.2 s | 11.5 / 29.3 ms | 1000 | 15.3 / 24.9 ms | 82 MB | 149 MB | 0 / 0 |
| replicationSync | 1000 | 1.4 s | 90.4 / 142.9 ms | 1000 | 170.3 / 294.1 ms | 121 MB | 264 MB | 0 / 0 |
| replicationSync | 1000 | 1.4 s | 84.5 / 164.0 ms | 4990 | 5852.8 / 11709.6 ms (528 missed) | 125 MB | 1006 MB | 0 / 0 |
| replicationSync | 5000 | 28.8 s | 489.4 / 849.3 ms | 501 | 979.8 / 1650.9 ms | 191 MB | 487 MB | 0 / 0 |

## Electric with default settings (first run)

Before tuning, with on-disk storage and default limits:

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric | 100 | 0.2 s | 3.7 / 5.7 ms | 19715 | 8367.0 / 14266.0 ms (4775 missed) | 320 MB | 320 MB | 0 / 409 |
| electric | 100 | 0.2 s | 4.0 / 75.3 ms (15 missed) | 1000 | 5724.6 / 10762.5 ms (72 missed) | 319 MB | 319 MB | 0 / 470 |
| electric | 1000 | 1.6 s | 22.1 / 35.2 ms | 1000 | 6988.3 / 13872.0 ms (216 missed) | 465 MB | 467 MB | 0 / 3775 |
| electric | 1000 | 45.9 s | 23.3 / 26.9 ms | 4988 | 8143.6 / 12276.3 ms (1216 missed) | 390 MB | 427 MB | 0 / 7037 |
| electric | 5000 | (didn't finish: clients hadn't loaded their shapes after 120 s) | | | | | | |
| electric | 5000 | (didn't finish: clients hadn't loaded their shapes after 120 s) | | | | | | |

## shapeline with its change log on disk (`DATA_DIR`)

A later run (shapeline 77b31c1, the same 4-vCPU VM, Postgres 16 from apt rather than Docker, 5 s per
scenario), with and without `DATA_DIR`. The log on disk writes every change before it reaches memory and syncs
once a second; at 3000 inserts/s the VM is saturated in both cases, as above.

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| memory only | 1000 | 0.5 s | 3.5 / 4.2 ms | 1000 | 6.8 / 14.5 ms | 47 MB | 54 MB | 0 / 0 |
| `DATA_DIR` | 1000 | 0.6 s | 3.5 / 4.9 ms | 1000 | 9.8 / 18.4 ms | 46 MB | 54 MB | 0 / 0 |
| memory only | 1000 | 0.5 s | 3.5 / 4.6 ms | 2995 | 260 / 329 ms | 46 MB | 56 MB | 0 / 0 |
| `DATA_DIR` | 1000 | 0.6 s | 3.7 / 4.7 ms | 2994 | 212 / 264 ms | 47 MB | 60 MB | 0 / 0 |

The disk costs a few milliseconds at 1000 inserts/s and nothing visible at saturation. What it buys isn't in
the table: the slot is acknowledged within a second instead of `KEEP_SECONDS` behind, so memory can keep a short
window (`KEEP_SECONDS`, `MAX_CHANGES`) while clients days behind still carry on from their offset.

## Reading the numbers

- **Fan-out.** shapeline evaluates each change once per shape and wakes only the clients of the shapes that
  got something. A commit reaches 1000 clients in about 4 ms and 5000 clients in about 4–8 ms, with or without
  load at 500–1000 inserts/s. Tuned Electric needs Varnish in front to come close (7 ms for 1000 and 5000
  clients idle); without it, it falls seconds behind at 1000 inserts/s with 100 clients.
- **Write rate.** Electric's ingest is the limit here: with in-memory storage and only 10 clients it delivers
  1000 inserts/s in about 2 ms but 3000/s in about 1 s, and at 5000/s it falls 8 s behind even behind Varnish.
  shapeline keeps 10–100 clients within a few ms at 5000 inserts/s. At 1000 clients and 5000 inserts/s
  (500 000 row deliveries a second) the VM is saturated: shapeline itself used about 0.4 of a core, the load
  generator and Postgres the rest, and the result varied between 1.6 and 3.5 s across runs.
- **Varnish in front of shapeline** doesn't help on this box: shapeline already answers each shape's clients
  from one log, and Varnish costs CPU that the scenario doesn't have. It is there for deployments that want a
  CDN anyway.
- **Bolide's replicationSync** is 20–100× slower at 1000–5000 clients (170 ms and 980 ms under load against
  8 ms), takes 29 s to serve 5000 first loads (shapeline 1.8 s) and peaks at 0.5–1 GB. Part of the gap is the
  design (per-request filtering), not the language: a TypeScript service with per-shape logs would close some
  of it.
- **Memory**: shapeline 10–170 MB, Electric 300–450 MB, replicationSync 150 MB–1 GB peaks.
- **Caveats.** One 4-core VM is not a production setup, and the load generator shares it. The shapeline
  numbers are for its fast path: conditions that it evaluates itself. A condition with a subquery is evaluated
  by Postgres, once per shape and batch of changes. Electric was tuned by its documented settings, not by its
  authors; a different deployment (more cores, a CDN) may change its numbers.
