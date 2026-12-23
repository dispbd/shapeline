# Benchmark: shapeline, Electric and Bolide's replicationSync

Measured on 2026-12-22 at shapeline 597020b (with the on-disk log and first loads in parts) with `bench/run.sh`
(the load generator in `bench/`), one service at a time, restarted before each scenario. The Bolide and
default-Electric tables near the end are from the first run, on 2026-12-09 (shapeline e0c5b6f).

**Machine:** one cloud VM, 4 vCPU (Xeon @ 2.1 GHz), 16 GB RAM. Postgres 16 (`wal_level=logical`, from apt), the
service, the load generator and the writers all share these 4 cores, so the heaviest scenarios measure the
machine as much as the service. Runs on this VM vary: the same scenario (1000 clients, 1000 inserts/s) gave
shapeline a p50 of 9, 14, 18 and 32 ms in four runs, so read differences under about 2× in the loaded columns
as noise.

**Scenario:** live clients follow 10 shapes (`owner = $1`, 50 for 5000 clients) of a table with 1000 rows.
*Idle* is one insert at a time: commit → every client of the shape has the row. *Under load* is writers
inserting at the given rate for 5 s while the clients listen; every 20th row is timed the same way, and a row
that hasn't reached every client 10 s after the writers stop counts as missed. Each insert is its own
transaction. The first scenario has no rate limit: the writers insert as fast as they can.

**Services:**

- **shapeline**: the release build of this repository, memory only (no `DATA_DIR`) unless the table says so.
- **Electric, tuned**: `electricsql/electric:latest` (1.8.1) in Docker with host networking, tuned for this
  test: in-memory storage (`ELECTRIC_STORAGE=MEMORY`, `ELECTRIC_PERSISTENT_STATE=MEMORY`), no per-connection
  request limit (`ELECTRIC_TWEAKS_CONN_MAX_REQUESTS`, which otherwise closes keep-alive connections under load),
  higher request limits (`ELECTRIC_MAX_CONCURRENT_REQUESTS`; the default of 300 first loads at once answers 503
  to the rest), `ELECTRIC_LOG_LEVEL=warning`.
- **… + Varnish**: the same service behind Varnish (`varnish:stable`, a VCL that caches by URL and nothing
  else). Electric is meant to run behind a CDN or proxy that collapses the requests of the clients of one shape
  into one; shapeline sends the same kind of cache headers. The RSS columns are the service's only.
- **replicationSync**: Bolide's TypeScript sync source (`@bolide/data`) on Node 22, behind a small HTTP
  wrapper (`packages/data/bench/replication-server.ts` in Bolide). It reads the same WAL but filters each
  change per request rather than once per shape.

## shapeline

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline | 100 | 0.1 s | 0.6 / 1.3 ms | 12568 | 17.7 / 41.7 ms | 17 MB | 81 MB | 0 / 0 |
| shapeline | 100 | 0.1 s | 0.6 / 0.8 ms | 1000 | 0.9 / 1.8 ms | 17 MB | 22 MB | 0 / 0 |
| shapeline | 1000 | 0.7 s | 3.9 / 6.3 ms | 1000 | 32.1 / 101.8 ms | 47 MB | 54 MB | 0 / 0 |
| shapeline | 1000 | 0.7 s | 4.2 / 6.2 ms | 4991 | 2323.4 / 3773.6 ms | 48 MB | 98 MB | 0 / 0 |
| shapeline | 5000 | 2.0 s | 4.2 / 6.0 ms | 501 | 7.6 / 10.0 ms | 161 MB | 185 MB | 0 / 0 |

## shapeline with its change log on disk (`DATA_DIR`)

The same scenarios with `DATA_DIR` set: every change is written to the log on disk before it reaches memory,
and the log syncs once a second.

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline, `DATA_DIR` | 100 | 0.1 s | 0.6 / 1.0 ms | 15416 | 31.3 / 74.0 ms | 17 MB | 95 MB | 0 / 0 |
| shapeline, `DATA_DIR` | 100 | 0.1 s | 0.6 / 0.8 ms | 1000 | 0.9 / 1.7 ms | 17 MB | 23 MB | 0 / 0 |
| shapeline, `DATA_DIR` | 1000 | 0.6 s | 4.1 / 6.1 ms | 1000 | 22.7 / 79.3 ms | 46 MB | 57 MB | 0 / 0 |
| shapeline, `DATA_DIR` | 1000 | 0.6 s | 3.9 / 6.4 ms | 4983 | 1691.9 / 3257.5 ms | 51 MB | 83 MB | 0 / 0 |
| shapeline, `DATA_DIR` | 5000 | 2.0 s | 4.3 / 6.7 ms | 501 | 7.3 / 11.8 ms | 163 MB | 188 MB | 0 / 0 |

The disk costs nothing measurable: every row is within the run-to-run noise of the memory-only table. What it
buys isn't in the table: the slot is acknowledged within a second instead of `KEEP_SECONDS` behind, so memory
can keep a short window (`KEEP_SECONDS`, `MAX_CHANGES`) while clients days behind still carry on from their
offset.

## shapeline + Varnish

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| shapeline+varnish | 100 | 0.1 s | 0.9 / 1.4 ms | 13398 | 167.1 / 324.0 ms | 14 MB | 81 MB | 0 / 0 |
| shapeline+varnish | 100 | 0.1 s | 1.0 / 1.5 ms | 997 | 1.4 / 2.5 ms | 14 MB | 19 MB | 0 / 0 |
| shapeline+varnish | 1000 | 0.4 s | 4.8 / 6.5 ms | 1000 | 918.5 / 1189.5 ms | 14 MB | 19 MB | 0 / 0 |
| shapeline+varnish | 1000 | 0.4 s | 4.6 / 7.1 ms | 4989 | 2136.4 / 2866.5 ms | 13 MB | 39 MB | 0 / 0 |
| shapeline+varnish | 5000 | 1.2 s | 5.3 / 6.4 ms | 501 | 10.2 / 14.3 ms | 15 MB | 18 MB | 0 / 0 |

## Electric, tuned

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric-tuned | 100 | 0.2 s | 3.5 / 5.3 ms | 13319 | 7997.3 / 13863.8 ms (3145 missed) | 317 MB | 321 MB | 0 / 1 |
| electric-tuned | 100 | 0.2 s | 3.0 / 5.6 ms | 998 | 4804.6 / 8788.1 ms | 308 MB | 311 MB | 0 / 1 |
| electric-tuned | 1000 | 1.6 s | 31.2 / 40.9 ms | 997 | 5696.7 / 14213.6 ms (230 missed) | 471 MB | 477 MB | 0 / 84 |
| electric-tuned | 1000 | 1.6 s | 27.1 / 34.1 ms | 4981 | 6614.5 / 11429.3 ms (1224 missed) | 399 MB | 411 MB | 0 / 49 |
| electric-tuned | 5000 | 6.9 s | 25.8 / 34.9 ms | 499 | 7222.2 / 10580.3 ms (95 missed) | 728 MB | 735 MB | 0 / 47 |

## Electric, tuned, + Varnish

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric+varnish | 100 | 0.1 s | 1.7 / 2.7 ms | 14502 | 7747.2 / 13465.7 ms (2963 missed) | 298 MB | 311 MB | 0 / 0 |
| electric+varnish | 100 | 0.1 s | 1.9 / 2.6 ms | 1000 | 4.4 / 7.9 ms | 296 MB | 297 MB | 0 / 0 |
| electric+varnish | 1000 | 0.5 s | 5.9 / 7.4 ms | 1000 | 632.4 / 1082.6 ms | 293 MB | 297 MB | 0 / 0 |
| electric+varnish | 1000 | 0.5 s | 6.6 / 9.7 ms | 4990 | 7980.1 / 9028.1 ms | 282 MB | 300 MB | 0 / 0 |
| electric+varnish | 5000 | 1.5 s | 6.7 / 9.1 ms | 501 | 17.7 / 47.7 ms | 290 MB | 293 MB | 0 / 0 |

## Bolide replicationSync (TypeScript), 2026-12-09

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| replicationSync | 100 | 0.2 s | 13.8 / 25.0 ms | 15876 | 7587.7 / 11776.6 ms (1749 missed) | 99 MB | 696 MB | 0 / 0 |
| replicationSync | 100 | 0.2 s | 11.5 / 29.3 ms | 1000 | 15.3 / 24.9 ms | 82 MB | 149 MB | 0 / 0 |
| replicationSync | 1000 | 1.4 s | 90.4 / 142.9 ms | 1000 | 170.3 / 294.1 ms | 121 MB | 264 MB | 0 / 0 |
| replicationSync | 1000 | 1.4 s | 84.5 / 164.0 ms | 4990 | 5852.8 / 11709.6 ms (528 missed) | 125 MB | 1006 MB | 0 / 0 |
| replicationSync | 5000 | 28.8 s | 489.4 / 849.3 ms | 501 | 979.8 / 1650.9 ms | 191 MB | 487 MB | 0 / 0 |

## Electric with default settings, 2026-12-09

Before tuning, with on-disk storage and default limits:

| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |
|---|---|---|---|---|---|---|---|---|
| electric | 100 | 0.2 s | 3.7 / 5.7 ms | 19715 | 8367.0 / 14266.0 ms (4775 missed) | 320 MB | 320 MB | 0 / 409 |
| electric | 100 | 0.2 s | 4.0 / 75.3 ms (15 missed) | 1000 | 5724.6 / 10762.5 ms (72 missed) | 319 MB | 319 MB | 0 / 470 |
| electric | 1000 | 1.6 s | 22.1 / 35.2 ms | 1000 | 6988.3 / 13872.0 ms (216 missed) | 465 MB | 467 MB | 0 / 3775 |
| electric | 1000 | 45.9 s | 23.3 / 26.9 ms | 4988 | 8143.6 / 12276.3 ms (1216 missed) | 390 MB | 427 MB | 0 / 7037 |
| electric | 5000 | (didn't finish: clients hadn't loaded their shapes after 120 s) | | | | | | |
| electric | 5000 | (didn't finish: clients hadn't loaded their shapes after 120 s) | | | | | | |

## First loads of a big shape

`bench/src/bin/first-load.rs`: a table of 100,000 or 500,000 rows (about 220 bytes of JSON each), one shape
for the whole table. *Cold* is one client loading it while the service has nothing; *warm* is then `Clients`
clients loading the same shape at once. Each client follows the load to the end (shapeline's parts of
`CHUNK_ROWS` = 10,000 rows, Electric's chunks) and checks that it got every row.

Measured again on 2026-12-23 with the clients of a shape sharing its first load (`SNAPSHOT_MAX_MB`, see
[protocol.md](protocol.md#shared-first-loads)), on a fresh VM of the same size, with Electric tuned as above and
rerun on the same VM. `SNAPSHOT_MAX_MB=0` is how every shapeline load worked before: each client reads Postgres.
Varnish had `VARNISH_SIZE=2G` (with the default 100 MB, Electric's 500,000-row load broke off mid-response).

| Service | Rows | Size | Cold load, 1 client | Clients | All warm loads done | Per client (p50 / p95) | RSS before | RSS peak | Errors |
|---|---|---|---|---|---|---|---|---|---|
| **shapeline** | 100000 | 22 MB | 0.65 s | 100 | **1.13 s** | 1.06 / 1.12 s | 11 MB | 48 MB | 0 |
| shapeline, `SNAPSHOT_MAX_MB=0` | 100000 | 22 MB | 0.65 s | 100 | 17.58 s | 17.55 / 17.56 s | 11 MB | 134 MB | 0 |
| shapeline, one response (`CHUNK_ROWS` = 10M) | 100000 | 22 MB | 0.63 s | 100 | 1.56 s | 1.24 / 1.53 s | 11 MB | 147 MB | 0 |
| Electric, tuned | 100000 | 26 MB | 0.76 s | 100 | 16.21 s | 15.88 / 16.17 s | 269 MB | 1665 MB | 0 |
| shapeline + Varnish | 100000 | 22 MB | 0.61 s | 100 | 0.99 s | 0.94 / 0.99 s | 11 MB | 63 MB | 0 |
| Electric, tuned, + Varnish | 100000 | 26 MB | 0.79 s | 100 | 1.57 s | 1.28 / 1.54 s | 284 MB | 378 MB | 0 |
| **shapeline** | 500000 | 113 MB | 3.16 s | 20 | **1.05 s** | 1.01 / 1.05 s | 11 MB | 135 MB | 0 |
| shapeline, `SNAPSHOT_MAX_MB=0` | 500000 | 113 MB | 3.28 s | 20 | 19.41 s | 18.93 / 19.38 s | 11 MB | 130 MB | 0 |
| shapeline, one response (`CHUNK_ROWS` = 10M) | 500000 | 113 MB | 3.09 s | 20 | 1.81 s | 1.30 / 1.81 s | 11 MB | 792 MB | 0 |
| Electric, tuned | 500000 | 131 MB | 4.16 s | 20 | 16.66 s | 16.44 / 16.53 s | 292 MB | 873 MB | 0 |
| shapeline + Varnish | 500000 | 113 MB | 3.20 s | 20 | 1.01 s | 1.00 / 1.00 s | 11 MB | 160 MB | 0 |
| Electric, tuned, + Varnish | 500000 | 131 MB | 4.16 s | 20 | 2.01 s | 1.40 / 1.93 s | 288 MB | 672 MB | 0 |

- **The clients of a shape share one read.** The warm clients join the cold client's load: they get its parts
  from memory, with its handle and offset, and catch up from the shape's log (`/metrics` counted 11 parts read
  from Postgres and 1100 answered from memory in the 100,000-row run). 100 warm loads of 100,000 rows take 1.1 s
  instead of 17.6 s, 14× faster than tuned Electric without a proxy (16.2 s) and as fast as either service
  behind Varnish.
- **Memory stays low.** What is kept is the encoded parts, once per shape: 22 MB and 113 MB here. shapeline
  peaks at 48–160 MB against 0.4–1.6 GB for Electric. Kept parts are capped at `SNAPSHOT_MAX_MB` (256 MB by
  default) over all shapes and dropped after `SNAPSHOT_KEEP_SECONDS` unused; one response (`CHUNK_ROWS` = 10M)
  still costs a copy per response being sent, hence 792 MB.
- **Behind a proxy, kept parts stay cacheable.** A kept part never changes, so it is sent with the long cache
  lifetime of a catch-up response, and Varnish keeps every part, not just the first. shapeline + Varnish loads
  500,000 rows for 20 clients in 1.0 s, against 3.9 s before (when parts could be cached for a second) and
  2.0 s for Electric + Varnish.

The 2026-12-22 run (before shared loads, at 597020b) gave shapeline 22.5 s for the 100,000-row warm loads and
20.0 s for 500,000 rows, close to the `SNAPSHOT_MAX_MB=0` rows above. It also found two bugs in shared first
loads, fixed with it: the service forgot a load's parts once one client had read the last one, and a client
reading an early part again took the later parts from the others. Behind Varnish, clients that shared the first
part then got 409 and loaded again (76 times in the 100,000-row run).

## Reading the numbers

- **Fan-out.** shapeline evaluates each change once per shape and wakes only the clients of the shapes that
  got something. A commit reaches 1000 or 5000 idle clients in about 4 ms, and 5000 clients in about 8 ms at
  500 inserts/s. Tuned Electric needs Varnish in front to come close (6–7 ms for 1000 and 5000 clients idle,
  18 ms for 5000 clients under load); without it, it falls seconds behind at 1000 inserts/s even with 100
  clients, and takes 26 ms idle and 7 s under load for 5000.
- **Write rate.** Electric's ingest is the limit: at 1000 inserts/s with 1000 clients it is 0.6 s behind even
  behind Varnish, and at 5000/s 8 s. shapeline keeps 1000 clients at 1000 inserts/s within 9–32 ms (p50, four
  runs) and 100 clients within 18 ms while the writers insert 12,500 rows/s as fast as they can. At 1000 clients
  and 5000 inserts/s (500,000 row deliveries a second) the VM is saturated: the load generator and Postgres take
  most of it, and shapeline falls 1.7–2.3 s behind.
- **Varnish in front of shapeline** doesn't help fan-out on this box: shapeline already answers each shape's
  clients from one log, and Varnish costs CPU that the scenario doesn't have (at 1000 clients and 1000
  inserts/s it is 0.9 s behind against 32 ms without it). shapeline shares first loads of a shape itself
  (above), so a proxy is for deployments that want a CDN anyway.
- **The on-disk log** (`DATA_DIR`) costs nothing measurable in these scenarios.
- **Bolide's replicationSync** (2026-12-09) is 20–100× slower at 1000–5000 clients (170 ms and 980 ms under load
  against 8 ms), takes 29 s to serve 5000 first loads (shapeline 2 s) and peaks at 0.5–1 GB. Part of the gap is
  the design (per-request filtering), not the language: a TypeScript service with per-shape logs would close
  some of it.
- **Memory**: shapeline 15–190 MB in the live scenarios and 60–140 MB while serving big first loads; Electric
  300–735 MB live and up to 1.6 GB for big first loads; replicationSync 150 MB–1 GB peaks.
- **Caveats.** One 4-core VM is not a production setup, and the load generator shares it. The shapeline
  numbers are for its fast path: conditions that it evaluates itself. A condition with a subquery is evaluated
  by Postgres, once per shape and batch of changes. Electric was tuned by its documented settings, not by its
  authors; a different deployment (more cores, a CDN) may change its numbers.
