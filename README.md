# shapeline

[![CI](https://github.com/dispbd/shapeline/actions/workflows/ci.yml/badge.svg)](https://github.com/dispbd/shapeline/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange.svg)

**A real-time sync service in Rust for Postgres and MongoDB.** It reads every change of the database once and
streams live, filtered subsets of tables (*shapes*) to thousands of clients over plain HTTP, in the
[Electric](https://electric-sql.com) shape protocol, so Electric's clients and anything built on them work
against it unchanged.

![One change stream in, a log per shape, thousands of live clients out](docs/images/overview.svg)

## Why it is interesting

- **Fast fan-out.** Each change is evaluated once per shape, not once per client, and stored as serialized JSON;
  answering a waiting client is a byte copy. A commit reaches **5000 live clients in about 8 ms** with
  **50–190 MB** of memory, on one 4-vCPU VM shared with Postgres and the load generator.
- **Rules that read other tables.** "The todos of the lists I'm a member of" is a subquery. Electric doesn't
  follow the `members` table, so such a shape goes stale when a membership changes. shapeline follows it and
  moves rows into and out of the shape when a membership changes, without making clients reload (about 20 ms
  from the join to the client, instead of a full refetch).
- **Two databases, one engine.** Postgres through logical replication (one slot for any number of app
  instances), MongoDB through a change stream. Both sit behind a small `Source` trait; the engine and protocol
  don't know which one they read.
- **Correct by construction.** Simple conditions are evaluated in Rust; anything subtle (collations,
  functions, subqueries) is sent back to the database, so a change is judged exactly as the first load was.
  First loads and the live stream meet at one snapshot position: no change lost, none counted twice.

## Results

From [docs/benchmark.md](docs/benchmark.md) and [docs/mongodb.md](docs/mongodb.md): live clients following
shapes, time from a commit until every client of its shape has the row.

| | Clients | Inserts/s | Commit → all clients (p50 / p95) | Memory |
|---|---|---|---|---|
| **shapeline** (Postgres) | 1000 | 1000 | **9–32 / 29–102 ms** | 54–58 MB |
| **shapeline** (Postgres) | 5000 | 500 | **8 / 10 ms** | 185 MB |
| Electric 1.8, tuned, behind Varnish | 1000 | 1000 | 632 / 1083 ms | 297 MB |
| Electric 1.8, tuned, behind Varnish | 5000 | 500 | 18 / 48 ms | 293 MB |
| Electric 1.8, tuned, no proxy | 1000 | 1000 | 5.7 / 14.2 s (230 missed) | 477 MB |
| **shapeline** (MongoDB, `$inSelect` rule) | 1000 | 1000 | **4.1 / 7.3 ms** | 93 MB |
| MongoDB `$lookup` for the same rule | 1000 | 608 | 7.0 / 8.6 s (121 missed) | 2.4 GB |

First loads of a 100,000-row shape by 100 clients at once: the clients of a shape share one read, so shapeline
serves all 100 in 1.1 s at a peak of 48 MB, against 16 s and 1.6 GB for tuned Electric without a proxy (1.6 s
behind Varnish; measured 2026-12-23). The fan-out table was measured on 2026-12-22 at 597020b, memory only (with
`DATA_DIR` the numbers are the same); the shapeline range is four runs, and the `$lookup` row is from 2026-12-09.

Electric was tuned by its documented settings, not by its authors, and everything ran on one shared VM; the
benchmark pages give the setup, every scenario, and the caveats.

## Quick start

```bash
# Postgres needs wal_level=logical.
docker run -d --name pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16 -c wal_level=logical
docker exec pg psql -U postgres -c "create table todos (id serial primary key, owner text, title text);
  insert into todos (owner, title) values ('ann', 'Write the docs');"

DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres cargo run --release
# or: docker build -t shapeline . && docker run --network host -e DATABASE_URL=… shapeline

# A shape: the rows of todos where owner = 'ann', then every change to them.
curl -i 'http://localhost:3100/v1/shape?table=todos&where="owner"=$1&params[1]=ann&offset=-1'
```

Point an Electric client at it:

```ts
import { ShapeStream, Shape } from '@electric-sql/client'

const stream = new ShapeStream({
  url: 'http://localhost:3100/v1/shape', // in production: your app's proxy, see the trust model
  params: { table: 'todos', where: '"owner" = $1', params: ['ann'] },
})
new Shape(stream).subscribe(({ rows }) => console.log(rows))
```

A `mongodb://` or `mongodb+srv://` `DATABASE_URL` serves shapes from MongoDB instead: `where` is then a query
filter in JSON. See [docs/mongodb.md](docs/mongodb.md).

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | (required) | The database; also used for the replication connection. `sslmode` and `sslrootcert` set TLS as in libpq ([deploy.md](docs/deploy.md#tls-to-postgres)) |
| `PORT` | `3100` | |
| `SLOT`, `PUBLICATION` | `shapeline` | Replication slot and publication names |
| `INSTALL` | `true` | Create the publication, add tables and set `REPLICA IDENTITY FULL` as tables are asked for |
| `KEEP_SECONDS` | `600` | How long changes are kept in memory; a client further behind reads from `DATA_DIR`, or loads its shape again without it |
| `MAX_CHANGES` | `100000` | Changes kept in memory per table |
| `DATA_DIR` | | Keep every change on disk here too: restarts and clients far behind carry on from their offset, and the slot is acknowledged as soon as changes are written ([architecture](docs/architecture.md#restarts-and-durability)) |
| `DISK_KEEP_SECONDS` | `604800` | How long changes are kept in `DATA_DIR` (7 days) |
| `DISK_MAX_MB` | `4096` | The most `DATA_DIR` keeps; the oldest changes go first |
| `LONG_POLL_MS` | `20000` | How long a live request waits for a change |
| `SECRET` | | When set, shape requests and `/metrics` must carry it: `Authorization: Bearer <value>` or `secret=<value>` |
| `CORS_ORIGINS` | | Origins browsers may call from (`https://app.example.com,…` or `*`); none by default |
| `POOL_SIZE` | `16` | Database connections for first loads and evaluations |
| `QUERY_TIMEOUT_MS` | `60000` | The longest a first load or an evaluation of a condition in the database may take |
| `SUBQUERIES` | `index` | MongoDB only: how `$inSelect` rules are followed, `index` or `lookup` ([docs/mongodb.md](docs/mongodb.md)) |
| `CHUNK_ROWS` | `10000` | The most rows in one response of a first load; a bigger shape comes in parts |
| `SNAPSHOT_MAX_MB` | `256` | Memory for the parts of first loads kept for the next clients of their shapes; `0` turns sharing off ([protocol.md](docs/protocol.md#shared-first-loads)) |
| `SNAPSHOT_KEEP_SECONDS` | `60` | For how long new clients of a shape join its last first load |
| `SSE_TIMEOUT_MS` | `60000` | How long a live SSE response (`live_sse=true`) stays open before the client reconnects |

`GET /v1/health` answers `{"status":"active"}` once the service has caught up with the database, 503 before.
`GET /metrics` gives Prometheus metrics: the stream, the slot's WAL, shapes, requests, first load times.
[docs/deploy.md](docs/deploy.md) covers TLS for Neon, Supabase and RDS, the secret, CORS, metrics, and keeping
the slot from filling the disk (`max_slot_wal_keep_size`).

> **Run it behind your app.** Like Electric, shapeline takes the condition from the request. Your app decides
> the condition from the signed-in user and proxies the request; set `SECRET` so only the app can call
> shapeline. See the [trust model](docs/protocol.md#trust-model).

## Documentation

| | |
|---|---|
| [Architecture](docs/architecture.md) | How a change travels from the database to a client, with diagrams; modules; design choices |
| [Protocol](docs/protocol.md) | Request parameters, the `deps` extension, errors, health, trust model |
| [Deployment](docs/deploy.md) | Docker, TLS to managed Postgres, secret and CORS, metrics, the slot and the WAL |
| [MongoDB](docs/mongodb.md) | Filters, `$inSelect` rules, how changes are followed, index against `$lookup` |
| [Benchmark](docs/benchmark.md) | shapeline, Electric (default, tuned, behind Varnish) and Bolide's TypeScript engine; live fan-out and first loads of big shapes |
| [Roadmap](docs/roadmap.md) | What comes after the proof of concept |

## Status and limits

A proof of concept, built to answer one question for the [Bolide](https://github.com/dispbd/bolide) framework:
is a sync engine in its own process, in Rust, worth having next to Electric and an in-app TypeScript engine?
The benchmarks say yes for fan-out, write rate and memory. What it doesn't do yet:

- Without `DATA_DIR`, the change log is in memory: a restart replays what is kept from the slot, and a client
  further behind than `KEEP_SECONDS` loads its shapes again.
- One instance per slot; no cluster.
- A composite-type column comes out as its text form in changes (`(1,x)`), though `to_jsonb` gives an object in
  first loads.
- A shape that reads other tables (`deps`, `$inSelect`) loads in one response, read for each client: only shapes
  without them share their first loads.
- No compaction, no subset snapshots (`subset__*`). Responses carry cache headers like Electric's, so a CDN or
  Varnish can collapse requests.

## Development

```bash
cargo test --workspace   # unit tests; the end-to-end ones run when their database is set:
PG_URL=postgres://postgres:postgres@localhost:5432/postgres \
MONGO_URL='mongodb://localhost:27017/?directConnection=true' cargo test --workspace
```

Postgres needs `wal_level=logical`, MongoDB a replica set; each test makes its own database (and slot). CI runs
`cargo fmt`, `clippy -D warnings` and the end-to-end tests against both. The load generator is in
[`bench/`](bench): `cargo build --release --workspace`, then `bench/run.sh NAME http://localhost:3100` (live clients),
`target/release/first-load` (big first loads) or `bench/run-mongo.sh`.

## License

Apache-2.0
