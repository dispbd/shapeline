# shapeline

A small sync service in Rust for Postgres and MongoDB. From Postgres it reads the write-ahead log through
logical replication (from MongoDB, a change stream: see [docs/mongodb.md](docs/mongodb.md)) and serves
**shapes** (the rows of one table that match a condition) to clients over HTTP, in the
[Electric](https://electric-sql.com) shape protocol. Electric's clients, and anything built on them, work
against it unchanged.

What it adds to that protocol: **rules that read other tables.** A shape like "the todos of the lists I'm a
member of" is `list_id in (select list_id from members where user_id = $1)`. Electric doesn't follow the
`members` table, so such a shape goes stale when a membership changes. shapeline is told which rows of
`members` the rule reads (`deps`, below), notices when one of them changes, and sends the rows that change
moved into or out of the shape, tagged with the transaction that moved them.

Status: proof of concept. It was written to answer one question for the [Bolide](https://github.com/dispbd/bolide)
framework: is a sync engine in its own process, in Rust, worth having next to Electric and Bolide's in-app
TypeScript engine? The benchmark below is the answer so far.

## How it works

```
Postgres ──WAL (pgoutput)──▶ change log per table (memory) ──▶ shape log per shape ──▶ long-poll clients
                                                                   ▲
                                   condition evaluated once per shape, in Rust or in Postgres
```

- **One replication slot** for the whole service, however many app instances use it. Changes are kept per
  table for `KEEP_SECONDS`; the slot is acknowledged only up to the oldest change kept, so a restart reads them
  again from Postgres.
- **A log per shape.** The first client of a shape (table, condition, columns) builds its log; every later
  change is evaluated once for the shape, not once per client, and kept as serialized JSON. A long-poll answer
  is a copy of bytes.
- **Conditions are evaluated in the service** when they use the simple, safe part of SQL: `and`, `or`, `not`,
  `=`, `<>`, `<`, `<=`, `>`, `>=`, `in (...)`, `is [not] null` on integers, floats, booleans, and equality on
  text and uuid. Anything else (subqueries, functions, text ordering, which depends on the collation) is
  evaluated by Postgres with `jsonb_populate_record`, so it means exactly what the first load meant.
- **First loads** read a repeatable-read snapshot and start the client's offset before any transaction that
  the snapshot didn't see yet, so no change slips between the load and the stream.
- **Values** from the WAL are turned into JSON the way `to_jsonb` does (numbers, booleans, json, ISO
  timestamps in UTC), so a row looks the same whether it came in a first load or a change.

## Run it

```bash
# Postgres needs wal_level=logical.
DATABASE_URL=postgres://postgres:postgres@localhost:5432/app cargo run --release
curl 'http://localhost:3100/v1/shape?table=todos&where="owner"=$1&params[1]=ann&offset=-1'
```

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | (required) | The database; also used for the replication connection |
| `PORT` | `3100` | |
| `SLOT`, `PUBLICATION` | `shapeline` | Replication slot and publication names |
| `INSTALL` | `true` | Create the publication, add tables and set `REPLICA IDENTITY FULL` as tables are asked for |
| `KEEP_SECONDS` | `600` | How long changes are kept; a client further behind loads its shape again |
| `MAX_CHANGES` | `100000` | Changes kept per table |
| `LONG_POLL_MS` | `20000` | How long a live request waits for a change |
| `SECRET` | | When set, every request must carry `secret=<value>` |
| `QUERY_TIMEOUT_MS` | `60000` | The longest a first load or an evaluation of a condition in Postgres may take |
| `SUBQUERIES` | `index` | MongoDB only: how `$inSelect` rules are followed, `index` or `lookup` ([docs/mongodb.md](docs/mongodb.md)) |

A `mongodb://` or `mongodb+srv://` `DATABASE_URL` serves shapes from MongoDB: `where` is then a query filter in
JSON, and rules that read other collections use `$inSelect`. See [docs/mongodb.md](docs/mongodb.md), with a
benchmark of keeping subquery values in Rust against MongoDB's `$lookup`.

`GET /v1/health` answers `{"status":"active"}` once the service has caught up with the database and while its
stream is up, and 503 with `starting` or `waiting` otherwise. A shape request that fails because the database
can't answer now gets 503 with `Retry-After`, which clients retry; one the database refuses (a bad condition, a
missing table) gets 400. Conditions run in read-only transactions.

## Protocol

`GET /v1/shape` with Electric's parameters: `table`, `columns`, `where`, `params[n]`, `offset`, `handle`,
`live`. One extension:

`deps` — a JSON list of `{"table", "where", "params"}`: the other tables the condition reads, each with the
condition that picks the rows it reads. For the todos example:

```
where   = "list_id" in (select m."list_id" from "members" m where m."user_id" = $1)
deps    = [{"table": "members", "where": "\"user_id\" = $1", "params": ["ann"]}]
```

When a change to `members` matches its condition (before or after the change), shapeline reads the shape's
rows again, once for all its clients, and sends the difference: inserts for rows that entered, deletes for rows
that left, each carrying the `txids` of the transaction that caused it, so a client waiting to confirm its own
write (joining a list) sees it at once. A change already visible to the read the shape was loaded with is not
counted twice. Where the source can't read the rows that way (MongoDB, whose `$inSelect` rules have their own index), clients get
`409 must-refetch` and load the shape again. An unqualified table in a condition is looked up in the shape table's
schema first.

**Trust model.** Like Electric, shapeline takes the condition from the request, so it belongs behind your
app, which decides the condition from the signed-in user and proxies the request. Never expose it to browsers
directly; set `SECRET` so only your app can call it. A condition only ever runs inside a single `SELECT`
(first loads in a read-only transaction), but it can still read any table the database user can.

## Benchmark

`bench/` is a load generator for anything that speaks the shape protocol, so the same scenarios run against
shapeline and Electric. It runs outside the service: live clients follow 10 shapes (`owner = $1`), then it
times how long a commit takes to reach every client of its shape, idle and while writers insert at a fixed
rate.

```bash
cargo build --release --workspace
RESTART='…' PIDOF='…' DATABASE_URL=… bench/run.sh NAME http://localhost:3100
```

Results are in [docs/benchmark.md](docs/benchmark.md). In short, on one 4-vCPU VM shared with Postgres and the
load generator, at 500–1000 inserts/s a commit reaches 1000 or 5000 live clients in about 8 ms with 50–170 MB
of memory. Electric, tuned for memory and behind Varnish, comes close on fan-out (7 ms idle) but falls behind
from about 3000 inserts/s; Bolide's TypeScript `replicationSync` takes 170 ms–1 s for the same fan-out.

Next steps: [docs/roadmap.md](docs/roadmap.md).

## Limits of the proof of concept

- The change log is in memory: a restart replays what is kept from the slot, and a client further behind than
  `KEEP_SECONDS` loads its shapes again. A log on disk is the next step.
- One instance per slot; no cluster.
- A table's columns are read once; restart after changing a synced table's columns.
- Arrays, domains and the scalar types come out as `to_jsonb` gives them; a composite-type column comes out as
  its text form in changes (`(1,x)`), though `to_jsonb` gives an object in first loads.
- No SSE, no compaction. Responses carry cache headers like Electric's, so a CDN or Varnish can collapse requests.

## Tests

```bash
cargo test --workspace   # unit tests; the end-to-end ones run when their database is set:
PG_URL=postgres://postgres:postgres@localhost:5432/postgres \
MONGO_URL='mongodb://localhost:27017/?directConnection=true' cargo test --workspace
```

Postgres needs `wal_level=logical`, MongoDB a replica set. Each test makes its own database (and slot).

## License

Apache-2.0
