# Architecture

shapeline sits between a database and many live clients. It reads every change of the database once, keeps
recent changes in memory, and serves **shapes** (the rows of one table that match a condition, plus every later
change to them) over HTTP in [Electric's shape protocol](https://electric-sql.com/docs/api/http). This page
explains how the pieces fit, how a change travels to a client, and why the design looks the way it does.

## The big picture

```mermaid
flowchart LR
    subgraph db [Database]
        PG[("Postgres<br/>WAL, logical replication")]
        MG[("MongoDB<br/>change stream")]
    end

    subgraph sl [shapeline]
        direction LR
        SRC["Source<br/>postgres.rs · mongo/"]
        ENG["Engine<br/>change log per table<br/>(memory, KEEP_SECONDS;<br/>disk, DATA_DIR)"]
        EV{{"Condition evaluator<br/>Rust fast path<br/>or database fallback"}}
        LOGS["Shape logs<br/>one per table + where + columns + deps<br/>serialized messages"]
        RT["Router<br/>wakes per-user shapes<br/>only for their values"]
        HTTP["HTTP · axum<br/>GET /v1/shape<br/>long poll"]
    end

    APP["Your app<br/>auth · picks the condition<br/>proxies the request"]
    CDN["CDN / Varnish<br/>(optional)"]
    C1["Electric client"]
    C2["Bolide · TanStack DB · ..."]

    PG -- "pgoutput, one slot" --> SRC
    MG -- "db.watch(), pre/post images" --> SRC
    SRC --> ENG
    ENG --> LOGS
    ENG -.-> RT
    RT -.-> LOGS
    LOGS <--> EV
    EV -. "jsonb_populate_record / $documents" .-> db
    LOGS --> HTTP
    HTTP --> CDN --> APP
    APP --> C1
    APP --> C2
```

Three ideas carry the design:

1. **Read the database once.** One replication slot (or one change stream) for the whole service, however many
   app instances and clients there are. Every change goes into an in-memory log per table.
2. **Evaluate once per shape, not once per client.** A shape is identified by its table, condition (with its
   parameters), columns and dependencies. Its first client creates a *shape log*; every change is evaluated for
   the shape once and stored as serialized JSON. A thousand clients of one shape cost one evaluation and a
   thousand byte copies.
3. **Never guess what a condition means.** The service evaluates the simple, unambiguous part of SQL (or MQL)
   itself, and sends everything else back to the database, so a change is judged exactly the way the first load
   was.

## Modules

| Module | Role |
|---|---|
| [`main.rs`](../src/main.rs) | Configuration from the environment, picks the source from `DATABASE_URL`, wires the HTTP routes, health, graceful shutdown. |
| [`access.rs`](../src/access.rs), [`metrics.rs`](../src/metrics.rs) | The secret (bearer or query, compared in constant time) and CORS behind a flag; `/metrics` in Prometheus's format. |
| [`source.rs`](../src/source.rs) | The `Source` trait: what a database must provide (capture changes, first loads, evaluate a condition, read a shape's rows now, snapshot visibility). The engine and the protocol never know which database they read. |
| [`engine.rs`](../src/engine.rs) | The change log: recent changes per table, the head position, readiness, pruning by age and count, reconnects. |
| [`disk.rs`](../src/disk.rs) | The change log on disk (`DATA_DIR`): segment files with checksummed records, recovery after a crash, retention. |
| [`postgres.rs`](../src/postgres.rs), [`pgoutput.rs`](../src/pgoutput.rs), [`sql.rs`](../src/sql.rs), [`tls.rs`](../src/tls.rs) | Postgres source: logical replication through one slot, a `pgoutput` decoder, first loads in a repeatable-read snapshot, values converted the way `to_jsonb` does; TLS for both connections by `sslmode`, as libpq reads it. |
| [`predicate.rs`](../src/predicate.rs) | Compiles the safe part of a SQL `where` (`and`, `or`, `not`, comparisons, `in`, `is null`) to a Rust matcher. A test runs thousands of random conditions on random rows both here and in Postgres and requires the same answer (collations, NaN, float4, literals Postgres reads its own way). |
| [`mongo/mod.rs`](../src/mongo/mod.rs), [`mongo/filter.rs`](../src/mongo/filter.rs), [`mongo/index.rs`](../src/mongo/index.rs) | MongoDB source: one change stream with resume tokens, snapshot first loads at a cluster time, an MQL matcher, and `$inSelect` rules kept in a Rust index. |
| [`shape.rs`](../src/shape.rs) | The protocol and the shape logs: request parsing, first loads (in parts), live long polls and SSE, cache headers, moving rows in and out when a dependency changes. |
| [`parts.rs`](../src/parts.rs) | First loads in parts, and the parts kept so that the next clients of a shape share them, within a memory budget. |
| [`route.rs`](../src/route.rs) | The router: wakes a shape only for the changes whose value it wants, so thousands of per-user shapes on one busy table don't each look at every change. |
| [`bench/`](../bench) | A load generator for anything that speaks the shape protocol, used for the [benchmarks](benchmark.md). |

## Positions and offsets

Every change has a position `(commit, index)`: the commit is a Postgres LSN or a MongoDB cluster time
(`seconds << 32 | increment`), the index is the change's place inside its transaction. A client's offset is that
position written as `commit_index`, so offsets are ordered, compact and the same for every client of a shape.
A page of a response never ends inside a transaction, so an offset never splits one.

## A change on its way to a client

```mermaid
sequenceDiagram
    autonumber
    participant DB as Postgres / MongoDB
    participant S as Source
    participant E as Engine (table log)
    participant L as Shape log
    participant X as Evaluator
    participant C as Live clients (long poll)

    C->>L: GET /v1/shape?live=true&offset=…
    Note over C,L: nothing new: the request waits (up to LONG_POLL_MS)
    DB->>S: commit (WAL record / change event)
    S->>E: append the transaction's changes, bump the table's version
    E-->>L: the shape log's task wakes<br/>(routed shapes: only if a value matches)
    L->>X: evaluate the batch once, old and new row
    alt condition compiles
        X-->>L: Rust matcher, no round trip
    else anything else
        X->>DB: one query for the batch, shared by identical shapes
        DB-->>X: which rows matched
    end
    L->>L: append serialized insert / update / delete messages
    L-->>C: every waiting client gets the same bytes, new offset and cursor
```

An update is sent as what it means for the shape: a row that starts matching is an insert, one that stops
matching is a delete, and one that matches before and after is an update. Postgres changes carry the
transaction id in `txids`, so an optimistic client can confirm its own write as soon as it sees it.

## First loads without gaps

A first load and the live stream must meet exactly: no change missed between them, none counted twice.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant H as shapeline
    participant E as Engine
    participant DB as Postgres

    C->>H: GET /v1/shape?table=todos&where=…&offset=-1
    H->>E: wait until the stream has caught up (ready)
    H->>DB: track the table (publication, REPLICA IDENTITY FULL), once
    H->>E: note the log's head
    H->>DB: SELECT in a read-only repeatable-read snapshot, plus pg_current_snapshot()
    DB-->>H: rows + snapshot (xmin:xmax:xip)
    H->>E: any transaction already in the log that the snapshot didn't see?
    Note over H,E: start the client's offset just before the first such one
    H-->>C: rows, handle, offset
    C->>H: GET …&offset=<offset>&live=true
```

At start, the service also waits until the replication stream has re-read the WAL up to the current position
(it writes a logical message and waits for it), so a load is never served while old changes are still arriving.
MongoDB does the same with `readConcern: snapshot` at the log's head cluster time.

A shape bigger than `CHUNK_ROWS` loads in parts, one response each, in primary key order. Postgres reads each part
in a new snapshot and gives the client the earliest part's offset, so the changes made during the load still
reach it (some twice); MongoDB reads every part at the first one's cluster time. See
[protocol.md](protocol.md#first-loads-in-parts).

The parts are kept (up to `SNAPSHOT_MAX_MB`), and the clients that load the same shape in the next minute join
the load: same parts, same offset, and the changes since from the shape's log. A thousand clients opening the
same big shape cost one read of the database, not a thousand. See
[protocol.md](protocol.md#shared-first-loads).

## Rules that read other tables

The protocol extension is `deps`: the other tables a condition reads, each with the condition that picks the rows
it reads. For "the todos of the lists I am a member of":

```
where = "list_id" in (select m."list_id" from "members" m where m."user_id" = $1)
deps  = [{"table": "members", "where": "\"user_id\" = $1", "params": ["ann"]}]
```

```mermaid
sequenceDiagram
    autonumber
    participant DB as Postgres
    participant E as Engine
    participant L as Shape log ("Ann's todos")
    participant C as Ann's clients

    DB->>E: INSERT INTO members (user_id = 'ann', list_id = 7)
    E-->>L: a change of a dep table matched its condition
    L->>DB: read the shape's rows now (once, for all its clients) + snapshot
    DB-->>L: rows
    L->>L: diff against the rows the shape had
    L-->>C: inserts for the todos of list 7 (deletes when Ann leaves),<br/>tagged with the txid of the join
    Note over L: a change the read already saw is not counted twice (snapshot visibility)
```

Clients never reload the shape for a membership change; a join reaches the client in about 20 ms instead of a
full refetch. MongoDB finds the dependency in the filter itself (`$inSelect`) and goes further: it keeps each
subquery's values in a Rust index, counted by the documents that give them, so a change of `todos` is matched
with no round trip and the router wakes only the shapes whose lists it touches. See [mongodb.md](mongodb.md).

## Many clients, little work

- **Shared evaluation.** Clients of a shape that wake together evaluate the new changes once, under the shape
  log's lock; identical conditions that need the database share one query per batch.
- **Routing.** For rules that require a field to be one of a set of values (`list in $inSelect(...)`), one task
  per table reads each change once and wakes only the shapes registered for its value.
- **Cache headers like Electric's.** Catch-up pages never change and are cacheable for a week; live answers carry
  a cursor shared by all clients of a shape (20-second intervals), so a CDN or Varnish in front can collapse
  their requests into one.
- **Cleanup.** A sweep drops the logs of shapes nobody asked for in five minutes, and the compiled conditions
  that only they used.
- **Column changes.** Postgres sends a relation message before a table's first change in a session and again
  after anything that may have changed it. When one describes other columns than the last, or the catalog
  disagrees with how the table was described (a new collation, which the message doesn't carry), the table is
  described again, the next request tracks it anew, and a truncate in its log makes its clients load again.
  Shape handles include a hash of the table's columns and types, so a handle from before the change names
  another shape.

## Restarts and durability

Without `DATA_DIR`, the change log lives in memory. Postgres keeps the rest: the slot is acknowledged only up to
the oldest change still kept, so after a restart Postgres sends those changes again and the log is rebuilt;
clients further behind than `KEEP_SECONDS` get `409 must-refetch` and load their shape again.

With `DATA_DIR`, every change of a tracked table is also appended to segment files there (`src/disk.rs`), before
it reaches memory. Each second the open segment is synced, and only then is the slot (or the MongoDB resume
token) acknowledged, up to the head of the stream: the database no longer holds `KEEP_SECONDS` of WAL. Memory
keeps the recent changes as before; a client behind them gets its pages from disk, evaluated for that request,
one segment (16 MB) at a time, until it reaches what memory has. Those pages never change, so a caching proxy
keeps them too. On start the tables of the log are tracked again before the stream starts, and the stream
resumes after the last commit written, so clients from before a restart carry on from their offset. A torn end
(a crash in the middle of a write) is cut off at the last whole commit; a log of another database or slot is
discarded. Old segments go after `DISK_KEEP_SECONDS` or past `DISK_MAX_MB`; clients behind that load again. MongoDB resume tokens are saved in the
`shapeline_state` collection with the collections clients follow. Handles include the database's system id, so a
handle from another (or a restored) database is never taken for this one's.

## Design choices

| Choice | Why | Cost |
|---|---|---|
| Speak Electric's protocol | Existing clients (Electric's, TanStack DB, Bolide) work unchanged; the service can be compared with Electric directly. | Bound to its message format; extensions (`deps`) must stay optional. |
| A separate process, in Rust | One slot for many app instances; predictable memory and latency with thousands of long polls. | One more service to deploy. |
| Logs per shape, messages serialized once | Fan-out becomes a byte copy; cost grows with shapes, not clients. | Memory per active shape (bounded by `KEEP_SECONDS` / `MAX_CHANGES`). |
| Rust fast path, database fallback | Most real conditions are simple comparisons; anything subtle (collations, functions, subqueries) keeps the database's own meaning. | Fallback conditions cost one query per shape and batch. |
| `Source` trait | Postgres and MongoDB behind one engine and one protocol. | The lowest common denominator is explicit: some features (row moves on Postgres, the index on MongoDB) are per source. |
| Memory, and optionally a log on disk | Memory is simple and fast; the disk log (`DATA_DIR`) keeps days of changes in segment files, without a database engine. | Disk pages are evaluated per request, not kept per shape; shape logs themselves are rebuilt after a restart. |
