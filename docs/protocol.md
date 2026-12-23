# Protocol

shapeline speaks [Electric's HTTP shape protocol](https://electric-sql.com/docs/api/http), so Electric's
clients work against it unchanged. This page lists what it accepts, the one extension it adds, and how it
answers errors.

## `GET /v1/shape`

| Parameter | |
|---|---|
| `table` | The table (`schema.table` or `table`), or the MongoDB collection. |
| `where` | Postgres: a SQL condition. MongoDB: a query filter in JSON ([mongodb.md](mongodb.md)). |
| `params[n]` | Values for `$1`, `$2`, …: the app never builds a condition from user input. |
| `columns` | The columns to send (the primary key is always included). Default: all. |
| `offset` | `-1` for a first load, `now` for only the changes from now on, then the `electric-offset` of the last response. |
| `handle` | The `electric-handle` of the first response. |
| `live` | `true` once caught up: the request waits up to `LONG_POLL_MS` for a change. |
| `live_sse` | With `live=true`: the changes as server-sent events on one response (also `experimental_live_sse`). |
| `cursor` | The `electric-cursor` of the last live response (for caches). |
| `deps` | The extension below. |
| `secret` | Required when the service runs with `SECRET`, unless the request has `Authorization: Bearer <secret>`. |

Responses are JSON arrays of messages (`insert`, `update`, `delete` with the row's key and value, and control
messages `up-to-date` and `must-refetch`), with the headers `electric-handle`, `electric-offset`,
`electric-cursor` (live) and `electric-up-to-date`. Changes from Postgres carry `txids`, so an optimistic client
can confirm its write. Updates from MongoDB carry only the fields that changed.

```bash
# First load, then follow.
curl -i 'http://localhost:3100/v1/shape?table=todos&where="owner"=$1&params[1]=ann&offset=-1'
curl -i 'http://localhost:3100/v1/shape?table=todos&where="owner"=$1&params[1]=ann&handle=<handle>&offset=<offset>&live=true'
```

### First loads in parts

A shape bigger than `CHUNK_ROWS` rows loads in parts, as Electric's do: each response has up to `CHUNK_ROWS`
rows and no `up-to-date`, and its `electric-offset` (`0_1`, `0_2`, …) asks for the next part. The last part ends
with `up-to-date` and the offset to follow the shape from. Memory per request stays at one part, however big the
shape. Electric's clients follow parts without any change.

Measured on a 500,000-row table (104 MB of messages), one client, local Postgres 16: the service's peak memory was
896 MB when the load was one response, 33 MB in parts of 10,000 rows (4.8 s) and 133 MB in parts of 50,000 rows
(3.5 s, against 4.0 s in one response).

Postgres reads each part in a snapshot of its own, in primary key order after the last row of the part before.
The offset the client follows from is the earliest of the parts', so every change made while the parts loaded
still reaches the client; some come twice (an insert of a row it has, a delete of one it never got), which
clients apply as they would anyway. MongoDB reads every part at the first part's cluster time, while its
snapshot history keeps it (`minSnapshotHistoryWindowInSeconds`, 5 minutes by default).

A shape that reads other tables (`deps`, `$inSelect`) still loads in one response. A part asked for after the
service restarted, or after its load was dropped (see below), gets `409` and the client loads again.

### Shared first loads

The parts of a first load are kept in memory, so the clients that load the same shape after it don't read the
database again. A client asking for `offset=-1` joins the shape's latest load when it started less than
`SNAPSHOT_KEEP_SECONDS` (60) ago and the changes since its offset are still kept: it gets the same handle, the
same parts and the same offset to follow from, and the changes made since come from the shape's log, as they do
for a client that took that long to load. A truncate (or anything else that makes the shape's clients load
again) starts a new load.

Kept parts never change, so a part after the first is sent with the cache lifetime of catch-up responses and a
caching proxy keeps it; the answer to `offset=-1` keeps the short first-load lifetime, since the next one may
be a new load. All kept parts together take at most `SNAPSHOT_MAX_MB` (256): to make room, the loads used
longest ago are dropped (a client still reading one gets `409` and loads again), and a load bigger than the
budget on its own keeps what it has and reads its later parts for each request. A load nobody asked for in
`SNAPSHOT_KEEP_SECONDS` is dropped. `SNAPSHOT_MAX_MB=0` turns sharing off.

### `offset=now`

The rows are skipped: the response is only `up-to-date`, with a handle and the current offset, and the client
follows the changes from there. For a client that has the rows some other way. A `handle` of the same shape is
kept; without one, the response gives a new one.

### Live changes as server-sent events

With `live=true&live_sse=true`, the response is `text/event-stream` and stays open for `SSE_TIMEOUT_MS`: each
message is an event (`data: {…}`), and each batch of changes ends with an `up-to-date` message whose
`global_last_seen_lsn` says where the client resumes. When the response ends, Electric's clients connect again
with `offset=<global_last_seen_lsn>_0`. From Postgres nothing comes twice; from MongoDB the changes of the last
cluster time may. A quiet response sends a comment every 15 s so proxies keep it open; a proxy in front must not
buffer it. A client that must load the shape again gets `409` when it connects.

## Extension: `deps`

A JSON list of `{"table", "where", "params"}`: the other tables the condition reads, each with the condition
that picks the rows it reads.

```
where   = "list_id" in (select m."list_id" from "members" m where m."user_id" = $1)
deps    = [{"table": "members", "where": "\"user_id\" = $1", "params": ["ann"]}]
```

When a change to `members` matches its condition (before or after the change), shapeline reads the shape's
rows again, once for all its clients, and sends the difference: inserts for rows that entered, deletes for rows
that left, each carrying the `txids` of the transaction that caused it, so a client waiting to confirm its own
write (joining a list) sees it at once. A change already visible to the read the shape was loaded with is not
counted twice. An unqualified table in a condition is looked up in the shape table's schema first.

MongoDB needs no `deps`: rules use `$inSelect` in the filter, and the service finds what they read from it. See
[mongodb.md](mongodb.md).

## Errors and health

| Status | When | Client |
|---|---|---|
| `400` | The database refuses the request: a bad condition, a missing table or column. | Fix the request. |
| `401` | `SECRET` is set and the request carries neither `Authorization: Bearer <secret>` nor `secret=`. | |
| `409` + `must-refetch` | The client is behind what is kept (`KEEP_SECONDS`, `MAX_CHANGES`, or `DISK_KEEP_SECONDS` and `DISK_MAX_MB` with `DATA_DIR`), a table was truncated, or a MongoDB change came without its images. | Electric's clients load the shape again. |
| `503` + `Retry-After` | The stream is starting, or the database can't answer now. | Clients retry. |

`GET /v1/health` answers `{"status":"active"}` once the service has caught up with the database and while its
stream is up, and 503 with `starting` or `waiting` otherwise. Use it as a readiness probe. `GET /metrics` gives
Prometheus metrics (with `SECRET`, it needs the secret too); see [deploy.md](deploy.md#metrics).

## Trust model

Like Electric, shapeline takes the condition from the request, so it belongs **behind your app**: the app
decides the condition from the signed-in user and proxies the request. Never expose shapeline to browsers
directly (it sends no CORS headers unless `CORS_ORIGINS` is set); set `SECRET` so only your app can call it. A condition only ever runs inside a single `SELECT` (first
loads in a read-only transaction), but it can still read any table the database user can, so give shapeline a
database user that sees only what clients may sync.
