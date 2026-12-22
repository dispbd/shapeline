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
| `offset` | `-1` for a first load, then the `electric-offset` of the last response. |
| `handle` | The `electric-handle` of the first response. |
| `live` | `true` once caught up: the request waits up to `LONG_POLL_MS` for a change. |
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
| `409` + `must-refetch` | The client is behind what is kept (`KEEP_SECONDS`, `MAX_CHANGES`), a table was truncated, or a MongoDB change came without its images. | Electric's clients load the shape again. |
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
