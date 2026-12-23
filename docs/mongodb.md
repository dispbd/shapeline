# MongoDB source

shapeline serves shapes from a MongoDB database too: a `DATABASE_URL` that starts with `mongodb://` or
`mongodb+srv://` selects it. Clients see the same shape protocol; a shape is a collection and a filter.

```bash
# MongoDB must be a replica set (a single node is fine: mongod --replSet rs0, then rs.initiate()).
DATABASE_URL='mongodb://localhost:27017/app?directConnection=true' cargo run --release
curl -G 'http://localhost:3100/v1/shape' --data-urlencode 'table=todos' --data-urlencode offset=-1 \
  --data-urlencode 'where={"owner": "$1"}' --data-urlencode 'params[1]=ann'
```

## Filters

`where` is a MongoDB query filter in JSON (Extended JSON for types such as `{"$oid": …}` or `{"$date": …}`).
A string `"$1"`, `"$2"`, … anywhere in it is replaced by that parameter, so the app never builds JSON from user
input. Everything MongoDB's `find` accepts works: the service evaluates the common operators itself (`$eq`,
`$ne`, `$gt(e)`, `$lt(e)`, `$in`, `$nin`, `$exists`, `$and`, `$or`, `$nor`, `$not`, dotted paths, arrays) and
asks MongoDB (`$documents` + `$match`) for anything else, so a filter always means what the first load meant.

**Rules that read other collections** use one extension, `$inSelect`:

```json
{"list": {"$inSelect": {"from": "members", "select": "list", "where": {"user": "$1"}}}}
```

"todos whose `list` is one of the `list` values of my `members` documents". No `deps` parameter is needed:
the service knows from the filter which collection and which documents the rule reads.

## How it follows changes

- **One change stream for the database** (`db.watch()`), with pre- and post-images: the service turns on
  `changeStreamPreAndPostImages` for each collection a shape asks for. A change without its images (turned off,
  or expired) makes the clients of that collection's shapes load again, as do `drop`, `rename` and
  `dropDatabase`.
- **Positions** are the change's cluster time and its index within it, since a transaction, or a write of many
  documents, gives all its changes one cluster time.
- **Resume tokens** are saved in the `shapeline_state` collection (one document per `SLOT`), together with the
  collections clients follow, so a restart resumes the stream where the kept changes begin.
- **First loads** read a snapshot (`readConcern: snapshot, atClusterTime`) at the head of the change log: the
  load and the stream meet at one position, with no change lost or seen twice. An idle database's head is
  moved forward with a small write first, since MongoDB keeps snapshot history for about a minute.
- **Updates** send only the fields that changed (MongoDB's `updateDescription`), like Electric's partial updates.

## Rules with `$inSelect`: two strategies

`SUBQUERIES=index` (the default) keeps each rule's selected values in the service, counted by the documents
that give them, and updated from the same change stream. A change of `todos` is matched against the values as
they were at that change, with no round trip. When a `members` change makes a value appear or go, the service
reads the rows of that value from MongoDB as of that change and sends them as inserts or deletes: the client
doesn't load the shape again. A router wakes a shape only for changes whose `list` is one of its values, so
thousands of per-user shapes on one busy collection don't each look at every change.

`SUBQUERIES=lookup` keeps no values: each batch of changes is evaluated by MongoDB (`$documents` and `$lookup`
into `members`). The shape keeps the keys of its rows instead, read at a cluster time; when a `members`
document the rule reads changes after that time, the service reads the shape's rows again (once for all its
clients) and sends the difference as inserts and deletes. Clients don't load the shape again here either, but
each such change costs a read of the whole shape. Rules the index can't follow (see Limits) work the same way.

## Benchmark: index against `$lookup`

`bench/run-mongo.sh` (the `mongo-rules` load generator): `USERS` users, each in 5 lists of 10 members, 20
todos per list, one live client per user with the rule above. Writers insert todos at `RATE`; the time is from
the insert until every member's client has it. Then `CHURN` users per second join a list and leave another,
timed until the client has the joined list's todos. MongoDB 8.0 in Docker (one-node replica set, indexes on
`members.user` and `todos.list`), the service and the load generator share one 4-vCPU VM.

The `index` rows were measured on 2026-12-22 at shapeline 597020b (on-disk log off, first loads in parts),
the `lookup` rows on 2026-12-09 at 680ad2e, when a membership change still made `lookup` clients load the
shape again; `lookup` now moves rows in and out too, so its join and MongoDB columns would differ today. The
5000-client index row is the middle of three runs (joins at 195, 214 and 891 ms p50). The VM was slower on
the 22nd: the 680ad2e build, run again that day, took 161–212 ms (p50) for the 5000-client joins that it had
done in 98 ms on the 9th, so the joins' change between the two dates is the machine, not the code.

| Subqueries | Clients | Seed read from the stream | First loads | Todos/s | Insert → all members' clients (p50 / p95) | MongoDB ops per todo | Service CPU | Joins | Join → client has the list (p50 / p95) | RSS | Refetches / errors |
|---|---|---|---|---|---|---|---|---|---|---|---|
| index | 100 | 2739/s | 0.1 s | 202 | 3.8 / 10.1 ms | 0.24 | 26 % | 26 | 6.3 / 7.5 ms | 27 MB | 0 / 0 |
| lookup | 100 | 991/s | 0.1 s | 202 | 54.1 / 123.5 ms | 16.88 | 86 % | 26 | 154.4 / 223.1 ms | 118 MB | 28 / 0 |
| index | 1000 | 8702/s | 1.0 s | 1002 | 4.1 / 7.3 ms | 0.33 | 134 % | 51 | 32.3 / 49.9 ms | 93 MB | 0 / 0 |
| lookup | 1000 | 9050/s | 0.7 s | 608 | 7009 / 8553 ms (121 missed) | 1.51 | 148 % | 51 | all missed | 2360 MB | 0 / 0 |
| index, CHURN=50 | 1000 | 8694/s | 1.0 s | 1002 | 4.0 / 18.8 ms | 0.37 | 136 % | 251 | 100.5 / 171.3 ms | 98 MB | 0 / 0 |
| lookup, CHURN=50 | 1000 | 13143/s | 0.8 s | 701 | 6523 / 12919 ms (150 missed) | 1.13 | 148 % | 141 | all missed | 2384 MB | 0 / 0 |
| index | 5000 | 29523/s | 3.1 s | 502 | 4.5 / 354.2 ms | 1.64 | 85 % | 101 | 213.6 / 660.5 ms | 250 MB | 0 / 0 |
| lookup | 5000 | 42419/s | 2.9 s | 466 | 10917 / 11618 ms (111 missed) | 4.69 | 342 % | 101 | all missed | 9271 MB | 0 / 0 |

"Missed" means not seen within 10 s. "Seed read from the stream" is the seed data (members and todos inserted
before the clients start) divided by the time until the service serves it; at 100 users the seed is small and
the figure is mostly the wait, at 5000 users (75,000 documents) it is the ingest rate.

What it shows:

- **The index wins by one to three orders of magnitude.** With 100 clients `$lookup` still works (50–120 ms,
  every join a reload when this was measured; now a join reads the shape once instead); from 1000 clients it
  can't keep up: one `$documents` + `$lookup` aggregation per shape per batch, each holding the batch, costs
  gigabytes and seconds. The index serves 1000 clients in 4 ms and 5000 in 4.5 ms (p50), and a join reaches the
  client in 30–210 ms without a reload.
- **Far fewer MongoDB operations.** With the index MongoDB is asked only for first loads and for the rows a
  join moves in. The 1.64 ops per todo at 5000 clients are mostly the index loads of the last clients to go
  live, which overlap the start of the todo phase; they are also what the 5000-client p95 of 354 ms is (the
  first half second of the phase, then single milliseconds).
- **Ingest:** the change stream is read ahead in its own task and committed a batch at a time, 30,000–40,000
  changes/s here.

Two things got the index there, both measured on the 5000-client run: routing changes to the shapes that want
their values (before it, every shape looked at every todo: 6–8 s behind with the service CPU-bound), and the
indexes MongoDB needs for the rule's own reads (without `members.user`, 5000 index loads each scanned the
collection and the change stream fell seconds behind).

## Limits

- `$inSelect` is one level deep (a subquery's own `where` can't use `$inSelect`), and the index needs the
  subquery's filter to be one the service can evaluate; otherwise the rule falls back to `$lookup`, and moves
  rows by reading the shape again.
- Routing applies when the rule requires the field (`$inSelect` at the top level or in a top-level `$and`);
  rules like `{$or: [{owner: "$1"}, {list: {$inSelect: …}}]}` work, but their shapes look at every change.
- Each shape's index reads the subquery once more when its first client goes live (the first load already read
  it); sharing that read is a possible improvement.
- Rows a join moves in are read at the join's cluster time; if the same write of many documents also changed
  those rows, a client can get one of them twice (as an insert, then the same insert), which clients treat as an
  upsert.
- Top-level fields are the shape's columns; `columns` picks among them.
