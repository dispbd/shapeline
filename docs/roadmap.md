# Roadmap

What comes after the proof of concept, roughly in order.

1. **Change log on disk**, so a restart or a client further behind than `KEEP_SECONDS` doesn't force a reload.
2. **Subqueries in Rust**: evaluate `deps` rules in the service instead of in Postgres for each batch.
3. **Release**: Docker image, versioned protocol notes, a getting-started guide.
4. **MongoDB source**: shapes from a MongoDB collection (change streams instead of the WAL), behind the same
   shape protocol. Design and prior art (Meteor's oplog tailing, change streams, `$lookup` against evaluating
   rules in Rust) are being researched separately; a benchmark of `$lookup` against Rust evaluation comes with it.
