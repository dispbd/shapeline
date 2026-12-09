# Roadmap

What comes after the proof of concept, roughly in order.

1. **Change log on disk**, so a restart or a client further behind than `KEEP_SECONDS` doesn't force a reload.
2. **Subqueries in Rust**: evaluate `deps` rules in the service instead of in Postgres for each batch.
3. **Release**: Docker image, versioned protocol notes, a getting-started guide.
4. **MongoDB source** (done, see [mongodb.md](mongodb.md)): change streams, resume tokens, snapshot first
   loads, partial updates, `$inSelect` rules kept in a Rust index with a `$lookup` fallback. Next for it: share
   the first load's subquery read with the shape's index, route rules that aren't a top-level `$inSelect`, and
   nested `$inSelect`.
