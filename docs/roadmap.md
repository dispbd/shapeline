# Roadmap

What comes after the proof of concept, roughly in order.

1. **Change log on disk** (done, `DATA_DIR`): segment files, the slot acknowledged once changes are written,
   clients behind memory served from disk, restarts that keep offsets. Next for it: keep a sparse index per
   segment instead of reading a whole segment for each old page.
2. **Subqueries in Rust**: evaluate `deps` rules in the service instead of in Postgres for each batch. Moving
   rows in and out on a dep change is done for Postgres (one read of the shape per change, shared by its
   clients); next is keeping the dep rows in a Rust index, as the MongoDB source does.
3. **Release**: versioned protocol notes, a getting-started guide, a published image. Deployment basics are
   done ([deploy.md](deploy.md)): TLS to managed Postgres, secret and CORS, Prometheus metrics, slot guidance.
4. **MongoDB source** (done, see [mongodb.md](mongodb.md)): change streams, resume tokens, snapshot first
   loads, partial updates, `$inSelect` rules kept in a Rust index with a `$lookup` fallback. Next for it: share
   the first load's subquery read with the shape's index, route rules that aren't a top-level `$inSelect`, and
   nested `$inSelect`.
