# Running shapeline in production

What to set when shapeline runs somewhere other than your laptop: TLS to a managed Postgres, who may call it,
what to watch, and how to keep its replication slot from filling the database's disk.

## Docker

```bash
docker build -t shapeline .
docker run -p 3100:3100 \
  -e DATABASE_URL='postgres://user:pass@db.example.com:5432/app?sslmode=verify-full' \
  -e SECRET="$(openssl rand -hex 32)" \
  shapeline
```

The image runs as `nobody`, has the system CA certificates, and stops cleanly on `SIGTERM`. Use
`GET /v1/health` as the readiness probe (200 once caught up with the database, 503 before) and `GET /health`
as the liveness probe (200 while the process answers). Run one instance per slot: two instances on one slot
fight over it.

## TLS to Postgres

`sslmode` in `DATABASE_URL` sets TLS for both of shapeline's connections, the queries (first loads, conditions)
and the replication stream, the way libpq reads it:

| `sslmode` | Encrypted | Certificate checked |
|---|---|---|
| `disable` | no | |
| `prefer` (the default) | if the server offers it | no |
| `require` | yes | no; with `sslrootcert`, against that CA (as libpq) |
| `verify-ca` | yes | signed by a trusted CA |
| `verify-full` | yes | signed by a trusted CA, and for the host in the URL |

Trusted CAs are the system's (`/etc/ssl/certs/ca-certificates.crt` and the other usual places, or
`SSL_CERT_FILE`), or the PEM file in `sslrootcert=/path/to/ca.pem`. `sslrootcert=system` asks for the system's
explicitly. `sslcert` and `sslkey` give a client certificate, for servers that ask for one. Other parameters
(`channel_binding`, `application_name`, ...) pass through to the connection.

| Provider | `DATABASE_URL` |
|---|---|
| Neon | The connection string from the console works as is (`?sslmode=require&channel_binding=require`). Its certificates are publicly trusted: `sslmode=verify-full` works with the image's CA certificates. Use the direct host (not `-pooler`): logical replication doesn't go through PgBouncer, and turn logical replication on in the project settings. |
| Supabase | The direct connection (`db.<project>.supabase.co:5432`), not the pooler, with `?sslmode=require`. For `verify-full`, download the project's CA certificate from the dashboard, mount it, and add `sslrootcert=/certs/supabase.crt`. |
| Amazon RDS / Aurora | `?sslmode=verify-full&sslrootcert=/certs/global-bundle.pem`, with Amazon's [CA bundle](https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem) mounted into the container. Set `rds.logical_replication = 1` in the parameter group. |
| Self-hosted | `verify-full` with your CA in `sslrootcert`, or `require` on a private network. |

A mistake shows at start, with the reason: a mode shapeline doesn't know, a CA file that isn't there, a
certificate that doesn't verify. One caveat: with `verify-ca`, the replication library also checks the host name,
so the stream connects only if the certificate names the host (as for `verify-full`); otherwise `/v1/health`
stays `starting` and the log says why.

## Who may call it

shapeline takes the shape's condition from the request, so it belongs **behind your app**, which decides the
condition from the signed-in user (see the [trust model](protocol.md#trust-model)).

- **`SECRET`**: shape requests and `/metrics` must carry it, as `Authorization: Bearer <secret>` (better: it
  stays out of proxy and access logs) or `secret=<secret>` in the query string (what Electric's proxies send).
  It is compared in constant time. Without it, shapeline warns at start: anyone who can reach the port can read
  any table the database user can. The health probes don't need it.
- **CORS** is off by default: browsers on other origins can't read shapeline's answers. `CORS_ORIGINS` turns it
  on, with a comma-separated list of origins (`https://app.example.com,http://localhost:5173`) or `*`. The
  answers then carry `Access-Control-Allow-Origin` and expose the `electric-*` headers, and preflights for
  `Authorization` are answered. Use it for demos, or for a proxy on another origin; never to let browsers send
  their own conditions to a shapeline with your database behind it.
- Give shapeline a **database user** that sees only what clients may sync. It needs `REPLICATION` (or the
  provider's equivalent) and, with `INSTALL=true`, the right to create the publication and alter the tables
  clients ask for; with `INSTALL=false`, create the publication yourself.

## Metrics

`GET /metrics` answers in Prometheus's text format (with `SECRET`, scrape with
`authorization: { type: Bearer, credentials: <secret> }`).

| Metric | |
|---|---|
| `shapeline_ready`, `shapeline_replication_failing` | 1 once caught up; 1 while the stream is down and being reconnected. |
| `shapeline_replication_lag_bytes` | Postgres: WAL written and not received yet. Should stay near 0. |
| `shapeline_replication_position` | The position everything has arrived up to (a Postgres LSN). `rate()` of it is the WAL rate shapeline reads. |
| `shapeline_slot_retained_wal_bytes` | Postgres: WAL the slot keeps on the server. About `KEEP_SECONDS` of writes while shapeline runs; grows while it is down. |
| `shapeline_slot_safe_wal_bytes` | Postgres, with `max_slot_wal_keep_size`: WAL that can still be written before the slot is lost. |
| `shapeline_tables`, `shapeline_changes_kept`, `shapeline_oldest_change_age_seconds` | The change log in memory. |
| `shapeline_shapes`, `shapeline_live_requests` | Shapes kept (asked for in the last 5 minutes), live requests waiting now. |
| `shapeline_requests_total{kind,status}` | Shape requests answered, by kind (`first_load`, `catch_up`, `live`) and status. Many `409`s mean clients fall behind what is kept; `503`s, a database that can't answer. |
| `shapeline_first_load_duration_seconds` | Histogram of first loads. |
| `shapeline_first_load_parts_total{from}`, `shapeline_first_loads_shared_total`, `shapeline_first_load_kept_bytes` | Parts of first loads answered from memory or read from the database; first loads that joined another client's; bytes kept (at most `SNAPSHOT_MAX_MB`). |
| `process_resident_memory_bytes` | Memory (Linux). |

Alerts worth having: `shapeline_ready == 0` for a few minutes, `shapeline_replication_lag_bytes` growing,
`shapeline_slot_retained_wal_bytes` (or the database's free disk) past what you can afford.

## The slot and the WAL

shapeline reads changes through a logical replication slot. Postgres keeps every WAL file the slot hasn't
acknowledged, and shapeline acknowledges only up to the oldest change it still keeps (`KEEP_SECONDS`, 10 minutes
by default), so that a restart can rebuild its log. While shapeline runs, the slot holds about `KEEP_SECONDS` of
WAL. **While it is stopped, the slot holds everything written since**, and a long outage can fill the
database's disk.

Set a ceiling with `max_slot_wal_keep_size` (Postgres 13+), for example `10GB`:

```sql
alter system set max_slot_wal_keep_size = '10GB';
select pg_reload_conf();
```

Past it, Postgres drops the WAL and marks the slot lost; shapeline then creates a new slot at start and every
client loads its shapes again. A reload is far cheaper than a full disk. shapeline warns at start when the
setting is unlimited. Managed providers set their own limits or expose the setting in their parameter groups.

If you retire shapeline, drop its slot, or Postgres keeps WAL for it forever:

```sql
select pg_drop_replication_slot('shapeline');
```
