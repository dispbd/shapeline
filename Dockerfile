FROM rust:1-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p shapeline

FROM debian:stable-slim
# CA certificates, for sslmode=verify-full against managed Postgres (Neon, Supabase) and for mongodb+srv.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/shapeline /usr/local/bin/shapeline
ENV PORT=3100
EXPOSE 3100
USER nobody
ENTRYPOINT ["shapeline"]
