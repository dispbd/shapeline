FROM rust:1-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p shapeline

FROM debian:stable-slim
COPY --from=build /src/target/release/shapeline /usr/local/bin/shapeline
ENV PORT=3100
EXPOSE 3100
ENTRYPOINT ["shapeline"]
