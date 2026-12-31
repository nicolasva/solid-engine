# Built from the root of the repository.
FROM rust:1.97.1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p solid-engine-server --features outbox-postgres

# For psql, that the first start needs.
FROM postgres:17-bookworm
COPY --from=build /src/target/release/solid-engine-server /usr/local/bin/
COPY examples/outbox-orders/engine.toml examples/outbox-orders/source.toml examples/outbox-orders/engine.sh /etc/solid-engine/
RUN mkdir -p /var/lib/solid-engine /run/solid-engine
ENTRYPOINT ["sh", "/etc/solid-engine/engine.sh"]
