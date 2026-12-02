FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libpq-dev libssl-dev libclang-dev pkg-config && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY framework ./framework
RUN cargo build --locked --release

FROM debian:bookworm-slim
# The existing Compose healthcheck runs python -c with urllib.request.
RUN apt-get update && apt-get install -y --no-install-recommends libpq5 libssl3 ca-certificates python-is-python3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/shopfront /usr/local/bin/shopfront
EXPOSE 8000
CMD ["/usr/local/bin/shopfront"]
