FROM rust:1.100-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
COPY assets/ assets/
RUN cargo build --locked --release

FROM debian:bookworm-slim
# The existing compose healthcheck calls `python -c ...`.
RUN apt-get update && apt-get install -y --no-install-recommends python-is-python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
