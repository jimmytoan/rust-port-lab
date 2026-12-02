FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --release --locked

# Compose's existing healthcheck invokes python -c; the API itself is entirely Rust.
FROM python:3.13-slim-bookworm
COPY --from=build /build/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
