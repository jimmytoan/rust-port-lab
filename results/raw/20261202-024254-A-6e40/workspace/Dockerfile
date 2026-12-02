FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --locked --release

# Compose's existing healthcheck invokes python; the API itself is a Rust binary.
FROM python:3.13-slim-bookworm
COPY --from=build /app/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
