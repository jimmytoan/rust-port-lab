FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# The existing compose healthcheck invokes Python. The API itself is a Rust binary.
FROM python:3.13-slim-bookworm
COPY --from=build /build/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
