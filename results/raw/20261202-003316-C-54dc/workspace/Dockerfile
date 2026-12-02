FROM rust:1.100-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

# The unchanged compose healthcheck invokes Python's stdlib urllib.
FROM python:3.13-slim-bookworm
COPY --from=build /build/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["/usr/local/bin/shopfront-api"]
