FROM rust:1.96-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
# Keep the dependency compilation cached when only application code changes.
RUN mkdir src && printf 'fn main() {}\n' > src/main.rs && cargo build --locked --release
COPY src/ ./src/
COPY assets/ ./assets/
RUN touch src/main.rs && cargo build --locked --release

# Compose runs its health probe with `python`; the API itself runs entirely in Rust.
FROM python:3.13-slim-bookworm
WORKDIR /app
COPY --from=build /build/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["/usr/local/bin/shopfront-api"]
