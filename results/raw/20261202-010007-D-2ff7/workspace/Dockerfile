FROM rust:1.100-slim AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

# The existing compose healthcheck invokes Python's standard library.
FROM python:3.13-slim
COPY --from=build /app/target/release/shopfront /usr/local/bin/shopfront
EXPOSE 8000
CMD ["shopfront"]
