FROM rust:1.96-slim-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

# Keep Python available for the existing Compose healthcheck. It does not run the API.
FROM python:3.13-slim-bookworm
COPY --from=build /app/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
