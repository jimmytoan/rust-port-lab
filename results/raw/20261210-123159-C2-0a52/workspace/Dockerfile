FROM rust:bookworm AS build
WORKDIR /build
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# The compose healthcheck runs `python -c "import urllib.request; ..."` inside this image,
# so the runtime image must provide `python` (same base as the original service).
FROM python:3.13-slim-bookworm
COPY --from=build /build/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
