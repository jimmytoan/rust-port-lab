FROM rust:1-slim AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# The compose healthcheck runs `python -c "import urllib.request; ..."` inside the api container,
# so the runtime image must provide `python`.
FROM python:3.13-slim
COPY --from=build /src/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["shopfront-api"]
