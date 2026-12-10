FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
# compose healthcheck runs `python -c ...` inside this container, so a python must exist
RUN apt-get update && apt-get install -y --no-install-recommends python3 python-is-python3 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["/usr/local/bin/shopfront-api"]
