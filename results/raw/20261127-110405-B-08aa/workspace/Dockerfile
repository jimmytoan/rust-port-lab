FROM rust:latest AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
# compose healthcheck invokes `python`, so keep a python on PATH
RUN apt-get update && apt-get install -y --no-install-recommends python3 python-is-python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
