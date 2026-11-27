FROM rust:1.100-bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
# compose healthcheck invokes `python -c "import urllib.request; ..."`
RUN apt-get update && apt-get install -y --no-install-recommends python3-minimal && ln -s /usr/bin/python3 /usr/bin/python && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
