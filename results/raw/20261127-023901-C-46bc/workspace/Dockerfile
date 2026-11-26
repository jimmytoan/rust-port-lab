FROM rust:1 AS build
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
# python3 is only here because the compose healthcheck runs `python -c ...urlopen(...)`
RUN apt-get update && apt-get install -y --no-install-recommends python3 && ln -s /usr/bin/python3 /usr/bin/python && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/shopfront /usr/local/bin/shopfront
EXPOSE 8000
CMD ["shopfront"]
