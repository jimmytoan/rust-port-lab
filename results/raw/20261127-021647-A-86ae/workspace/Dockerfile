FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
# python3 is kept only because the compose healthcheck invokes `python`
RUN apt-get update && apt-get install -y --no-install-recommends python3-minimal ca-certificates \
 && ln -s /usr/bin/python3 /usr/local/bin/python && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["api"]
