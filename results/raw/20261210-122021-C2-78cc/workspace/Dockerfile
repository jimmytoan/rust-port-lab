FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml ./
RUN mkdir src && echo 'fn main(){}' > src/main.rs && cargo build --release 2>&1 | tail -3; rm -rf src
COPY src ./src
RUN touch src/main.rs && cargo build --release

# runtime keeps a `python` binary: the compose healthcheck runs `python -c urllib.request...`
FROM python:3.13-slim
COPY --from=build /src/target/release/shopfront-api /usr/local/bin/shopfront-api
CMD ["shopfront-api"]
