FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# The compose healthcheck runs `python -c ...` inside the api container, so the runtime image keeps a python.
FROM python:3.13-slim-bookworm
COPY --from=build /src/target/release/api /usr/local/bin/api
CMD ["/usr/local/bin/api"]
