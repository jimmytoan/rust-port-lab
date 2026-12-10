FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
COPY static ./static
RUN cargo build --release

# Runtime keeps a `python` binary: the compose healthcheck is `python -c "import urllib.request; ..."`.
FROM python:3.13-slim-bookworm
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
