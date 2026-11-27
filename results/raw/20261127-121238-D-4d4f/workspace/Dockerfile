FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
# compose healthcheck runs `python -c "...urlopen('http://localhost:8000/health')"`; the binary acts as that shim when invoked as `python`
RUN ln -s /usr/local/bin/api /usr/local/bin/python
EXPOSE 8000
CMD ["/usr/local/bin/api"]
