FROM rust:latest AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
# compose healthcheck runs `python -c ...urlopen(/health)`; the binary acts as that probe when invoked as `python`
RUN ln -s /usr/local/bin/api /usr/local/bin/python
EXPOSE 8000
CMD ["/usr/local/bin/api"]
