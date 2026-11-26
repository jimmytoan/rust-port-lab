FROM rust:1 AS build
WORKDIR /build
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# python is kept only because the compose healthcheck invokes `python -c ...`
FROM python:3.13-slim
COPY --from=build /build/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
