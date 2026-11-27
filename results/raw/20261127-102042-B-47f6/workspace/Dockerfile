FROM rust:bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# the compose healthcheck runs `python -c ...`, so the runtime image keeps a python interpreter
FROM python:3.13-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
