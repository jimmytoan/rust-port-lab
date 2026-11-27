FROM rust:latest AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

# python is only here because the compose healthcheck runs `python -c ...`
FROM python:3.13-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
