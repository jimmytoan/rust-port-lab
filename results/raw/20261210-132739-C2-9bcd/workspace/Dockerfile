FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# python is only here because the compose healthcheck runs `python -c urllib...` inside the image
FROM python:3.13-slim
COPY --from=build /src/target/release/shopfront-api /usr/local/bin/shopfront-api
EXPOSE 8000
CMD ["/usr/local/bin/shopfront-api"]
