FROM rust:1-bookworm AS build
WORKDIR /work
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# python is kept in the runtime image only because the compose healthcheck invokes `python -c ...`
FROM python:3.13-slim
COPY --from=build /work/target/release/api /usr/local/bin/api
EXPOSE 8000
CMD ["/usr/local/bin/api"]
