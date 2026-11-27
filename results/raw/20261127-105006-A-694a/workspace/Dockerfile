FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM python:3.13-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
CMD ["/usr/local/bin/api"]
