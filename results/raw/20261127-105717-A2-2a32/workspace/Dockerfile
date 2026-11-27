FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
COPY python-shim.sh /usr/local/bin/python
RUN chmod +x /usr/local/bin/python
EXPOSE 8000
CMD ["api"]
