FROM rust:latest AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
COPY pyshim /usr/local/bin/python
RUN chmod +x /usr/local/bin/python
EXPOSE 8000
CMD ["/usr/local/bin/api"]
