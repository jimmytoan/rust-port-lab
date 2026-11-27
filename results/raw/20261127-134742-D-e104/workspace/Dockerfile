FROM rust:latest AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/shopfront /usr/local/bin/shopfront
RUN ln -s /usr/local/bin/shopfront /usr/local/bin/python
EXPOSE 8000
CMD ["shopfront"]
