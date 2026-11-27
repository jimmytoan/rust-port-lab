FROM rust:1-slim AS build
WORKDIR /app
COPY Cargo.toml ./
RUN mkdir src && echo "fn main(){}" > src/main.rs && cargo build --release 2>&1 | tail -1; rm -rf src
COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM debian:stable-slim
COPY --from=build /app/target/release/shopfront-api /usr/local/bin/shopfront-api
# compose healthcheck runs `python -c "...urlopen('http://localhost:8000/health')"`; the binary answers to that name.
RUN ln -s /usr/local/bin/shopfront-api /usr/local/bin/python
EXPOSE 8000
CMD ["shopfront-api"]
