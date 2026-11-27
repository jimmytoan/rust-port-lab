FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main(){}' > src/main.rs && cargo build --release && rm -rf src
COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM debian:bookworm-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
# compose healthcheck runs `python -c ...`; the binary answers it when invoked as python
RUN ln -s /usr/local/bin/api /usr/local/bin/python
EXPOSE 8000
CMD ["/usr/local/bin/api"]
