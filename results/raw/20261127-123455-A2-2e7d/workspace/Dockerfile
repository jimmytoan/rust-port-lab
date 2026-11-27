FROM rust:1 AS build
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:stable-slim
COPY --from=build /src/target/release/api /usr/local/bin/api
# compose healthcheck invokes `python -c ...urlopen('http://localhost:8000/health')`; answer it without Python
RUN printf '#!/bin/bash\nexec 3<>/dev/tcp/127.0.0.1/8000 || exit 1\nprintf "GET /health HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n" >&3\nread -r line <&3\n[[ "$line" == *" 200 "* ]]\n' > /usr/local/bin/python && chmod +x /usr/local/bin/python
EXPOSE 8000
CMD ["/usr/local/bin/api"]
